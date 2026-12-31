//! Main-screen double-buffered renderer.
//!
//! [`LiveArea`] owns the primary terminal screen (no alternate screen),
//! keeping two screen-sized [`Buffer`]s and flushing only the cells that
//! change between frames.
//!
//! ## Scrollback model
//!
//! [`commit_scrollback`](LiveArea::commit_scrollback) renders a paragraph
//! of overflow lines, writes them to the terminal, and calls
//! `scroll_region_up` to push them into terminal scrollback. The prev
//! buffer is shifted so the next diff stays in sync.
//!
//! [`draw`](LiveArea::draw) handles only the diff-driven paint of the
//! visible frame. The closure paints the visible tail into `curr` —
//! the overflow content was already committed separately.

use std::collections::{HashMap, HashSet};
use std::io::{self, Stdout};
use std::ops::Range;

use crossterm::{
    cursor, execute,
    terminal::{disable_raw_mode, enable_raw_mode, size},
};
use ratatui::{
    backend::{Backend, ClearType, CrosstermBackend},
    buffer::{Buffer, Cell},
    layout::Rect,
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::{Paragraph, Widget, Wrap},
};

use crate::tui::buffer::{line_wrapped_height, wrapped_height};
use crate::tui::motif;
#[cfg(test)]
use crate::tui::protocol::StreamFrame;
use crate::tui::render_context::{ActiveRun, LiveExecution, RenderContext, Target, WatchRunKind};
use crate::tui::stream_pane::StreamPane;
#[cfg(test)]
use crate::tui::stream_pane::{StreamEntry, StreamKind};
use crate::tui::theme::DEFAULT_THEME;
use crate::tui::widgets::{
    layout_widgets, render_command_tooltip, render_wrapped_tail, wrapped_line_rows, InfoBarWidget,
    InputBarWidget, LiveAreaWidget, QueuedWidget, TranscriptWidget,
};

/// Approximate number of rows reserved at the bottom of the screen for the
/// input and info bars before the first layout pass runs. The real value is
/// tracked each frame from the live widget stack.
const INITIAL_RESERVED_ROWS: u16 = 2;
const ENDED_INVOCATIONS_PER_SELECTOR: usize = 64;

use super::reasoning_band::{new_reasoning_band, ReasoningBand};

/// The typed widget owner.
///
/// Chat widgets live in concrete fields, and full-screen bodies live behind
/// [`ScreenView`]. Screen composition takes the scene out temporarily,
/// erases each field to `&mut dyn LiveAreaWidget` for the recursive layout
/// engine, then puts it back. The renderer only calls trait methods.
struct Scene {
    transcript: TranscriptWidget,
    reasoning: ReasoningBand,
    input_bar: InputBarWidget,
    info_bar: InfoBarWidget,
    screen_view: Option<ScreenView>,
}

impl Default for Scene {
    fn default() -> Self {
        Self {
            transcript: TranscriptWidget::new(),
            reasoning: new_reasoning_band(),
            input_bar: InputBarWidget::new(),
            info_bar: InfoBarWidget,
            screen_view: None,
        }
    }
}

/// Full-screen view bodies, typed by the screen they belong to.
enum ScreenView {
    Runs(RunsView),
}

/// Per-target render state: the transcript and reasoning band
/// that belong to one conversation target. Swapped in/out of the active
/// [`Scene`] when the selected target changes.
struct RenderTargetState {
    transcript: TranscriptWidget,
    reasoning: ReasoningBand,
    active_request: bool,
    chat_model: Option<String>,
}

impl RenderTargetState {
    fn new() -> Self {
        Self {
            transcript: TranscriptWidget::new(),
            reasoning: new_reasoning_band(),
            active_request: false,
            chat_model: None,
        }
    }
}

impl Default for RenderTargetState {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Default)]
struct InvocationStates {
    states: Vec<(Target, RenderTargetState)>,
    last_source: Option<Target>,
}

impl InvocationStates {
    fn prune(&mut self, live: &HashSet<Target>) {
        let eligible = |target: &Target, state: &RenderTargetState| {
            !live.contains(target) && !state.transcript.has_current_turn()
        };
        let ended = self
            .states
            .iter()
            .filter(|(target, state)| eligible(target, state))
            .count();
        let excess = ended.saturating_sub(ENDED_INVOCATIONS_PER_SELECTOR);
        if excess == 0 {
            return;
        }
        let shown = self.shown_completed();
        let eviction_key = |index, target: &Target, state: &RenderTargetState| {
            (Some(index) != shown && eligible(target, state))
                .then(|| (state.reasoning.ended(), index))
        };
        let mut keys: Vec<_> = self
            .states
            .iter()
            .enumerate()
            .filter_map(|(index, (target, state))| eviction_key(index, target, state))
            .collect();
        let cutoff = *keys.select_nth_unstable(excess - 1).1;
        let mut index = 0;
        self.states.retain(|(target, state)| {
            let keep = eviction_key(index, target, state).is_none_or(|key| key > cutoff);
            index += 1;
            keep
        });
    }

    fn shown_completed(&self) -> Option<usize> {
        if self
            .states
            .iter()
            .any(|(_, state)| state.reasoning.active())
        {
            return None;
        }
        self.states
            .iter()
            .enumerate()
            .filter_map(|(index, (_, state))| state.reasoning.ended().map(|ended| (index, ended)))
            .max_by_key(|(_, ended)| *ended)
            .map(|(index, _)| index)
    }
}

impl std::ops::Deref for InvocationStates {
    type Target = Vec<(Target, RenderTargetState)>;

    fn deref(&self) -> &Self::Target {
        &self.states
    }
}

impl std::ops::DerefMut for InvocationStates {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.states
    }
}

impl<'a> IntoIterator for &'a mut InvocationStates {
    type Item = &'a mut (Target, RenderTargetState);
    type IntoIter = std::slice::IterMut<'a, (Target, RenderTargetState)>;

    fn into_iter(self) -> Self::IntoIter {
        self.states.iter_mut()
    }
}

/// Owns the main terminal screen with diff-driven double buffering.
pub struct LiveArea<B: Backend = CrosstermBackend<Stdout>> {
    backend: B,
    curr: Buffer,
    prev: Buffer,
    cols: u16,
    rows: u16,
    /// Lines committed to terminal scrollback since creation (captured
    /// for test inspection). Each entry is one terminal row, trailing
    /// whitespace trimmed.
    scrollback_log: Vec<String>,
    pending_scrollback: Vec<Line<'static>>,
    /// Whether [`Drop`] should restore the terminal (raw mode, cursor).
    needs_terminal_cleanup: bool,
    /// Typed widget owner; taken out per frame so chat widgets or the active
    /// full-screen body can be erased into an ordered slice of
    /// `&mut dyn LiveAreaWidget` for the shared recursive layout engine.
    scene: Scene,
    /// Whether the previous composed screen was chat. Used to clear the
    /// visible frame exactly once when leaving a full-screen view.
    last_screen_was_chat: bool,
    /// Rows occupied by queued submissions, input and info in chat, or only
    /// info in Runs. These rows are excluded from the scrollback region.
    reserved_rows: u16,
    /// Per-target render state. The active target's widgets are in `scene`;
    /// all other targets are stored here.
    target_states: std::collections::HashMap<Target, RenderTargetState>,
    /// The target whose widgets are currently loaded into `scene`.
    active_target: Option<Target>,
    /// Aggregate selectors own independent invocation widgets, in first-seen order.
    invocation_states: std::collections::HashMap<Target, InvocationStates>,
}

impl<B: Backend> LiveArea<B> {
    /// Create a `LiveArea` backed by an arbitrary `Backend`.
    ///
    /// Does not enter raw mode or touch the terminal. Buffers are
    /// allocated for the given dimensions.
    pub fn with_backend(backend: B, cols: u16, rows: u16) -> Self {
        let area = Rect::new(0, 0, cols, rows);
        let target_states = std::collections::HashMap::new();
        Self {
            backend,
            curr: Buffer::empty(area),
            prev: Buffer::empty(area),
            cols,
            rows,
            scrollback_log: Vec::new(),
            pending_scrollback: Vec::new(),
            needs_terminal_cleanup: false,
            scene: Scene::default(),
            last_screen_was_chat: true,
            reserved_rows: INITIAL_RESERVED_ROWS,
            target_states,
            active_target: None,
            invocation_states: Default::default(),
        }
    }

    /// Commit overflow content to terminal scrollback.
    ///
    /// Renders `lines` into a paragraph at `width`, writes the rendered
    /// cells to the terminal at the top of the scroll region, then calls
    /// `scroll_region_up` to push them into scrollback. The prev buffer
    /// is shifted so the next diff stays in sync.
    ///
    /// Returns the number of rows committed (the wrapped height).
    pub fn commit_scrollback(
        &mut self,
        lines: &[ratatui::text::Line<'static>],
        width: u16,
    ) -> io::Result<usize> {
        let width = width.min(self.cols);
        let region_rows = self.scrollable_rows();
        if width == 0 || region_rows == 0 || lines.is_empty() {
            return Ok(0);
        }
        let heights: Vec<_> = lines
            .iter()
            .map(|line| line_wrapped_height(line, width))
            .collect();
        let total = heights.iter().copied().fold(0usize, usize::saturating_add);
        let page_rows = total.min(usize::from(region_rows)) as u16;
        if page_rows == 0 {
            return Ok(0);
        }
        let mut page = Buffer::empty(Rect::new(0, 0, width, page_rows));
        let mut populated = 0;
        let mut committed = 0usize;
        for (line, height) in lines.iter().zip(heights) {
            if populated > 0 && height > usize::from(page_rows - populated) {
                self.commit_scrollback_page(&mut page, populated)?;
                committed += usize::from(populated);
                populated = 0;
            }
            if height <= usize::from(page_rows) {
                Paragraph::new(line.clone())
                    .style(line.style)
                    .wrap(Wrap { trim: false })
                    .render(Rect::new(0, populated, width, height as u16), &mut page);
                populated += height as u16;
            } else {
                for row in wrapped_line_rows(line, width) {
                    if populated == page_rows {
                        self.commit_scrollback_page(&mut page, populated)?;
                        committed += usize::from(populated);
                        populated = 0;
                    }
                    let style = row.style;
                    Paragraph::new(row)
                        .style(style)
                        .render(Rect::new(0, populated, width, 1), &mut page);
                    populated += 1;
                }
            }
        }
        if populated > 0 {
            self.commit_scrollback_page(&mut page, populated)?;
            committed += usize::from(populated);
        }
        self.backend
            .flush()
            .map_err(|e| io::Error::other(e.to_string()))?;
        Ok(committed)
    }

    fn commit_scrollback_page(&mut self, page: &mut Buffer, populated: u16) -> io::Result<()> {
        let width = page.area.width;
        let cells = (0..populated).flat_map(|y| (0..width).map(move |x| (x, y)));
        self.backend
            .draw(cells.map(|(x, y)| (x, y, &page[(x, y)])))
            .map_err(|e| io::Error::other(e.to_string()))?;
        self.backend
            .scroll_region_up(0..self.scrollable_rows(), populated)
            .map_err(|e| io::Error::other(e.to_string()))?;
        let region_rows = self.scrollable_rows();
        shift_buffer_up(&mut self.prev, region_rows, populated);
        for y in 0..populated {
            let row: String = (0..width).map(|x| page[(x, y)].symbol()).collect();
            self.scrollback_log.push(trim_trailing_whitespace(&row));
        }
        #[cfg(feature = "telemetry")]
        log::info!("SCROLLBACK_COMMIT rows={populated}");
        page.reset();
        Ok(())
    }

    /// Render one frame.
    ///
    /// The closure paints the visible frame into the current buffer.
    /// Overflow must already have been committed via
    /// [`commit_scrollback`](Self::commit_scrollback) before this call.
    pub fn draw(&mut self, f: impl FnOnce(&mut Buffer)) -> io::Result<()> {
        f(&mut self.curr);

        // Diff-driven paint: only cells that changed from the previous
        // frame (post-scrollback shift) are sent to the terminal.
        let diff: Vec<(u16, u16, &Cell)> = self.prev.diff_iter(&self.curr).collect();
        self.backend
            .draw(diff.into_iter())
            .map_err(|e| io::Error::other(e.to_string()))?;
        self.backend
            .flush()
            .map_err(|e| io::Error::other(e.to_string()))?;

        // Swap buffers and clear the new "current" for the next frame.
        std::mem::swap(&mut self.curr, &mut self.prev);
        self.curr.reset();
        Ok(())
    }

    /// Current terminal dimensions.
    pub fn size(&self) -> (u16, u16) {
        (self.cols, self.rows)
    }

    /// Force the next diff to repaint every cell of the current frame.
    pub fn invalidate(&mut self) {
        self.prev.reset();
    }

    /// Clear the visible terminal frame immediately.
    ///
    /// Used when leaving a full-screen view: chat widgets paint only their
    /// own sub-rects, so the old full-screen cells in the gaps must be wiped
    /// before the next chat frame is composed.
    fn clear_visible(&mut self) -> io::Result<()> {
        self.curr.reset();
        self.draw(|_| {})
    }

    /// Lines committed to terminal scrollback since creation.
    #[cfg(test)]
    pub fn scrollback(&self) -> &[String] {
        &self.scrollback_log
    }

    /// Borrow the inner backend (e.g. to read a [`TestBackend`] buffer).
    #[cfg(test)]
    pub fn backend(&self) -> &B {
        &self.backend
    }

    /// Rows that participate in scrollback. Queued submissions, input and info
    /// in chat, or only info in Runs, stay outside the scrolling region;
    /// their combined height is tracked each frame in [`Self::reserved_rows`].
    pub fn scrollable_rows(&self) -> u16 {
        self.rows.saturating_sub(self.reserved_rows)
    }

    /// Paint the widgets whose layout has already been resolved and commit
    /// terminal scrollback overflow when `chat_layout` is true.
    fn finish_compose(
        &mut self,
        widgets: &mut [&mut dyn LiveAreaWidget],
        heights: &[u16],
        overflow: Vec<(i32, Line<'static>)>,
        ctx: &RenderContext,
        chat_layout: bool,
    ) -> io::Result<()> {
        if chat_layout {
            self.pending_scrollback
                .extend(overflow.into_iter().map(|(_, line)| line));
            self.flush_pending_scrollback()?;
        }

        let width = self.cols;
        let mut y = 0u16;
        for (i, widget) in widgets.iter_mut().enumerate() {
            let h = heights[i];
            if h == 0 {
                continue;
            }
            let chunk = Rect::new(0, y, width, h);
            y += h;
            widget.render(chunk, &mut self.curr, ctx);
        }

        if chat_layout {
            if let Some(rows) = ctx.tooltip {
                let anchor = self.rows.saturating_sub(self.reserved_rows);
                render_command_tooltip(&mut self.curr, anchor, rows);
            }
        }
        self.draw(|_| {})
    }

    fn flush_pending_scrollback(&mut self) -> io::Result<()> {
        if self.cols > 0 && self.scrollable_rows() > 0 {
            let mut lines = std::mem::take(&mut self.pending_scrollback);
            self.commit_scrollback(&lines, self.cols)?;
            lines.clear();
            self.pending_scrollback = lines;
        }
        Ok(())
    }

    /// Bind an uninitialized renderer without replacing its current widgets.
    pub(super) fn bind_target(&mut self, target: &Target) {
        self.active_target.get_or_insert_with(|| target.clone());
    }

    pub(super) fn is_active_target(&self, target: &Target) -> bool {
        self.active_target.as_ref() == Some(target)
    }

    pub fn target_active_request(&self, target: &Target) -> bool {
        self.target_states
            .get(target)
            .is_some_and(|state| state.active_request)
    }

    pub fn target_chat_model(&self, target: &Target) -> Option<&str> {
        self.target_states
            .get(target)
            .and_then(|state| state.chat_model.as_deref())
    }

    /// Compose the bound target using application-independent render data.
    pub(super) fn compose_context(&mut self, ctx: &RenderContext) -> io::Result<()> {
        self.prune_invocation_states(ctx.live_executions);
        let chat = !ctx.watch_screen;
        if chat && !self.last_screen_was_chat {
            self.clear_visible()?;
        }
        self.last_screen_was_chat = chat;
        let mut scene = std::mem::take(&mut self.scene);
        let result = if chat {
            self.compose_chat(&mut scene, ctx)
        } else {
            self.compose_screen_view(&mut scene, ctx)
        };
        self.scene = scene;
        result
    }

    fn prune_invocation_states(&mut self, live_executions: &HashMap<String, LiveExecution>) {
        if self
            .invocation_states
            .values()
            .all(|states| states.len() <= ENDED_INVOCATIONS_PER_SELECTOR)
        {
            return;
        }
        let live: HashSet<_> = live_executions
            .values()
            .map(|execution| execution.target())
            .collect();
        for states in self.invocation_states.values_mut() {
            states.prune(&live);
        }
    }

    pub(super) fn is_animating(&self) -> bool {
        self.last_screen_was_chat
            && (self.scene.reasoning.active()
                || self.scene.transcript.has_live_call_row()
                || self.active_target.as_ref().is_some_and(|target| {
                    self.invocation_states.get(target).is_some_and(|states| {
                        states.iter().any(|(_, state)| {
                            state.reasoning.active() || state.transcript.has_live_call_row()
                        })
                    })
                }))
    }

    fn compose_chat(&mut self, scene: &mut Scene, ctx: &RenderContext) -> io::Result<()> {
        let target = self.active_target.clone().expect("bound during compose");
        let mut invocations = self.invocation_states.remove(&target).unwrap_or_default();
        let mut widgets: Vec<&mut dyn LiveAreaWidget> = vec![&mut scene.transcript];
        widgets.push(&mut scene.reasoning);
        let shown_completed = invocations.shown_completed();
        let mut completed = None;
        for (index, (_, state)) in invocations.iter_mut().enumerate() {
            widgets.push(&mut state.transcript);
            if state.reasoning.active() {
                widgets.push(&mut state.reasoning);
            } else if shown_completed == Some(index) {
                completed = Some(&mut state.reasoning);
            }
        }
        if let Some(stream) = completed {
            widgets.push(stream);
        }
        let mut queued = QueuedWidget;
        widgets.push(&mut queued);
        widgets.push(&mut scene.input_bar);
        widgets.push(&mut scene.info_bar);
        let layout = layout_widgets(widgets.as_mut_slice(), self.cols, self.rows, ctx);
        self.reserved_rows = layout.heights[widgets.len() - 3..]
            .iter()
            .copied()
            .fold(0, u16::saturating_add);
        let result = self.finish_compose(
            widgets.as_mut_slice(),
            &layout.heights,
            layout.overflow,
            ctx,
            true,
        );
        self.invocation_states.insert(target, invocations);
        result
    }

    fn compose_screen_view(&mut self, scene: &mut Scene, ctx: &RenderContext) -> io::Result<()> {
        let widget: &mut dyn LiveAreaWidget = match scene.screen_view.as_mut() {
            Some(ScreenView::Runs(widget)) => widget,
            None => {
                log::warn!("compose_screen_view without an active screen view; composing chat");
                return self.compose_chat(scene, ctx);
            }
        };
        let mut widgets: [&mut dyn LiveAreaWidget; 2] = [widget, &mut scene.info_bar];
        let layout = layout_widgets(&mut widgets, self.cols, self.rows, ctx);
        self.reserved_rows = layout.heights.last().copied().unwrap_or(0);
        self.finish_compose(&mut widgets, &layout.heights, layout.overflow, ctx, false)
    }

    // ── Full-screen view switch ──────────────────────────────

    /// Show the full-screen runs table.
    pub fn show_runs(&mut self) {
        self.scene.screen_view = Some(ScreenView::Runs(RunsView::new()));
    }

    /// Drop the active full-screen view and return the renderer to chat.
    pub fn exit_screen_view(&mut self) {
        self.scene.screen_view = None;
    }

    // ── Conversation target switch ───────────────────────────────

    /// Rename a conversation without selecting it or resetting its live widgets.
    pub fn migrate_target(&mut self, old: &Target, new: Target) {
        if old == &new {
            return;
        }
        let mut state = self.target_states.remove(old).unwrap_or_default();
        if self.active_target.as_ref() == Some(old) {
            self.active_target = Some(new.clone());
        } else if self.active_target.as_ref() == Some(&new) {
            self.scene.transcript = std::mem::take(&mut state.transcript);
            self.scene.reasoning = std::mem::replace(&mut state.reasoning, new_reasoning_band());
            self.last_screen_was_chat = false;
        }
        self.target_states.insert(new.clone(), state);
        self.invocation_states.remove(&new);
        if let Some(states) = self.invocation_states.remove(old) {
            self.invocation_states.insert(new, states);
        }
    }

    /// Switch the active conversation target, saving current widgets and
    /// loading the new target's state.
    ///
    /// Widgets are swapped rather than cloned, so no rendered content is
    /// lost. Scalar fields (active-request, chat-model) stay
    /// in the per-target map entry; the caller is responsible for syncing
    /// application state before calling this method and restoring it afterwards.
    pub fn switch_target(&mut self, new_target: Target) {
        let Some(active_target) = self.active_target.as_ref() else {
            self.active_target = Some(new_target);
            return;
        };
        if &new_target == active_target {
            return;
        }

        // Phase 1: save current scene widgets into the outgoing target's
        // map entry — the outgoing target is becoming inactive.
        let outgoing_key = active_target.clone();
        {
            let outgoing = self.target_states.entry(outgoing_key).or_default();
            std::mem::swap(&mut self.scene.transcript, &mut outgoing.transcript);
            std::mem::swap(&mut self.scene.reasoning, &mut outgoing.reasoning);
        }

        // Phase 2: load the incoming target's widgets into the scene.
        {
            let incoming = self.target_states.entry(new_target.clone()).or_default();
            std::mem::swap(&mut self.scene.transcript, &mut incoming.transcript);
            std::mem::swap(&mut self.scene.reasoning, &mut incoming.reasoning);
        }

        self.active_target = Some(new_target);
        self.last_screen_was_chat = false;
    }

    // ── Widget accessors ─────────────────────────────────────────

    /// Set whether a request is in flight for this conversation.
    pub fn set_target_active_request(&mut self, target: &Target, active: bool) {
        self.target_states
            .entry(target.clone())
            .or_default()
            .active_request = active;
    }

    /// Cache the daemon model reply for this conversation.
    pub fn set_target_chat_model(&mut self, target: &Target, model: Option<String>) {
        self.target_states
            .entry(target.clone())
            .or_default()
            .chat_model = model;
    }

    /// Run `f` against the transcript and reasoning widgets of `target`.
    ///
    /// When `target` is the active target the scene is used directly.
    /// Otherwise the target's stored widgets are temporarily swapped in,
    /// mutated, and swapped back — the visible scene is never touched.
    pub(super) fn with_target_transcript<R>(
        &mut self,
        target: &Target,
        f: impl FnOnce(&mut TranscriptWidget, &mut ReasoningBand) -> R,
    ) -> R {
        if let Some(states) = self.invocation_states.get_mut(target) {
            states.last_source = None;
        }
        if self
            .active_target
            .as_ref()
            .is_none_or(|active| active == target)
        {
            f(&mut self.scene.transcript, &mut self.scene.reasoning)
        } else {
            let entry = self.target_states.entry(target.clone()).or_default();
            f(&mut entry.transcript, &mut entry.reasoning)
        }
    }

    /// Aggregate views reconcile each invocation independently, including tool IDs,
    /// response completion, reasoning, and resets.
    pub(super) fn with_invocation_transcript(
        &mut self,
        target: &Target,
        invocation: &Target,
        f: impl FnOnce(&mut TranscriptWidget, &mut ReasoningBand),
    ) {
        if target == invocation {
            self.with_target_transcript(target, f);
            return;
        }
        let mut states = self.invocation_states.remove(target).unwrap_or_default();
        let index = states.iter().position(|(key, _)| key == invocation);
        let index = index.unwrap_or_else(|| {
            states.push((invocation.clone(), RenderTargetState::new()));
            states.len() - 1
        });
        let state = &mut states[index].1;
        f(&mut state.transcript, &mut state.reasoning);
        let source_changed = states.last_source.as_ref() != Some(invocation);
        let moved = self.with_target_transcript(target, |history, _| {
            states[index]
                .1
                .transcript
                .move_settled_into(history, source_changed)
        });
        if moved {
            states.last_source = Some(invocation.clone());
        }
        self.invocation_states.insert(target.clone(), states);
    }

    /// Whether the given target's transcript has an active (pinned) turn.
    ///
    /// When `target` is the active target the scene is checked directly;
    /// otherwise the stored state is consulted.
    pub fn target_has_current_turn(&self, target: &Target) -> bool {
        if self
            .active_target
            .as_ref()
            .is_none_or(|active| active == target)
        {
            self.scene.transcript.has_current_turn()
        } else if let Some(state) = self.target_states.get(target) {
            state.transcript.has_current_turn()
        } else {
            false
        }
    }

    fn transcript_mut(&mut self) -> &mut TranscriptWidget {
        &mut self.scene.transcript
    }

    fn notice_transcript_mut(&mut self) -> &mut TranscriptWidget {
        if let Some(states) = self
            .active_target
            .as_ref()
            .and_then(|target| self.invocation_states.get_mut(target))
        {
            states.last_source = None;
        }
        self.transcript_mut()
    }

    /// Clear the live reasoning band's title and body for a new turn.
    fn reset_reasoning(&mut self) {
        self.scene.reasoning = new_reasoning_band();
    }

    fn input_bar_mut(&mut self) -> &mut InputBarWidget {
        &mut self.scene.input_bar
    }

    pub(crate) fn runs_view_mut(&mut self) -> Option<&mut RunsView> {
        match self.scene.screen_view.as_mut() {
            Some(ScreenView::Runs(w)) => Some(w),
            _ => None,
        }
    }

    // ── Widget mutation (moved from `App`) ───────────────────────

    /// Start a new turn with the given prompt: push a blank boundary and the
    /// markdown-rendered prompt with a `» ` marker and full-width background,
    /// then pin the turn start. The live reasoning
    /// band and the transcript's tool slots are cleared with the new prompt.
    pub fn submit_prompt(&mut self, prompt: String) {
        self.reset_reasoning();
        self.transcript_mut().submit_prompt(prompt);
    }

    /// Reconcile the input bar's scroll offsets so the cursor stays visible
    /// after a cursor move or text edit.
    pub fn ensure_input_cursor_visible(&mut self, cursor: usize, input: &str, width: u16) {
        let rows = self.input_bar_mut().wrapped_rows(width, input, None).min(5);
        self.input_bar_mut()
            .ensure_cursor_visible(cursor, input, width, rows);
    }

    /// Reset the input bar's scroll offsets (e.g. after history recall).
    pub fn reset_input_scroll(&mut self) {
        self.input_bar_mut().reset_scroll();
    }

    /// Clear the embedded tool streams at a turn boundary.
    pub fn clear_tool_output(&mut self) {
        self.transcript_mut().clear_tool_output();
    }

    /// Record a tool call with a bare `◇` name line. Production routing
    /// uses `settle_tool_result`; this direct insertion path exists for
    /// tests and future non-streaming callers.
    #[cfg(test)]
    pub fn push_tool(&mut self, name: &str) {
        self.transcript_mut().push_tool_line(name);
    }

    /// Borrow the current turn's streaming response text.
    #[cfg(test)]
    pub fn response_text(&self) -> &str {
        self.scene.transcript.response_accumulator()
    }

    /// Discard the current turn without committing it to the transcript.
    pub fn clear_current_turn(&mut self) {
        self.reset_reasoning();
        self.transcript_mut().clear_current_turn();
    }

    /// Clear the transcript/scrollback, including the live reasoning band and
    /// tool slots.
    pub fn clear_transcript(&mut self) {
        self.reset_reasoning();
        self.transcript_mut().clear_scrollable();
    }

    /// Append a system message to the transcript with default style and
    /// blank-line padding from the previous entry.
    pub fn push_transcript_line(&mut self, line: String) {
        self.notice_transcript_mut().push_transcript_line(line);
    }

    /// Append a block of system messages to the transcript with default
    /// style, applying blank-line padding once before the block.
    pub fn push_transcript_block(&mut self, block: Vec<String>) {
        self.notice_transcript_mut().push_transcript_block(block);
    }

    /// Append a pre-styled line to the transcript (e.g. the startup spire).
    pub fn push_styled_line(&mut self, line: ratatui::text::Line<'static>) {
        self.notice_transcript_mut().push_styled_line(line);
    }

    // ── Full-screen view mutation ───────────────────────────────

    /// Push a log line into the watch stream pane, if present.
    pub fn push_watch_line(&mut self, line: String) {
        if let Some(w) = self.runs_view_mut() {
            w.push_stream_line(line);
        }
    }

    /// Append a local notice without interpreting its text as a wire frame.
    pub fn push_watch_notice(&mut self, text: &str) {
        if let Some(view) = self.runs_view_mut() {
            view.stream_pane.push_notice(text);
        }
    }

    /// Measure reader capacity using the Runs allocation and stream chrome.
    pub(super) fn watch_body_height(&self, ctx: &RenderContext) -> usize {
        if !ctx.watch_screen {
            return 0;
        }
        // Measuring scratch widgets avoids changing the live viewport or transcript.
        let mut view = RunsView::new();
        if let Some(ScreenView::Runs(current)) = &self.scene.screen_view {
            view.legend_open = current.legend_open;
        }
        let mut info = InfoBarWidget;
        let layout = layout_widgets(&mut [&mut view, &mut info], self.cols, self.rows, ctx);
        let area = Rect::new(0, 0, self.cols, layout.heights[0]);
        let preview = if ctx.watch_following.is_some() {
            let (content, _) = view.split_legend_layout(area, ctx);
            watch_panes(content).map(|(_, _, stream)| stream)
        } else {
            if ctx
                .watch_selection
                .is_some_and(|id| matches!(ctx.watch_run_kind(id), WatchRunKind::ReservedSession))
            {
                return 0;
            }
            RunsView::with_list_rows(ctx, |rows| {
                view.list_layout(area, ctx, rows)
                    .panes
                    .map(|(_, preview)| preview)
            })
        };
        let Some(stream_area) = preview else {
            return 0;
        };
        view.stream_layout(stream_area, ctx).body.height as usize
    }

    /// Format a seed normally, retaining only its newest visible logical rows.
    /// Keep formatter state so later fragments and Done dedup continue normally.
    pub(super) fn seed_watch_lines(&mut self, lines: Vec<String>, height: usize) {
        let Some(view) = self.runs_view_mut() else {
            return;
        };
        let mut pane = StreamPane::default();
        for line in lines {
            pane.push_stream_line(line);
        }
        let mut excess = pane.log_lines().len().saturating_sub(height);
        while excess > 0 {
            let Some(entry) = pane.stream_lines.pop_front() else {
                break;
            };
            if !entry.text.trim().is_empty() {
                excess -= 1;
            }
        }
        view.stream_pane = pane;
    }

    /// Clear the watch stream pane's log buffer.
    pub fn clear_watch_stream(&mut self) {
        if let Some(w) = self.runs_view_mut() {
            w.clear_stream();
        }
    }
}

impl LiveArea<CrosstermBackend<Stdout>> {
    /// Enter raw mode, hide the cursor, clear the main screen, and allocate
    /// buffers for the current terminal size.
    pub fn new() -> io::Result<Self> {
        let mut guard = RawModeGuard::enter()?;
        execute!(io::stdout(), cursor::Hide)?;

        let (cols, rows) = size()?;
        let mut live = Self::with_backend(CrosstermBackend::new(io::stdout()), cols, rows);
        live.needs_terminal_cleanup = true;

        live.backend.clear_region(ClearType::All)?;
        guard.disarm();
        Ok(live)
    }

    /// Reallocate both buffers for a new terminal size and clear the screen.
    pub fn resize(&mut self, cols: u16, rows: u16) -> io::Result<()> {
        self.cols = cols;
        self.rows = rows;
        self.scrollback_log.clear();

        let area = Rect::new(0, 0, cols, rows);
        self.curr = Buffer::empty(area);
        self.prev = Buffer::empty(area);
        self.backend = CrosstermBackend::new(io::stdout());
        self.backend.clear_region(ClearType::All)
    }
}

/// Trim trailing whitespace from a single row captured for scrollback.
fn trim_trailing_whitespace(s: &str) -> String {
    s.trim_end().to_string()
}

/// Scroll the top `region_rows` rows of `buf` up by `amount`, clearing the
/// bottom `amount` rows of the region.
fn shift_buffer_up(buf: &mut Buffer, region_rows: u16, amount: u16) {
    let width = buf.area.width as usize;
    for y in 0..region_rows {
        let src = y + amount;
        for x in 0..width {
            let x = x as u16;
            if src < region_rows {
                let cell = buf[(x, src)].clone();
                buf[(x, y)] = cell;
            } else {
                buf[(x, y)].reset();
            }
        }
    }
}

/// Restores raw mode and cursor visibility if initialization fails partway.
struct RawModeGuard(bool);

impl RawModeGuard {
    fn enter() -> io::Result<Self> {
        enable_raw_mode()?;
        Ok(Self(true))
    }

    fn disarm(&mut self) {
        self.0 = false;
    }
}

impl Drop for RawModeGuard {
    fn drop(&mut self) {
        if self.0 {
            execute!(io::stdout(), cursor::Show).ok();
            disable_raw_mode().ok();
        }
    }
}

impl<B: Backend> Drop for LiveArea<B> {
    fn drop(&mut self) {
        if self.needs_terminal_cleanup {
            execute!(io::stdout(), cursor::Show).ok();
            disable_raw_mode().ok();
        }
    }
}

use super::app::WatchRow;

#[derive(Default)]
struct WatchViewport {
    area: Option<Rect>,
    visible: Vec<WatchRow>,
    range: std::ops::Range<usize>,
    pinned: bool,
}

impl WatchViewport {
    fn reusable(&self, area: Rect, selected: Option<&WatchRow>) -> bool {
        self.pinned
            && self.area == Some(area)
            && selected.is_some_and(|row| self.visible.contains(row))
    }
}

/// Watch table in app-owned navigation order, with an optional inline stream.
pub struct RunsView {
    pub(crate) watch_pending: bool,
    pub(crate) legend_open: bool,
    stream_pane: StreamPane,
    viewport: std::cell::RefCell<WatchViewport>,
}

use super::text::truncate_str;

use crate::presentation::{
    Usage, DURATION_HEADER, DURATION_LABEL, USAGE_COLUMN_COUNT, USAGE_HEADERS, USAGE_LABELS,
};
use unicode_width::UnicodeWidthStr;

fn run_usage_cells(run: &ActiveRun) -> [String; USAGE_COLUMN_COUNT] {
    Usage {
        prompt_tokens: run.prompt_tokens,
        completion_tokens: run.completion_tokens,
        reasoning_tokens: run.reasoning_tokens,
        cached_input_tokens: run.cached_input_tokens,
        cache_creation_input_tokens: None,
        turns: run.turns.map(|n| n as u64),
    }
    .listing_cells()
}

fn run_status(run: &ActiveRun) -> &'static str {
    match run.status.as_str() {
        "running" => motif::glyph::RUNNING,
        "done" => motif::glyph::DONE,
        "failed" | "error" => motif::glyph::FAILED,
        "stopped" => motif::glyph::STOPPED,
        _ => motif::glyph::DONE,
    }
}

/// Pad `s` with trailing spaces so its terminal display width equals
/// `target`. When `s` is already wider than `target` it is returned
/// unchanged — callers should truncate before padding when needed.
fn pad_to_display_width(s: &str, target: usize) -> String {
    let current = unicode_width::UnicodeWidthStr::width(s);
    if current >= target {
        return s.to_string();
    }
    let pad = target - current;
    let mut out = String::with_capacity(s.len() + pad);
    out.push_str(s);
    for _ in 0..pad {
        out.push(' ');
    }
    out
}

/// Column widths computed from the visible runs for aligned rendering.
struct ColumnWidths {
    status: usize,
    id: usize,
    stage: usize,
    definition: usize,
    duration: Option<usize>,
    metrics: Vec<usize>,
    clip_width: Option<usize>,
}

impl ColumnWidths {
    fn natural_width(&self) -> usize {
        2 + self.status
            + self.id
            + self.stage
            + self.definition
            + 6
            + self.duration.map_or(0, |width| width + 2)
            + self.metrics.iter().map(|width| width + 2).sum::<usize>()
    }

    fn line(
        &self,
        cursor: &str,
        identity: [&str; 4],
        duration: &str,
        metrics: &[String; USAGE_COLUMN_COUNT],
    ) -> (String, Option<Range<usize>>) {
        use unicode_segmentation::UnicodeSegmentation;

        let widths = [self.status, self.id, self.stage, self.definition];
        let mut line = format!("{cursor} ");
        let mut glyph_range = None;
        for (index, (value, width)) in identity.into_iter().zip(widths).enumerate() {
            if index > 0 {
                line.push_str("  ");
            }
            let cell = truncate_str(value, width);
            if index == 0 && !value.is_empty() && cell == value {
                glyph_range = Some(line.len()..line.len() + cell.len());
            }
            line.push_str(&pad_to_display_width(&cell, width));
        }
        for (value, width) in self.duration.iter().map(|width| (duration, width)).chain(
            metrics
                .iter()
                .zip(&self.metrics)
                .map(|(value, width)| (value.as_str(), width)),
        ) {
            let padding = width.saturating_sub(unicode_width::UnicodeWidthStr::width(value));
            line.push_str(&format!("  {}{value}", " ".repeat(padding)));
        }
        if let Some(mut remaining) = self.clip_width {
            line = line
                .graphemes(true)
                .take_while(|glyph| {
                    let width = unicode_width::UnicodeWidthStr::width(*glyph);
                    if width > remaining {
                        return false;
                    }
                    remaining -= width;
                    true
                })
                .collect();
        }
        let glyph_range = glyph_range.filter(|range| range.end <= line.len());
        (line, glyph_range)
    }

    fn from_runs(runs: &[(&str, &ActiveRun)], now: chrono::DateTime<chrono::Utc>) -> Self {
        let mut w = ColumnWidths {
            status: 0,
            id: 2,
            stage: 5,
            definition: 4,
            duration: Some(UnicodeWidthStr::width(DURATION_HEADER)),
            metrics: USAGE_HEADERS
                .iter()
                .map(|s| unicode_width::UnicodeWidthStr::width(*s))
                .collect(),
            clip_width: None,
        };
        for (id, run) in runs {
            let raw_id = *id;
            let raw_status = run_status(run);
            let raw_stage = run.stage.as_str();
            let raw_def = run.listing_error.as_deref().unwrap_or(&run.definition);
            let cells = run_usage_cells(run);
            let duration = run.duration(now);
            w.duration = Some(w.duration.unwrap_or_default().max(duration.width()));

            // For text columns we measure display width, not byte length.
            w.status = w
                .status
                .max(unicode_width::UnicodeWidthStr::width(raw_status));
            w.id = w.id.max(unicode_width::UnicodeWidthStr::width(raw_id));
            w.stage = w
                .stage
                .max(unicode_width::UnicodeWidthStr::width(raw_stage));
            w.definition = w
                .definition
                .max(unicode_width::UnicodeWidthStr::width(raw_def));
            for (width, cell) in w.metrics.iter_mut().zip(cells) {
                *width = (*width).max(unicode_width::UnicodeWidthStr::width(cell.as_str()));
            }
        }
        w
    }

    fn minimum_width(&self) -> usize {
        let identity_min = self.status + 2 + 5 + 4;
        2 + 3 * 2 + identity_min
    }

    /// Drop usage from the right, then duration, preserving the identity minima.
    fn clamp(&mut self, max_width: usize) {
        let minimum = self.minimum_width();
        const OVERHEAD: usize = 2 + 3 * 2;
        self.clip_width = (max_width < minimum).then_some(max_width);
        while minimum
            + self.duration.map_or(0, |w| w + 2)
            + self.metrics.iter().map(|w| w + 2).sum::<usize>()
            > max_width
        {
            if self.metrics.pop().is_none() {
                self.duration = None;
                break;
            }
        }
        let fixed = OVERHEAD
            + self.duration.map_or(0, |w| w + 2)
            + self.metrics.iter().map(|w| w + 2).sum::<usize>();
        let text_budget = max_width.saturating_sub(fixed);
        let text_desired = self.status + self.id + self.stage + self.definition;
        if text_desired <= text_budget {
            return;
        }
        let mins = [self.status, 2, 5, 4]; // status, id, stage, definition
        let cols = [
            &mut self.status,
            &mut self.id,
            &mut self.stage,
            &mut self.definition,
        ];
        // Iteratively shrink the widest column until we fit.
        loop {
            let current: usize = cols.iter().map(|c| **c).sum();
            if current <= text_budget {
                break;
            }
            let mut best_idx = 0;
            let mut best_excess = 0isize;
            for (i, col) in cols.iter().enumerate() {
                let excess = **col as isize - mins[i] as isize;
                if excess > best_excess {
                    best_excess = excess;
                    best_idx = i;
                }
            }
            if best_excess <= 0 {
                break;
            }
            *cols[best_idx] -= 1;
        }
    }
}

struct PreparedTable {
    widths: ColumnWidths,
    heading: Vec<Line<'static>>,
    footer: Line<'static>,
    heading_height: u16,
    footer_height: u16,
}

struct ListLayout {
    prepared: PreparedTable,
    content: Rect,
    legend: Vec<Line<'static>>,
    table: Rect,
    panes: Option<(Rect, Rect)>,
}

impl RunsView {
    pub fn new() -> Self {
        Self {
            watch_pending: false,
            legend_open: false,
            stream_pane: StreamPane::default(),
            viewport: std::cell::RefCell::default(),
        }
    }

    pub fn jump_target(&mut self, key: char) -> Option<WatchRow> {
        let viewport = self.viewport.get_mut();
        let n = viewport.visible.len();
        if n == 0 {
            return None;
        }
        let index = match key {
            'H' => 0,
            'M' => (n - 1) / 2,
            'L' => n - 1,
            _ => return None,
        };
        viewport.pinned = true;
        Some(viewport.visible[index].clone())
    }

    pub fn release_jump_window(&mut self) {
        self.viewport.get_mut().pinned = false;
    }

    /// Append a line to the inline stream pane.
    pub fn push_stream_line(&mut self, line: String) {
        self.stream_pane.push_stream_line(line);
    }

    /// Clear the inline stream pane's log buffer.
    pub fn clear_stream(&mut self) {
        self.watch_pending = false;
        self.stream_pane.clear_stream();
    }

    fn run_row(
        id: &str,
        run: &ActiveRun,
        selected: bool,
        w: &ColumnWidths,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Line<'static> {
        let style = if selected {
            Style::default()
                .fg(DEFAULT_THEME.midnight)
                .bg(DEFAULT_THEME.cursor)
                .add_modifier(Modifier::BOLD)
        } else {
            Style::default().fg(DEFAULT_THEME.text)
        };

        let sel = if selected { "▶" } else { " " };
        if let Some(error) = &run.listing_error {
            let prefix = format!(
                "{sel} {}  {}  {}  ",
                pad_to_display_width(motif::glyph::FAILED, w.status),
                pad_to_display_width(&truncate_str(id, w.id), w.id),
                " ".repeat(w.stage)
            );
            let width = w.clip_width.unwrap_or_else(|| w.natural_width());
            let text = truncate_str(&format!("{prefix}error: {error}"), width);
            return Line::from(Span::styled(
                text,
                if selected {
                    style
                } else {
                    style.fg(DEFAULT_THEME.danger)
                },
            ));
        }
        let glyph = run_status(run);
        let (text, glyph_range) = w.line(
            sel,
            [glyph, id, &run.stage, &run.definition],
            &run.duration(now),
            &run_usage_cells(run),
        );
        let Some(glyph_range) = glyph_range.filter(|_| !selected) else {
            return Line::from(Span::styled(text, style));
        };
        let color = match run.status.as_str() {
            "running" => DEFAULT_THEME.sunburst,
            "done" => DEFAULT_THEME.success,
            "failed" => DEFAULT_THEME.danger,
            "stopped" => DEFAULT_THEME.accent_secondary,
            _ => DEFAULT_THEME.text,
        };
        Line::from(vec![
            Span::styled(text[..glyph_range.start].to_owned(), style),
            Span::styled(text[glyph_range.clone()].to_owned(), style.fg(color)),
            Span::styled(text[glyph_range.end..].to_owned(), style),
        ])
    }

    fn render_stage_tree(&self, area: Rect, buf: &mut Buffer, ctx: &RenderContext) {
        let mut viewport = self.viewport.borrow_mut();
        let Some(tree) = ctx.watch_tree.filter(|_| area.width > 0 && area.height > 0) else {
            *viewport = WatchViewport::default();
            crate::tui::stage_tree::view::render_window(area, buf, ctx, None);
            return;
        };
        let identity = |key| WatchRow::Tree {
            run_id: tree.run_id.clone(),
            key,
        };
        let reuse = viewport.reusable(area, Some(&identity(tree.cursor.clone())))
            && viewport.visible.iter().all(|row| {
                matches!(row,
                WatchRow::Tree { run_id, .. } if run_id == &tree.run_id)
            });
        let preferred: Vec<_> = if reuse {
            viewport
                .visible
                .iter()
                .filter_map(|row| match row {
                    WatchRow::Tree { key, .. } => Some(key.clone()),
                    _ => None,
                })
                .collect()
        } else {
            Vec::new()
        };
        let visible = crate::tui::stage_tree::view::render_window(
            area,
            buf,
            ctx,
            reuse.then_some(preferred.as_slice()),
        )
        .into_iter()
        .map(identity)
        .collect();
        let pinned = reuse && visible == viewport.visible;
        *viewport = WatchViewport {
            area: Some(area),
            visible,
            pinned,
            ..Default::default()
        };
    }

    fn legend_layout(&self, area: Rect, minimum: u16) -> (Rect, Vec<Line<'static>>) {
        self.duration_legend_layout(area, minimum, DURATION_LABEL)
    }

    fn duration_legend_layout(
        &self,
        area: Rect,
        minimum: u16,
        duration_label: &str,
    ) -> (Rect, Vec<Line<'static>>) {
        let mut lines = Vec::new();
        if !self.legend_open {
            return (area, lines);
        }
        let mut line = String::new();
        for (glyph, label) in std::iter::once((DURATION_HEADER, duration_label))
            .chain(USAGE_HEADERS.into_iter().zip(USAGE_LABELS))
        {
            let entry = format!("{glyph} {label}");
            if entry.width() > area.width as usize {
                return (area, Vec::new());
            }
            if !line.is_empty() && line.width() + 2 + entry.width() > area.width as usize {
                lines.push(Line::from(std::mem::take(&mut line)));
            }
            if !line.is_empty() {
                line.push_str("  ");
            }
            line.push_str(&entry);
        }
        lines.push(Line::from(line));
        let height = lines.len() as u16;
        if area.height < minimum.saturating_add(height) {
            return (area, Vec::new());
        }
        (
            Rect {
                height: area.height - height,
                ..area
            },
            lines,
        )
    }

    fn split_legend_layout(&self, area: Rect, ctx: &RenderContext) -> (Rect, Vec<Line<'static>>) {
        if !self.legend_open {
            return (area, Vec::new());
        }
        let Some((_, _, stream)) = watch_panes(area) else {
            return (area, Vec::new());
        };
        let layout = self.stream_layout(stream, ctx);
        let footer = wrapped_height(&layout.footer_lines, stream.width) as u16;
        self.duration_legend_layout(
            area,
            2.max(footer.saturating_add(1)),
            "root: whole run; stage: span incl. gaps; attempt: elapsed",
        )
    }

    fn render_legend(&self, content: Rect, lines: Vec<Line<'static>>, buf: &mut Buffer) {
        let height = lines.len() as u16;
        Paragraph::new(lines)
            .style(Style::default().fg(DEFAULT_THEME.subtle))
            .render(
                Rect::new(content.x, content.bottom(), content.width, height),
                buf,
            );
    }

    fn with_list_rows<T>(
        ctx: &RenderContext,
        use_rows: impl FnOnce(&[(&str, &ActiveRun)]) -> T,
    ) -> T {
        let mut reserved = ActiveRun::new("idle");
        reserved.definition = "session chat".into();
        let mut temporary = ActiveRun::new("running");
        temporary.stage = "—".into();
        temporary.definition = "—".into();
        let rows: Vec<_> = ctx
            .watch_ids
            .iter()
            .map(|id| {
                let run = match ctx.watch_run_kind(id) {
                    WatchRunKind::Listed(run) => run,
                    WatchRunKind::ReservedSession => &reserved,
                    WatchRunKind::Temporary => &temporary,
                };
                (id.as_str(), run)
            })
            .collect();
        use_rows(&rows)
    }

    fn list_layout(
        &self,
        area: Rect,
        ctx: &RenderContext,
        rows: &[(&str, &ActiveRun)],
    ) -> ListLayout {
        let mut widths = ColumnWidths::from_runs(rows, ctx.now);
        let panes = ctx
            .watch_selection
            .and_then(|_| list_watch_panes(area, widths.natural_width(), widths.minimum_width()));
        let mut table = panes.map_or(area, |(table, _, _)| table);
        widths.clamp(table.width as usize);
        let (heading, footer) = Self::table_chrome(table.width, &widths, rows);
        let heading_height = wrapped_height(&heading, table.width) as u16;
        let footer_height = line_wrapped_height(&footer, table.width) as u16;
        let minimum = heading_height
            .saturating_add(footer_height)
            .saturating_add(1);
        let (content, legend) = self.legend_layout(area, minimum);
        table.height = content.height;
        let panes = panes.map(|(_, mut divider, mut preview)| {
            divider.height = content.height;
            preview.height = content.height;
            (divider, preview)
        });
        ListLayout {
            prepared: PreparedTable {
                widths,
                heading,
                footer,
                heading_height,
                footer_height,
            },
            content,
            legend,
            table,
            panes,
        }
    }

    fn render_table(&self, area: Rect, buf: &mut Buffer, ctx: &RenderContext) {
        Self::with_list_rows(ctx, |rows| {
            let layout = self.list_layout(area, ctx, rows);
            self.render_legend(layout.content, layout.legend, buf);
            self.paint_table(layout.table, buf, ctx, rows, layout.prepared);
            if let Some((divider, preview)) = layout.panes {
                render_watch_divider(divider, buf);
                self.render_stream(preview, buf, ctx);
            }
        });
    }

    fn table_chrome(
        width: u16,
        widths: &ColumnWidths,
        rows: &[(&str, &ActiveRun)],
    ) -> (Vec<Line<'static>>, Line<'static>) {
        let header_style = Style::default()
            .fg(DEFAULT_THEME.heading_primary)
            .add_modifier(Modifier::BOLD);
        let subhead_style = Style::default()
            .fg(DEFAULT_THEME.accent_secondary)
            .add_modifier(Modifier::BOLD);
        let (col_header, _) = widths.line(
            " ",
            ["", "ID", "STAGE", "DEF"],
            DURATION_HEADER,
            &USAGE_HEADERS.map(str::to_string),
        );
        let heading = vec![
            Line::from(Span::styled("  g r e m l i n s", header_style)),
            Line::from(Span::styled(col_header, subhead_style)),
            motif::streamline_rule_brass(width),
        ];
        let running = rows
            .iter()
            .filter(|(_, run)| run.status == "running")
            .count();
        let counts = format!("  {running} running · {} total", rows.len());
        let hint = "? legend";
        let gap = (width as usize).saturating_sub(counts.width() + hint.width());
        let mut footer = Line::from(Span::styled(counts, subhead_style));
        if gap > 0 {
            footer.spans.push(Span::raw(" ".repeat(gap)));
            footer.spans.push(Span::styled(
                hint,
                Style::default().fg(DEFAULT_THEME.subtle),
            ));
        }
        (heading, footer)
    }

    fn paint_table(
        &self,
        area: Rect,
        buf: &mut Buffer,
        ctx: &RenderContext,
        runs: &[(&str, &ActiveRun)],
        prepared: PreparedTable,
    ) {
        for y in 0..area.height {
            for x in 0..area.width {
                buf[(area.x + x, area.y + y)].reset();
            }
        }
        if area.width == 0 || area.height == 0 {
            *self.viewport.borrow_mut() = WatchViewport::default();
            return;
        }

        let PreparedTable {
            widths,
            heading: table_heading,
            footer: footer_line,
            heading_height: header_wrapped,
            footer_height: footer_wrapped,
        } = prepared;

        // Pin the header and footer, and give the run list the space between
        // them. On a one-row viewport the footer wins and the list disappears.
        let footer_rows = footer_wrapped.min(area.height);
        let header_rows = header_wrapped.min(area.height.saturating_sub(footer_rows));
        let body_rows = area
            .height
            .saturating_sub(header_rows)
            .saturating_sub(footer_rows);

        Paragraph::new(table_heading)
            .wrap(Wrap { trim: false })
            .render(Rect::new(area.x, area.y, area.width, header_rows), buf);

        let body_area = Rect::new(
            area.x,
            area.y.saturating_add(header_rows),
            area.width,
            body_rows,
        );
        let rows: Vec<_> = runs
            .iter()
            .map(|(id, _)| WatchRow::List((*id).to_owned()))
            .collect();
        let selected = ctx.watch_selection.map(|id| WatchRow::List(id.to_owned()));
        let mut viewport = self.viewport.borrow_mut();
        let reuse = viewport.reusable(body_area, selected.as_ref())
            && rows.get(viewport.range.clone()) == Some(viewport.visible.as_slice());
        let mut next = WatchViewport {
            area: Some(body_area),
            ..Default::default()
        };
        if rows.is_empty() {
            Paragraph::new(vec![Line::from(Span::styled(
                "  no gremlins",
                Style::default().fg(DEFAULT_THEME.subtle),
            ))])
            .wrap(Wrap { trim: false })
            .render(body_area, buf);
        } else if body_rows > 0 {
            // Each run occupies one terminal line, so the painted window and
            // navigation identities share the same range.
            let selected_idx = selected
                .as_ref()
                .and_then(|selected| rows.iter().position(|row| row == selected))
                .unwrap_or(0);
            let start = if reuse {
                viewport.range.start
            } else {
                selected_idx.saturating_sub(body_rows as usize - 1)
            };
            let end = (start + body_rows as usize).min(rows.len());
            let lines: Vec<_> = runs[start..end]
                .iter()
                .map(|(id, run)| {
                    Self::run_row(id, run, ctx.watch_selection == Some(*id), &widths, ctx.now)
                })
                .collect();
            next.range = start..end;
            next.visible = rows[start..end].to_vec();
            next.pinned = reuse;
            Paragraph::new(lines).render(body_area, buf);
        }

        *viewport = next;
        if footer_rows > 0 {
            let footer_area = Rect::new(
                area.x,
                area.y.saturating_add(header_rows).saturating_add(body_rows),
                area.width,
                footer_rows,
            );
            Paragraph::new(vec![footer_line])
                .wrap(Wrap { trim: false })
                .render(footer_area, buf);
        }
    }

    fn stream_layout(&self, area: Rect, ctx: &RenderContext) -> StreamLayout {
        let mut footer_lines: Vec<Line<'static>> = Vec::new();
        if let Some(message) = ctx.watch_follow_error {
            footer_lines.push(Line::from(Span::styled(
                format!("  ◆ disconnected: {message}"),
                Style::default()
                    .fg(DEFAULT_THEME.danger)
                    .add_modifier(Modifier::BOLD),
            )));
        }
        let footer_wrapped = if footer_lines.is_empty() {
            0
        } else {
            wrapped_height(&footer_lines, area.width) as u16
        };

        let footer_rows = footer_wrapped.min(area.height);
        let body_rows = area.height.saturating_sub(footer_rows);

        StreamLayout {
            footer_lines,
            body: Rect::new(area.x, area.y, area.width, body_rows),
            footer: Rect::new(
                area.x,
                area.y.saturating_add(body_rows),
                area.width,
                footer_rows,
            ),
        }
    }

    fn render_stream(&self, area: Rect, buf: &mut Buffer, ctx: &RenderContext) {
        for y in 0..area.height {
            for x in 0..area.width {
                buf[(area.x + x, area.y + y)].reset();
            }
        }
        if area.width == 0 || area.height == 0 {
            return;
        }

        let layout = self.stream_layout(area, ctx);
        let log_lines = self.stream_pane.log_lines();

        // Tail-anchored by wrapped terminal rows, so a long wrapping entry
        // never pushes the newest output below the visible body.
        render_wrapped_tail(&log_lines, layout.body, buf, layout.body.height as usize);

        if layout.footer.height > 0 {
            Paragraph::new(layout.footer_lines)
                .wrap(Wrap { trim: false })
                .render(layout.footer, buf);
        }
    }
}

fn list_watch_panes(
    area: Rect,
    natural_width: usize,
    minimum_width: usize,
) -> Option<(Rect, Rect, Rect)> {
    if area.height == 0 || area.width < 3 {
        return None;
    }
    let half = (area.width as usize - 3) / 2;
    if half < minimum_width {
        return None;
    }
    let width = natural_width.min(half) as u16;
    Some((
        Rect::new(area.x, area.y, width, area.height),
        Rect::new(area.x + width + 1, area.y, 1, area.height),
        Rect::new(
            area.x + width + 3,
            area.y,
            area.width - width - 3,
            area.height,
        ),
    ))
}

fn render_watch_divider(area: Rect, buf: &mut Buffer) {
    for y in area.y..area.bottom() {
        buf[(area.x, y)]
            .set_symbol(motif::glyph::COLUMN)
            .set_fg(DEFAULT_THEME.code_border);
    }
}

fn watch_panes(area: Rect) -> Option<(Rect, Rect, Rect)> {
    if area.width < 5 || area.height == 0 {
        return None;
    }
    let pane_width = area.width - 3;
    let tree_width = pane_width / 2;
    Some((
        Rect::new(area.x, area.y, tree_width, area.height),
        Rect::new(area.x + tree_width + 1, area.y, 1, area.height),
        Rect::new(
            area.x + tree_width + 3,
            area.y,
            pane_width - tree_width,
            area.height,
        ),
    ))
}

struct StreamLayout {
    footer_lines: Vec<Line<'static>>,
    body: Rect,
    footer: Rect,
}

impl Default for RunsView {
    fn default() -> Self {
        Self::new()
    }
}

impl LiveAreaWidget for RunsView {
    #[cfg(feature = "telemetry")]
    fn name(&self) -> &'static str {
        "runs_view"
    }

    fn size_priority(&self) -> i32 {
        50
    }

    fn min_height(&self, _width: u16, _ctx: &RenderContext) -> u16 {
        0
    }

    fn flexible(&self, _ctx: &RenderContext) -> bool {
        true
    }

    fn render(&mut self, area: Rect, buf: &mut Buffer, ctx: &RenderContext) {
        for y in 0..area.height {
            for x in 0..area.width {
                buf[(area.x + x, area.y + y)].reset();
            }
        }
        if area.width == 0 || area.height == 0 {
            *self.viewport.get_mut() = WatchViewport::default();
            return;
        }

        let area = if ctx.watch_following.is_some() {
            let (content, legend) = self.split_legend_layout(area, ctx);
            self.render_legend(content, legend, buf);
            content
        } else {
            area
        };
        match (ctx.watch_following, watch_panes(area)) {
            (Some(_), Some((tree_area, divider_area, stream_area))) => {
                self.render_stage_tree(tree_area, buf, ctx);
                self.render_stream(stream_area, buf, ctx);
                render_watch_divider(divider_area, buf);
            }
            (Some(_), None) => self.render_stage_tree(area, buf, ctx),
            (None, _) => self.render_table(area, buf, ctx),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tui::app::{ActiveRun, App, Screen};
    use crate::tui::screen_app::{compose, render_context, select_conversation, show_receipt};
    use crate::tui::theme::DEFAULT_THEME;
    use ratatui::{backend::TestBackend, buffer::Buffer, style::Style, text::Line as TuiLine};

    #[test]
    fn command_tooltip_frames_restore_chat_and_never_enter_scrollback() {
        use crate::tui::render_context::TooltipRow;

        let app = App::new("test-project".to_owned());
        let mut ctx = render_context(&app, "0", None, |_| false);
        let rows: Vec<_> = (0..9)
            .map(|index| TooltipRow {
                invocation: format!("/tooltip-{index}"),
                summary: format!("overlay-only-{index}"),
                applies: index != 2,
                highlighted: index == 8,
            })
            .collect();
        let mut live = LiveArea::with_backend(TestBackend::new(64, 16), 64, 16);
        live.bind_target(&app.selected_target);
        for index in 0..30 {
            live.push_transcript_line(format!("transcript row {index}"));
        }
        live.compose_context(&ctx).unwrap();
        let first = live.backend().buffer().clone();
        let scrollback = live.scrollback().to_vec();
        let terminal_scrollback = backend_scrollback(live.backend());
        assert!(!scrollback.is_empty());

        ctx.tooltip = Some(&rows);
        live.compose_context(&ctx).unwrap();
        let second = live.backend().buffer().clone();
        assert_ne!(second, first);
        let rendered = dump_buffer(&second);
        assert!(rendered.contains("» /tooltip-8"));
        assert!(rendered.contains("4 more"));
        assert_eq!(live.scrollback(), scrollback);
        assert_eq!(backend_scrollback(live.backend()), terminal_scrollback);

        ctx.tooltip = None;
        live.compose_context(&ctx).unwrap();
        assert_eq!(live.backend().buffer(), &first);
        assert_eq!(live.scrollback(), scrollback);
        assert_eq!(backend_scrollback(live.backend()), terminal_scrollback);

        ctx.tooltip = Some(&rows);
        for index in 30..60 {
            live.push_transcript_line(format!("transcript row {index}"));
        }
        live.compose_context(&ctx).unwrap();
        assert!(live.scrollback().len() > scrollback.len());
        for history in [
            live.scrollback().to_vec(),
            backend_scrollback(live.backend()),
        ] {
            assert!(history.iter().all(|line| !line.contains("tooltip-")
                && !line.contains("overlay-only-")
                && !line.contains("more")));
        }
    }

    #[test]
    fn watch_body_measurement_matches_painted_layout_without_mutation() {
        for (width, height, following) in [
            (160, 45, true),
            (41, 18, true),
            (13, 8, true),
            (3, 3, true),
            (2, 3, true),
            (1, 3, true),
            (80, 0, true),
            (320, 45, false),
            (320, 8, false),
            (41, 18, false),
        ] {
            for status in ["running", "done", "error"] {
                let mut app = App::new("test-project".to_owned());
                app.on_run_started("long-run-identity".into(), "saved".into(), String::new());
                app.show_runs();
                app.watch_following = following.then(|| "long-run-identity".into());
                app.active_runs.get_mut("long-run-identity").unwrap().status = status.into();
                if status == "error" {
                    app.watch_follow_error = Some("a long disconnected message that wraps".into());
                }
                let mut live =
                    LiveArea::with_backend(TestBackend::new(width, height), width, height);
                live.show_runs();
                for _ in 0..100 {
                    live.push_watch_line("z".into());
                }
                let mut closed_rows = 0;
                for legend_open in [false, true] {
                    live.runs_view_mut().unwrap().legend_open = legend_open;
                    let before = live.curr.clone();
                    let measured = crate::tui::screen_app::watch_body_height(&live, &app);
                    assert_eq!(live.curr, before);
                    assert!(live.scrollback().is_empty());
                    compose(&mut live, &app, None).unwrap();
                    let buffer = live.backend().buffer();
                    let painted = (0..height)
                        .filter(|&y| (0..width).any(|x| buffer[(x, y)].symbol() == "z"))
                        .count();
                    assert_eq!(
                        measured, painted,
                        "{width}x{height} {status}, legend={legend_open}"
                    );
                    if !legend_open {
                        closed_rows = painted;
                    } else if (width, height, status) == (160, 45, "running") {
                        let rendered = dump_buffer(buffer);
                        assert!(rendered.contains("↑ uncached input (prompt minus cached)"));
                        assert!(painted < closed_rows);
                    }
                }
            }
        }
    }

    #[test]
    fn watch_body_measurement_is_zero_without_a_visible_stream() {
        let mut app = App::new("test-project".to_owned());
        let live = LiveArea::with_backend(TestBackend::new(81, 24), 81, 24);
        app.watch_following = Some("run".into());
        assert_eq!(crate::tui::screen_app::watch_body_height(&live, &app), 0);
        app.show_runs();
        app.watch_following = None;
        assert_eq!(crate::tui::screen_app::watch_body_height(&live, &app), 0);
    }

    #[test]
    fn watch_seed_trims_formatted_rows_and_preserves_fragment_and_done_state() {
        let mut live = LiveArea::with_backend(TestBackend::new(80, 24), 80, 24);
        live.show_runs();
        let frame = |event: serde_json::Value| {
            serde_json::json!({"ts":1,"seq":1,"corr_id":"r:R:s:inspect", "event":event}).to_string()
        };
        let chunk = |text: &str| frame(serde_json::json!({"type":"stream_chunk", "text":text}));
        live.seed_watch_lines(
            vec![
                "old".into(),
                "   ".into(),
                chunk("first\nsecond\npar"),
                chunk("tial"),
            ],
            2,
        );
        let pane = &live.runs_view_mut().unwrap().stream_pane;
        assert_eq!(pane.log_lines().len(), 2);
        assert_eq!(pane.stream_lines[0].text, "second");
        assert_eq!(pane.stream_lines[1].text, "partial");
        assert!(pane.stream_tail_open);
        live.push_watch_line(chunk("-continued"));
        assert_eq!(
            live.runs_view_mut()
                .unwrap()
                .stream_pane
                .stream_lines
                .back()
                .unwrap()
                .text,
            "partial-continued"
        );
        live.push_watch_line(frame(serde_json::json!({"type":"done", "text":"first\nsecond\npartial-continued", "summary":""})));
        let pane = &live.runs_view_mut().unwrap().stream_pane;
        assert_eq!(pane.log_lines().len(), 3);
        assert_eq!(pane.stream_lines.back().unwrap().text, "── done");
        live.seed_watch_lines(vec![chunk("discarded")], 0);
        let pane = &live.runs_view_mut().unwrap().stream_pane;
        assert!(pane.log_lines().is_empty());
        assert_eq!(pane.streamed_agent_text, "discarded");
    }

    /// Helper: write a single text line at a given row.
    use crate::tui::app::Target;

    fn put_line(buf: &mut Buffer, y: u16, text: &str) {
        buf.set_string(0, y, text, Style::default());
    }

    /// Dump the backend's visible buffer as trimmed rows.
    fn dump_buffer(buf: &Buffer) -> String {
        let area = buf.area;
        let mut rows: Vec<String> = Vec::new();
        for y in 0..area.height {
            let row: String = (0..area.width)
                .map(|x| buf[(x, y)].symbol())
                .collect::<String>();
            rows.push(row.trim_end().to_string());
        }
        while rows.last().is_some_and(|r| r.is_empty()) {
            rows.pop();
        }
        rows.join("\n")
    }

    /// Returns the backend's internal scrollback buffer as trimmed
    /// strings, oldest first.
    fn backend_scrollback(backend: &TestBackend) -> Vec<String> {
        let sb = backend.scrollback();
        if sb.area.height == 0 {
            return Vec::new();
        }
        let w = sb.area.width as usize;
        (0..sb.area.height)
            .map(|y| {
                let row: String = (0..w).map(|x| sb[(x as u16, y)].symbol()).collect();
                trim_end_in_place(row)
            })
            .collect()
    }

    fn trim_end_in_place(mut s: String) -> String {
        let trimmed = s.trim_end();
        if trimmed.len() < s.len() {
            s.truncate(trimmed.len());
        }
        s
    }

    fn plain(s: &str) -> TuiLine<'static> {
        TuiLine::from(ratatui::text::Span::styled(
            s.to_string(),
            Style::default().fg(DEFAULT_THEME.text),
        ))
    }

    /// Create a LiveArea<TestBackend> with the given dimensions.
    fn chat_test_area(cols: u16, rows: u16) -> (LiveArea<TestBackend>, App) {
        let live = new_live(cols, rows);
        let mut app = App::new("test-project".to_owned());
        app.project_name = "gremlins".to_string();
        (live, app)
    }

    fn prompted_chat_test_area() -> (LiveArea<TestBackend>, App) {
        let (mut live, app) = chat_test_area(80, 12);
        live.submit_prompt("hi".to_string());
        (live, app)
    }

    fn new_live(cols: u16, rows: u16) -> LiveArea<TestBackend> {
        LiveArea::with_backend(TestBackend::new(cols, rows), cols, rows)
    }

    fn bottom_row(live: &LiveArea<TestBackend>) -> String {
        let buf = live.backend().buffer();
        (0..buf.area.width)
            .map(|x| buf[(x, buf.area.height - 1)].symbol())
            .collect::<String>()
            .trim_end()
            .to_string()
    }

    #[test]
    fn watch_snapshot_table_jumps_retain_run_window() {
        let mut app = App::new("test-project".to_owned());
        for id in ["0", "a", "b", "c", "d", "e", "f"] {
            app.active_runs.insert(id.into(), ActiveRun::new("running"));
        }
        let mut ctx = render_context(&app, "0", None, |_| false);
        ctx.watch_ids = ["0", "a", "b", "c", "d", "e", "f"]
            .map(String::from)
            .to_vec();
        ctx.watch_selection = Some("d");
        // Leave four body rows for adjacent run identities.
        let area = Rect::new(0, 0, 240, 8);
        let mut buf = Buffer::empty(area);
        let mut view = RunsView::new();
        view.render_table(area, &mut buf, &ctx);
        let expected: Vec<_> = ["a", "b", "c", "d"]
            .map(|id| WatchRow::List(id.into()))
            .to_vec();
        assert_eq!(view.viewport.borrow().visible, expected);
        for (key, id) in [('H', "a"), ('M', "b"), ('L', "d")] {
            assert_eq!(view.jump_target(key), Some(WatchRow::List(id.into())));
            ctx.watch_selection = Some(id);
            view.render_table(area, &mut buf, &ctx);
            assert_eq!(view.viewport.borrow().visible, expected);
            assert!(view.viewport.borrow().pinned);
        }
        view.release_jump_window();
        assert!(!view.viewport.borrow().pinned);
        view.jump_target('H');
        view.render_table(Rect::new(0, 0, 240, 6), &mut buf, &ctx);
        assert!(!view.viewport.borrow().pinned);
        assert_eq!(
            view.viewport.borrow().visible,
            vec![WatchRow::List("c".into()), WatchRow::List("d".into())]
        );
        assert_eq!(view.jump_target('H'), Some(WatchRow::List("c".into())));
        assert_eq!(view.jump_target('M'), Some(WatchRow::List("c".into())));
        assert_eq!(view.jump_target('L'), Some(WatchRow::List("d".into())));
        view.render_table(Rect::new(0, 0, 240, 0), &mut buf, &ctx);
        assert_eq!(view.jump_target('H'), None);
        ctx.watch_ids.clear();
        view.render_table(area, &mut buf, &ctx);
        assert_eq!(view.jump_target('L'), None);
    }

    #[test]
    fn watch_snapshot_clipping_run_rows_and_height_changes() {
        let mut app = App::new("test-project".to_owned());
        app.active_runs
            .insert("listed".into(), ActiveRun::new("running"));
        for attempt in ["one", "two"] {
            app.live_executions.insert(
                attempt.into(),
                LiveExecution {
                    run_id: "orphan".into(),
                    stage: "stage".into(),
                    stage_type: "exec".into(),
                    stage_run_id: attempt.into(),
                },
            );
        }
        let mut view = RunsView::new();
        let area = Rect::new(0, 0, 240, 8);
        let mut buf = Buffer::empty(area);
        let mut ctx = render_context(&app, "0", None, |_| false);
        ctx.watch_ids = vec!["listed".into(), "orphan".into()];
        ctx.watch_selection = Some("orphan");
        let expected = vec![
            WatchRow::List("listed".into()),
            WatchRow::List("orphan".into()),
        ];
        view.render_table(area, &mut buf, &ctx);
        assert_eq!(view.viewport.borrow().visible, expected);
        let text = dump_buffer(&buf);
        assert!(text.contains("2 running · 2 total"), "{text}");
        assert_eq!(text.matches("orphan").count(), 1, "{text}");
        assert_eq!(view.jump_target('L'), Some(WatchRow::List("orphan".into())));
        for width in [24, 240] {
            view.render_table(Rect::new(0, 0, width, 8), &mut buf, &ctx);
            assert_eq!(view.viewport.borrow().visible, expected);
            assert_eq!(view.jump_target('L'), Some(WatchRow::List("orphan".into())));
        }
        drop(ctx);
        app.live_executions.insert(
            "third-turn".into(),
            LiveExecution {
                run_id: "third".into(),
                stage: "stage".into(),
                stage_type: "exec".into(),
                stage_run_id: "third-turn".into(),
            },
        );
        let mut ctx = render_context(&app, "0", None, |_| false);
        ctx.watch_ids = vec!["listed".into(), "orphan".into(), "third".into()];
        ctx.watch_selection = Some("orphan");
        view.render_table(area, &mut buf, &ctx);
        let text = dump_buffer(&buf);
        assert!(text.contains("third"), "{text}");
        assert!(text.contains("3 running · 3 total"), "{text}");
        assert_eq!(view.jump_target('H'), Some(WatchRow::List("listed".into())));
        assert_eq!(view.jump_target('L'), Some(WatchRow::List("third".into())));
        view.render_table(Rect::new(0, 0, 240, 1), &mut buf, &ctx);
        assert_eq!(view.jump_target('H'), None);
        drop(ctx);
        app.active_runs
            .insert("orphan".into(), ActiveRun::new("running"));
        let mut ctx = render_context(&app, "0", None, |_| false);
        ctx.watch_ids = vec!["listed".into(), "orphan".into()];
        ctx.watch_selection = Some("orphan");
        view.render_table(area, &mut buf, &ctx);
        assert_eq!(view.viewport.borrow().visible, expected);
        assert_eq!(view.jump_target('L'), Some(WatchRow::List("orphan".into())));
    }

    #[test]
    fn watch_snapshot_tree_jumps_pin_both_pane_widths() {
        use crate::tui::stage_tree::RowKey;
        let app = App::new("test-project".to_owned());
        // Width one exercises the tree-only fallback; wide Watch splits tree/log.
        for width in [1, 480] {
            let mut tree = scrolling_tree();
            let area = Rect::new(0, 0, width, 6);
            tree.cursor = RowKey::Stage("stage7".into());
            let mut buf = Buffer::empty(area);
            let mut view = RunsView::new();
            let paint = |view: &mut RunsView,
                         tree: &crate::tui::stage_tree::StageTree,
                         area,
                         buf: &mut Buffer| {
                let mut ctx = render_context(&app, "0", None, |_| false);
                ctx.watch_tree = Some(tree);
                ctx.watch_following = Some("root");
                view.render(area, buf, &ctx);
            };
            paint(&mut view, &tree, area, &mut buf);
            let expected = view.viewport.borrow().visible.clone();
            assert_eq!(expected.len(), 5);
            assert_eq!(
                expected,
                (3..=7)
                    .map(|index| WatchRow::Tree {
                        run_id: "root".into(),
                        key: RowKey::Stage(format!("stage{index}"))
                    })
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                view.viewport.borrow().area,
                Some(if width == 1 {
                    Rect::new(0, 0, 1, 6)
                } else {
                    Rect::new(0, 0, 238, 6)
                })
            );
            for (key, index) in [('H', 0), ('M', 2), ('L', 4)] {
                let target = view.jump_target(key).unwrap();
                assert_eq!(target, expected[index]);
                let WatchRow::Tree { run_id, key } = target else {
                    panic!("not tree")
                };
                assert_eq!(run_id, "root");
                tree.cursor = key;
                paint(&mut view, &tree, area, &mut buf);
                assert_eq!(view.viewport.borrow().visible, expected);
            }
            tree.cursor = RowKey::Stage("stage0".into());
            paint(&mut view, &tree, area, &mut buf);
            assert!(!view.viewport.borrow().pinned);
            view.jump_target('H');
            paint(&mut view, &tree, Rect::new(0, 0, area.width, 4), &mut buf);
            assert!(!view.viewport.borrow().pinned);
            paint(&mut view, &tree, Rect::new(0, 0, 0, 0), &mut buf);
            assert_eq!(view.jump_target('M'), None);
        }
    }

    #[test]
    fn following_composes_tree_instead_of_run_table() {
        let app = App::new("test-project".to_owned());
        let tree = crate::tui::stage_tree::StageTree::new("root".into());
        let mut ctx = render_context(&app, "0", None, |_| false);
        ctx.watch_following = Some("root");
        ctx.watch_tree = Some(&tree);
        let area = Rect::new(0, 0, 40, 8);
        let mut buf = Buffer::empty(area);
        RunsView::new().render(area, &mut buf, &ctx);
        let header = (0..20).map(|x| buf[(x, 0)].symbol()).collect::<String>();
        assert!(header.contains("Run / stage"), "{header}");
        let left = (0..20).map(|x| buf[(x, 1)].symbol()).collect::<String>();
        assert!(left.contains('◈'), "{left}");
        let text = dump_buffer(&buf);
        assert!(!text.contains("g r e m l i n s"));
        assert!(!text.contains("DEF"));
        for y in 0..area.height {
            assert_eq!(buf[(19, y)].symbol(), "│");
            assert_eq!(buf[(19, y)].fg, DEFAULT_THEME.code_border);
            assert_eq!(buf[(18, y)].symbol(), " ");
            assert_eq!(buf[(20, y)].symbol(), " ");
        }

        let narrow = Rect::new(0, 0, 5, 8);
        let mut buf = Buffer::empty(narrow);
        let mut view = RunsView::new();
        view.push_stream_line("X".into());
        view.render(narrow, &mut buf, &ctx);
        assert_eq!(buf[(1, 0)].symbol(), " ");
        assert_eq!(buf[(2, 0)].symbol(), "│");
        assert_eq!(buf[(2, 0)].fg, DEFAULT_THEME.code_border);
        assert_eq!(buf[(3, 0)].symbol(), " ");
        assert_eq!(buf[(4, 0)].symbol(), "X");
        let tree_only = Rect::new(0, 0, 4, 8);
        let mut actual = Buffer::empty(tree_only);
        view.render(tree_only, &mut actual, &ctx);
        let mut expected = Buffer::empty(tree_only);
        crate::tui::stage_tree::view::render(tree_only, &mut expected, &ctx);
        assert_eq!(actual, expected);

        let area = Rect::new(0, 0, 120, 24);
        let mut buf = Buffer::empty(area);
        let mut view = RunsView::new();
        view.legend_open = true;
        let (content, legend) = view.split_legend_layout(area, &ctx);
        assert!(!legend.is_empty());
        let (_, divider, _) = watch_panes(content).unwrap();
        view.render(area, &mut buf, &ctx);
        for y in divider.y..divider.bottom() {
            assert_eq!(buf[(divider.x, y)].symbol(), "│");
            assert_eq!(buf[(divider.x, y)].fg, DEFAULT_THEME.code_border);
        }
        for y in content.bottom()..area.bottom() {
            assert_ne!(buf[(divider.x, y)].symbol(), "│");
        }
    }

    #[test]
    fn run_list_previews_output_at_its_natural_width() {
        let mut app = App::new("test-project".to_owned());
        app.on_run_started("run-A".into(), "saved".into(), String::new());
        app.show_runs();
        let mut ctx = render_context(&app, "0", None, |_| false);
        ctx.watch_ids = vec!["run-A".into()];
        let natural = 46;
        let mut view = RunsView::new();
        view.push_stream_line("preview output".into());
        for legend_open in [false, true] {
            view.legend_open = legend_open;
            let area = Rect::new(0, 0, natural * 2 + 3, 16);
            let mut buf = Buffer::empty(area);
            view.render(area, &mut buf, &ctx);
            let left = (0..area.height)
                .map(|y| {
                    (0..natural)
                        .map(|x| buf[(x, y)].symbol())
                        .collect::<String>()
                })
                .collect::<Vec<_>>();
            assert!(left[0].contains("g r e m l i n s"));
            assert!(left[3].contains("▶"));
            assert!(left[3].contains("run-A"));
            assert!(left[3].contains("saved"));
            assert_eq!(buf[(45, 3)].symbol(), "-");
            let legend_start = (0..area.height).find(|&y| {
                (0..area.width)
                    .map(|x| buf[(x, y)].symbol())
                    .collect::<String>()
                    .contains("whole run including pauses")
            });
            assert_eq!(legend_start.is_some(), legend_open);
            let divider_end = legend_start.unwrap_or(area.height);
            for y in 0..divider_end {
                assert_eq!(buf[(natural, y)].symbol(), " ");
                assert_eq!(buf[(natural + 1, y)].symbol(), "│");
                assert_eq!(buf[(natural + 1, y)].fg, DEFAULT_THEME.code_border);
                assert_eq!(buf[(natural + 2, y)].symbol(), " ");
            }
            let preview_text = (0..divider_end)
                .map(|y| {
                    (natural + 3..area.width)
                        .map(|x| buf[(x, y)].symbol())
                        .collect::<String>()
                })
                .collect::<Vec<_>>()
                .join("\n");
            assert!(preview_text.contains("preview output"));
            for y in divider_end..area.bottom() {
                assert_ne!(buf[(natural + 1, y)].symbol(), "│");
            }
            let mut unselected = render_context(&app, "0", None, |_| false);
            unselected.watch_selection = None;
            let mut buf = Buffer::empty(area);
            view.render(area, &mut buf, &unselected);
            assert!(!dump_buffer(&buf).contains('│'));
            assert!(!dump_buffer(&buf).contains("preview output"));
            assert_eq!(buf[(94, 2)].symbol(), "─");
            assert_eq!(buf[(94, 2)].fg, DEFAULT_THEME.code_border);
        }
    }

    #[test]
    fn run_list_keeps_preview_with_long_ids() {
        let mut app = App::new("test-project".to_owned());
        let long_id = format!("failed-persistence-{}", "a".repeat(32));
        app.on_run_started(long_id.clone(), "saved".into(), String::new());
        app.on_run_started("run-A".into(), "saved".into(), String::new());
        app.show_runs();
        let mut ctx = render_context(&app, "0", None, |_| false);
        ctx.watch_ids = vec!["run-A".into(), long_id];
        ctx.watch_selection = Some("run-A");
        let mut view = RunsView::new();
        view.push_stream_line("selected run preview".into());
        let area = Rect::new(0, 0, 160, 16);
        let half = (area.width - 3) / 2;
        let mut buf = Buffer::empty(area);
        view.render(area, &mut buf, &ctx);

        let preview = (0..area.height)
            .map(|y| {
                (half + 1..area.width)
                    .map(|x| buf[(x, y)].symbol())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(preview.contains("selected run preview"));
        assert_eq!(buf[(half - 1, 2)].symbol(), "═");
        for y in 0..area.height {
            assert_eq!(buf[(half, y)].symbol(), " ");
        }
    }

    fn scrolling_tree() -> crate::tui::stage_tree::StageTree {
        use crate::tui::stage_tree::{RowKey, RowKind, StageKind, StageRow, StageTree, Status};
        let mut tree = StageTree::new("root".into());
        for index in 0..10 {
            let name = format!("stage{index}");
            tree.rows.push(StageRow {
                key: RowKey::Stage(name.clone()),
                connectors: vec![],
                path: name.clone(),
                name,
                kind: RowKind::Stage(StageKind::Exec),
                depth: 1,
                status: Status::Pending,
            });
        }
        tree.cursor = RowKey::Stage("stage9".into());
        tree
    }

    fn paint_tree_layout(split: bool, area: Rect, buf: &mut Buffer, ctx: &RenderContext) {
        let mut view = RunsView::new();
        if split {
            view.render(area, buf, ctx);
        } else {
            view.render_stage_tree(area, buf, ctx);
        }
    }

    #[test]
    fn tree_layouts_pin_headers_and_keep_last_selection_visible_at_small_heights() {
        let app = App::new("test-project".to_owned());
        let tree = scrolling_tree();
        let mut ctx = render_context(&app, "0", None, |_| false);
        ctx.watch_tree = Some(&tree);
        ctx.watch_following = Some("root");
        for split in [false, true] {
            for height in [4, 2, 1, 0] {
                let pane_width = 240;
                let area = Rect::new(3, 2, pane_width * if split { 2 } else { 1 }, height);
                let mut buf = Buffer::empty(Rect::new(0, 0, 490, 8));
                put_line(&mut buf, 7, "untouched");
                let before = buf.clone();
                paint_tree_layout(split, area, &mut buf, &ctx);
                if height == 0 {
                    assert_eq!(buf, before);
                    continue;
                }
                let tree_area = if split {
                    watch_panes(area).unwrap().0
                } else {
                    area
                };
                let row = |y| {
                    (tree_area.x..tree_area.right())
                        .map(|x| buf[(x, y)].symbol())
                        .collect::<String>()
                };
                if height > 1 {
                    let header = row(area.y);
                    assert_eq!(
                        header.split_whitespace().collect::<Vec<_>>().join(" "),
                        "Run / stage ◷ ↑ ↓ ∴ % Σ↑ ↻"
                    );
                    assert!(!row(area.y + 1).contains("root"));
                } else {
                    assert!(!row(area.y).contains("Run / stage"));
                }
                let last = area.y + height - 1;
                assert!(row(last).contains("stage9"), "{}", row(last));
                assert!(buf[(area.x, last)]
                    .modifier
                    .contains(ratatui::style::Modifier::REVERSED));
                assert_eq!(buf[(0, 7)], before[(0, 7)]);
            }
        }
    }

    #[test]
    fn tree_usage_metrics_align_under_headers_in_full_and_split_layouts() {
        use crate::tui::stage_tree::{RowKey, Status};
        use gremlins::executor::gremlin::RunUsage;
        use unicode_width::UnicodeWidthStr;

        let mut app = App::new("test-project".to_owned());
        let mut run = ActiveRun::new("running");
        run.stage = "stage9".into();
        app.active_runs.insert("root".into(), run);
        let mut tree = scrolling_tree();
        tree.rows.last_mut().unwrap().status = Status::Running;
        // Keep the running root visible: its former Activity text was "stage9".
        tree.rows
            .retain(|row| row.key == RowKey::Root || row.key == RowKey::Stage("stage9".into()));
        tree.apply_usage(
            1,
            [
                (
                    RowKey::Root,
                    RunUsage {
                        prompt_tokens: Some(2468),
                        completion_tokens: Some(135),
                        cached_input_tokens: Some(617),
                        reasoning_tokens: Some(92),
                        turns: Some(8),
                        ..RunUsage::default()
                    },
                ),
                (
                    RowKey::Stage("stage9".into()),
                    RunUsage {
                        prompt_tokens: Some(1234),
                        completion_tokens: Some(56),
                        cached_input_tokens: Some(617),
                        reasoning_tokens: Some(89),
                        turns: Some(7),
                        ..RunUsage::default()
                    },
                ),
            ],
        );
        let mut ctx = render_context(&app, "0", None, |_| false);
        ctx.watch_tree = Some(&tree);
        ctx.watch_following = Some("root");
        for split in [false, true] {
            let area = Rect::new(3, 2, if split { 480 } else { 240 }, 3);
            let pane = if split {
                watch_panes(area).unwrap().0
            } else {
                area
            };
            let mut buf = Buffer::empty(Rect::new(0, 0, 490, 8));
            paint_tree_layout(split, area, &mut buf, &ctx);
            let row = |y| {
                (pane.x..pane.right())
                    .map(|x| buf[(x, y)].symbol())
                    .collect::<String>()
            };
            let header = row(pane.y);
            assert_eq!(
                header.split_whitespace().collect::<Vec<_>>().join(" "),
                "Run / stage ◷ ↑ ↓ ∴ % Σ↑ ↻"
            );
            let selected = row(pane.bottom() - 1);
            for (label, value) in [
                ("↑", "617"),
                ("↓", "56"),
                ("∴", "89"),
                ("%", "50%"),
                ("Σ↑", "1.23k"),
                ("↻", "7"),
            ] {
                let end =
                    UnicodeWidthStr::width(&header[..header.find(label).unwrap() + label.len()]);
                let cells = selected.chars().collect::<Vec<_>>();
                assert_eq!(
                    cells[end - value.len()..end].iter().collect::<String>(),
                    value,
                    "split={split}, label={label}: {selected}"
                );
                assert_eq!(cells[end - value.len() - 1], ' ');
            }
            assert!(selected.contains('▶'), "{selected}");
            let root = row(pane.y + 1);
            assert!(root.contains("root"), "{root}");
            assert!(!root.contains("stage9"), "split={split}: {root}");
            for (label, value) in [
                ("↑", "1.85k"),
                ("↓", "135"),
                ("∴", "92"),
                ("%", "25%"),
                ("Σ↑", "2.47k"),
                ("↻", "8"),
            ] {
                let end =
                    UnicodeWidthStr::width(&header[..header.find(label).unwrap() + label.len()]);
                let cells = root.chars().collect::<Vec<_>>();
                assert_eq!(
                    cells[end - value.len()..end].iter().collect::<String>(),
                    value,
                    "split={split}, label={label}: {root}"
                );
            }
        }
    }

    #[test]
    fn tree_usage_labels_follow_pane_width_not_terminal_width() {
        let app = App::new("test-project".to_owned());
        let tree = scrolling_tree();
        let mut ctx = render_context(&app, "0", None, |_| false);
        ctx.watch_tree = Some(&tree);
        ctx.watch_following = Some("root");
        for (width, expected) in [(60, "Run / stage ◷ ↑ ↓ ∴ % Σ↑ ↻"), (26, "Run / stage")]
        {
            let area = Rect::new(5, 2, width, 4);
            let pane = watch_panes(area).unwrap().0;
            for split in [false, true] {
                let mut buf = Buffer::empty(Rect::new(0, 0, 240, 8));
                paint_tree_layout(split, if split { area } else { pane }, &mut buf, &ctx);
                let row = |y| {
                    (pane.x..pane.right())
                        .map(|x| buf[(x, y)].symbol())
                        .collect::<String>()
                };
                let header = row(pane.y);
                assert_eq!(
                    header.split_whitespace().collect::<Vec<_>>().join(" "),
                    expected,
                    "split={split}, pane width={}",
                    pane.width
                );
                let selected = row(pane.bottom() - 1);
                if pane.width >= 12 {
                    assert!(selected.contains("stage9"), "{selected}");
                } else {
                    assert!(selected.contains("sta"), "{selected}");
                }
            }
        }
    }

    #[test]
    fn render_context_running_flag_tracks_daemon_run_status() {
        let mut app = App::new("test-project".to_owned());
        assert!(!render_context(&app, "0", None, |_| false).has_running_runs);

        app.active_runs.insert("run".into(), ActiveRun::new("done"));
        assert!(!render_context(&app, "1", None, |_| false).has_running_runs);

        app.active_runs.get_mut("run").unwrap().status = "running".into();
        assert!(render_context(&app, "1", None, |_| false).has_running_runs);

        app.active_runs.get_mut("run").unwrap().status = "stopped".into();
        assert!(!render_context(&app, "1", None, |_| false).has_running_runs);
    }

    fn composed_text(live: &mut LiveArea<TestBackend>, app: &App) -> String {
        compose(live, app, None).unwrap();
        dump_buffer(live.backend().buffer())
    }

    #[test]
    fn selected_identity_survives_missing_metadata_and_follow_failure() {
        use crate::tui::app::Target;
        let mut app = App::new("test-project".to_owned());
        app.migrate_chat_run_id("reserved-chat".into());
        let mut live = new_live(160, 20);
        compose(&mut live, &app, None).unwrap();
        assert!(bottom_row(&live).starts_with("Gremlin: chat · reserved-chat"));
        for id in ["headless-a", "headless-b"] {
            let mut run = ActiveRun::new("running");
            run.definition = "same-definition".into();
            app.active_runs.insert(id.into(), run);
            select_conversation(&mut live, &mut app, Target::from_run(id));
            compose(&mut live, &app, None).unwrap();
            assert!(bottom_row(&live).starts_with(&format!("Gremlin: same-definition · {id}")));
        }
        for id in ["invocation-a", "invocation-b"] {
            select_conversation(
                &mut live,
                &mut app,
                Target::invocation("reserved-chat", "agent", id),
            );
            compose(&mut live, &app, None).unwrap();
            assert!(bottom_row(&live)
                .starts_with(&format!("Gremlin: chat · reserved-chat / agent · {id}")));
        }
        select_conversation(
            &mut live,
            &mut app,
            Target::invocation("headless-b", String::new(), "exact-b"),
        );
        app.active_runs.clear();
        app.watch_follow_error = Some("failed follow".into());
        compose(&mut live, &app, None).unwrap();
        assert!(bottom_row(&live).starts_with("Gremlin: headless-b / exact-b"));
    }

    #[test]
    fn watch_identity_tracks_selection_not_inline_preview_and_replacements() {
        use crate::tui::app::Target;
        let mut app = App::new("test-project".to_owned());
        app.migrate_chat_run_id("chat-a".into());
        let mut live = new_live(120, 24);
        let mut run = ActiveRun::new("running");
        run.definition = "pipeline".into();
        app.active_runs.insert("run-b".into(), run);
        compose(&mut live, &app, None).unwrap();
        for commit in [false, true] {
            app.show_runs();
            live.show_runs();
            app.watch_selection = Some("run-b".into());
            app.watch_following = Some("run-b".into());
            app.watch_tree = Some(crate::tui::stage_tree::StageTree::new("run-b".into()));
            for _ in 0..100 {
                live.push_watch_line("B_ONLY_PREVIEW".into());
            }
            compose(&mut live, &app, None).unwrap();
            assert!(bottom_row(&live).starts_with("Gremlin: chat · chat-a"));
            assert!(dump_buffer(live.backend().buffer()).contains("B_ONLY_PREVIEW"));
            assert!(!bottom_row(&live).contains("B_ONLY_PREVIEW"));
            assert!(backend_scrollback(live.backend()).is_empty());
            if commit {
                let target = app.watch_target().unwrap();
                select_conversation(&mut live, &mut app, target);
            }
            app.exit_screen();
            live.exit_screen_view();
            compose(&mut live, &app, None).unwrap();
            let expected = if commit {
                "Gremlin: pipeline · run-b"
            } else {
                "Gremlin: chat · chat-a"
            };
            assert!(bottom_row(&live).starts_with(expected));
            assert!(!dump_buffer(live.backend().buffer()).contains("B_ONLY_PREVIEW"));
        }
        app.show_runs();
        live.show_runs();
        compose(&mut live, &app, None).unwrap();
        assert!(bottom_row(&live).starts_with("Gremlin: pipeline · run-b"));
        app.migrate_chat_run_id("chat-new".into());
        compose(&mut live, &app, None).unwrap();
        assert!(bottom_row(&live).starts_with("Gremlin: pipeline · run-b"));
        select_conversation(&mut live, &mut app, Target::from_run("chat-new"));
        compose(&mut live, &app, None).unwrap();
        assert!(bottom_row(&live).starts_with("Gremlin: chat · chat-new"));
        app.migrate_chat_run_id("chat-newer".into());
        compose(&mut live, &app, None).unwrap();
        assert!(bottom_row(&live).starts_with("Gremlin: chat · chat-newer"));
        app.exit_screen();
        live.exit_screen_view();
        compose(&mut live, &app, None).unwrap();
        assert!(bottom_row(&live).starts_with("Gremlin: chat · chat-newer"));
        assert!(backend_scrollback(live.backend()).is_empty());
    }

    #[test]
    fn migrate_target_preserves_live_and_parked_conversation_state() {
        use crate::tui::app::{ConversationStatus, Target};

        for background in [false, true] {
            let mut app = App::new("test-project".to_owned());
            let mut live = new_live(80, 24);
            let old = app.session_chat_target();
            let new = Target::from_run("identified");
            let other = Target::from_run("other");
            live.bind_target(&app.selected_target);

            live.submit_prompt("prompt".into());
            live.with_target_transcript(&old, |transcript, reasoning| {
                transcript.push_response("partial response");
                reasoning.start(chrono::Utc::now());
                reasoning.reasoning("live reasoning", chrono::Utc::now());
            });
            identity_draft(&mut app, "next draft", 4);
            live.set_target_active_request(&app.selected_target, true);
            live.set_target_chat_model(&app.selected_target, Some("model".into()));
            if background {
                select_conversation(&mut live, &mut app, other.clone());
                identity_draft(&mut app, "other draft", 2);
            }

            live.migrate_target(&old, new.clone());
            app.migrate_chat_run_id("identified".into());
            assert!(!live.target_states.contains_key(&old));
            assert_eq!(
                app.conversation_status(&new, |target| live.target_active_request(target)),
                ConversationStatus::Running
            );
            if background {
                assert_eq!(app.selected_target, other);
                assert_eq!(app.input.text(), "other draft");
                assert_eq!(app.input_cursor, 2);
                assert!(!live.target_active_request(&app.selected_target));
                select_conversation(&mut live, &mut app, new.clone());
            }
            assert_eq!(app.selected_target, new);
            assert_eq!(live.active_target.as_ref(), Some(&new));
            assert_eq!(app.input.text(), "next draft");
            assert_eq!(app.input_cursor, 4);
            assert!(live.target_active_request(&app.selected_target));
            assert_eq!(live.target_chat_model(&app.selected_target), Some("model"));
            assert_eq!(live.response_text(), "partial response");
            assert!(live.target_has_current_turn(&new));
            assert!(live.scene.reasoning.active());
            assert!(!live.scene.reasoning.is_empty());
            live.migrate_target(&new, new.clone());
            assert_eq!(live.response_text(), "partial response");
        }
    }

    fn receipt_bus_output(live: &mut LiveArea<TestBackend>, target: &Target) {
        live.with_target_transcript(target, |transcript, _| {
            transcript.push_transcript_block(vec!["unique operator message".into()]);
            transcript.push_response("unique model response");
            transcript.finish_turn(crate::tui::widgets::TurnEnding::Completed);
        });
    }

    fn show_operator_receipt(live: &mut LiveArea<TestBackend>, app: &App, target: &Target) {
        show_receipt(
            live,
            app,
            crate::tui::app::Receipt {
                target: target.clone(),
                text: "unique operator message [execution run/original]".into(),
                result: Ok(()),
            },
        );
    }

    #[test]
    fn visible_non_session_chat_receipt_confirms_delivery_without_repeating_the_body() {
        use crate::tui::app::Target;

        for target in [
            Target::from_run("run"),
            Target::invocation("run", "review", "original"),
        ] {
            for bus_first in [true, false] {
                let mut live = new_live(100, 24);
                let mut app = App::new("test-project".to_owned());
                select_conversation(&mut live, &mut app, target.clone());
                identity_draft(&mut app, "visible draft", 4);
                if bus_first {
                    receipt_bus_output(&mut live, &target);
                }
                show_operator_receipt(&mut live, &app, &target);
                assert_eq!(app.input.text(), "visible draft");
                assert_eq!(app.input_cursor, 4);
                let rendered = composed_text(&mut live, &app);
                assert_eq!(
                    rendered.matches("correction delivered").count(),
                    1,
                    "{rendered}"
                );
                assert!(!rendered.contains("correction delivered:"), "{rendered}");
                assert!(!rendered.contains("[execution"), "{rendered}");
                if !bus_first {
                    assert!(!rendered.contains("unique operator message"), "{rendered}");
                    receipt_bus_output(&mut live, &target);
                }
                let rendered = composed_text(&mut live, &app);
                for text in [
                    "correction delivered",
                    "unique operator message",
                    "unique model response",
                ] {
                    assert_eq!(rendered.matches(text).count(), 1, "{rendered}");
                }
                let target = app.session_chat_target();
                select_conversation(&mut live, &mut app, target);
                compose(&mut live, &app, None).unwrap();
                assert!(!dump_buffer(live.backend().buffer()).contains("correction delivered"));
            }
        }
    }

    #[test]
    fn background_receipt_confirms_only_origin_without_repeating_bus_or_model_text() {
        use crate::tui::app::Target;

        for bus_first in [true, false] {
            let mut live = new_live(100, 24);
            let mut app = App::new("test-project".to_owned());
            let origin = Target::invocation("run", "review", "original");
            let successor = Target::invocation("run", "review", "successor");
            select_conversation(&mut live, &mut app, origin.clone());
            app.replace_input("new originating draft");
            app.reset_cursor_to_end();
            select_conversation(&mut live, &mut app, successor.clone());
            app.replace_input("successor draft");
            app.reset_cursor_to_end();
            if bus_first {
                receipt_bus_output(&mut live, &origin);
            }
            show_operator_receipt(&mut live, &app, &origin);
            if !bus_first {
                receipt_bus_output(&mut live, &origin);
            }
            let visible = composed_text(&mut live, &app);
            assert!(!visible.contains("correction delivered"));
            assert!(!visible.contains("unique operator message"));
            assert_eq!(app.input.text(), "successor draft");

            let target = app.session_chat_target();
            select_conversation(&mut live, &mut app, target);
            compose(&mut live, &app, None).unwrap();
            assert!(!dump_buffer(live.backend().buffer()).contains("correction delivered"));
            select_conversation(&mut live, &mut app, origin);
            assert_eq!(app.input.text(), "new originating draft");
            let rendered = composed_text(&mut live, &app);
            for text in [
                "correction delivered",
                "unique operator message",
                "unique model response",
            ] {
                assert_eq!(rendered.matches(text).count(), 1, "{rendered}");
            }
            assert!(!rendered.contains("[execution"));
            select_conversation(&mut live, &mut app, successor);
            assert_eq!(app.input.text(), "successor draft");
        }
    }

    #[test]
    fn whole_run_history_follows_arrival_with_only_live_content_below() {
        use crate::tui::widgets::TurnEnding;
        use gremlins::events::{DisplayEnd, ToolDisplay, ToolStatus};

        let (mut live, mut app) = chat_test_area(100, 36);
        let selector = Target::from_run("run");
        app.selected_target = selector.clone();
        live.bind_target(&selector);
        let now = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        let invocation = |stage: &str| Target::invocation("run", stage, stage);
        let settle = |transcript: &mut TranscriptWidget, id: &str, body: &str| {
            transcript.settle_tool_result(
                id,
                id,
                &ToolDisplay::new(body, DisplayEnd::Start, None),
                ToolStatus::Succeeded,
                1.0,
            );
        };
        live.with_invocation_transcript(&selector, &invocation("p"), |transcript, _| {
            transcript.push_transcript_line("stage p: started".into());
        });
        live.with_invocation_transcript(&selector, &invocation("p.a"), |transcript, _| {
            transcript.push_transcript_line("stage p.a: started".into());
        });
        live.with_invocation_transcript(&selector, &invocation("p.a"), |transcript, _| {
            transcript.push_exec_output_record("exec one", false);
            transcript.push_exec_output_record("exec two", false);
        });
        live.with_invocation_transcript(&selector, &invocation("p.a"), |transcript, _| {
            transcript.finish_turn(TurnEnding::Completed);
            transcript.push_transcript_line("stage p.a: ended".into());
        });
        live.with_invocation_transcript(&selector, &invocation("p.b"), |transcript, _| {
            transcript.push_transcript_line("stage p.b: started".into());
        });
        live.with_invocation_transcript(&selector, &invocation("p.b"), |transcript, _| {
            transcript.push_response("sealed response");
            settle(transcript, "b first", "");
        });
        live.with_invocation_transcript(&selector, &invocation("p.b"), |transcript, _| {
            settle(transcript, "b second", "");
        });
        live.with_target_transcript(&selector, |transcript, _| {
            transcript.push_transcript_line("operator notice".into());
        });
        live.with_invocation_transcript(&selector, &invocation("p.b"), |transcript, _| {
            settle(transcript, "b after notice", "");
        });
        live.with_invocation_transcript(&selector, &invocation("p.c"), |transcript, _| {
            settle(transcript, "c call", "c body");
        });
        live.with_invocation_transcript(&selector, &invocation("p.b"), |transcript, _| {
            settle(transcript, "b third", "");
        });
        live.push_transcript_line("blocked submission".into());
        live.with_invocation_transcript(&selector, &invocation("p.b"), |transcript, _| {
            settle(transcript, "b after blocked submission", "");
        });
        live.with_invocation_transcript(&selector, &invocation("p.b"), |transcript, _| {
            transcript.push_tool_output_chunk("live", "b live", "live output\n", now);
            transcript.push_response("streaming response");
        });
        live.with_invocation_transcript(&selector, &invocation("p"), |transcript, _| {
            transcript.finish_turn(TurnEnding::Completed);
            transcript.push_transcript_line("stage p: ended".into());
        });

        let mut ctx = render_context(&app, "0", None, |_| false);
        ctx.now = now;
        live.compose_context(&ctx).unwrap();
        assert!(backend_scrollback(live.backend()).is_empty());
        let rendered = dump_buffer(live.backend().buffer());
        let lines: Vec<_> = rendered.lines().collect();
        let end = lines
            .iter()
            .position(|line| line.contains("live output"))
            .unwrap();
        assert_eq!(
            &lines[..=end],
            &[
                " stage p: started",
                "",
                " stage p.a: started",
                " exec one",
                " exec two",
                "",
                " stage p.a: ended",
                "",
                " stage p.b: started",
                "",
                " sealed response",
                "",
                " ◇ b first  1s",
                " ◇ b second  1s",
                "",
                " operator notice",
                "",
                " ◇ b after notice  1s",
                "",
                " ◇ c call  1s",
                "     c body",
                "",
                " ◇ b third  1s",
                "",
                " blocked submission",
                "",
                " ◇ b after blocked submission  1s",
                "",
                " stage p: ended",
                "",
                " streaming response",
                "",
                &format!(" {} b live  <1s", crate::tui::motif::spinner_frame(now)),
                "     live output",
            ]
        );
    }

    #[test]
    fn whole_run_live_call_keeps_its_gap_above_after_history_moves() {
        use gremlins::events::{DisplayEnd, ToolDisplay, ToolStatus};

        let (mut live, mut app) = chat_test_area(100, 8);
        let selector = Target::from_run("run");
        let invocation = Target::invocation("run", "implement", "implement");
        app.selected_target = selector.clone();
        live.bind_target(&selector);
        let now = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        live.with_invocation_transcript(&selector, &invocation, |transcript, _| {
            transcript.settle_tool_result(
                "finished",
                "finished call",
                &ToolDisplay::new("finished output", DisplayEnd::Start, None),
                ToolStatus::Succeeded,
                1.0,
            );
        });
        live.with_invocation_transcript(&selector, &invocation, |transcript, _| {
            transcript.push_tool_output_chunk("live", "live call", "live output\n", now);
        });

        let mut ctx = render_context(&app, "0", None, |_| false);
        ctx.now = now;
        ctx.queued_texts = vec!["next correction"];
        live.compose_context(&ctx).unwrap();
        let rendered = dump_buffer(live.backend().buffer());
        let lines: Vec<_> = rendered.lines().collect();
        let title = format!("{} live call  <1s", crate::tui::motif::spinner_frame(now));
        let title_row = lines.iter().position(|line| line.trim() == title).unwrap();
        let body_row = lines
            .iter()
            .position(|line| line.trim() == "live output")
            .unwrap();
        assert_eq!(lines[title_row - 1], "", "{rendered}");
        assert_eq!(lines[title_row - 2].trim(), "finished output", "{rendered}");
        assert_eq!(body_row, title_row + 1, "{rendered}");
        assert_eq!(lines[body_row + 1], "queued: next correction", "{rendered}");
    }

    #[test]
    fn aggregate_idle_transcripts_drain_fully_into_scrollback() {
        let (mut live, mut app) = chat_test_area(90, 12);
        let selector = Target::from_run("run");
        app.selected_target = selector.clone();
        live.bind_target(&selector);
        let stages = ["plan", "implement", "review", "address"];
        let ended: Vec<_> = stages
            .iter()
            .map(|stage| format!("stage {stage}: ended"))
            .collect();
        for (stage, ending) in stages.iter().zip(&ended) {
            let invocation = Target::invocation("run", *stage, *stage);
            live.with_invocation_transcript(&selector, &invocation, |transcript, _| {
                transcript.push_transcript_block(vec![
                    format!("stage {stage}: started"),
                    format!("stage {stage}: working"),
                    ending.clone(),
                ]);
            });
        }
        let active = Target::invocation("run", "publish", "active");
        live.with_invocation_transcript(&selector, &active, |transcript, _| {
            transcript.push_tool_output_chunk(
                "tool",
                "Bash(command=\"publish\")",
                "publishing\n",
                chrono::Utc::now(),
            );
            transcript.push_response(&"active response\n\n".repeat(20));
        });

        compose(&mut live, &app, None).unwrap();
        let scrollback = backend_scrollback(live.backend());
        let committed_ended: Vec<_> = scrollback
            .iter()
            .filter(|line| line.starts_with("stage ") && line.ends_with(": ended"))
            .cloned()
            .collect();
        assert_eq!(committed_ended, ended);
        let visible = dump_buffer(live.backend().buffer());
        for ending in &ended {
            assert!(!visible.contains(ending), "{visible}");
        }
        assert!(visible.contains("Bash(command=\"publish\")"), "{visible}");
        assert!(!scrollback.iter().any(|line| line.contains("publishing")));

        compose(&mut live, &app, None).unwrap();
        assert_eq!(backend_scrollback(live.backend()), scrollback);

        let invocation = Target::invocation("run", "plan", "plan");
        live.with_invocation_transcript(&selector, &invocation, |transcript, _| {
            transcript.push_transcript_line("late plan event".into());
        });
        compose(&mut live, &app, None).unwrap();
        let mut expected = scrollback;
        expected.push(String::new());
        expected.push("late plan event".into());
        assert_eq!(backend_scrollback(live.backend()), expected);
        assert!(!dump_buffer(live.backend().buffer()).contains("late plan event"));
        compose(&mut live, &app, None).unwrap();
        assert_eq!(backend_scrollback(live.backend()), expected);

        let invocation = Target::invocation("run", "notify", "unseen");
        live.with_invocation_transcript(&selector, &invocation, |transcript, _| {
            transcript.push_transcript_line("first unseen notice".into());
        });
        compose(&mut live, &app, None).unwrap();
        expected.push(String::new());
        expected.push("first unseen notice".into());
        assert_eq!(backend_scrollback(live.backend()), expected);

        live.push_transcript_line("direct notice after drain".into());
        compose(&mut live, &app, None).unwrap();
        expected.push(String::new());
        expected.push("direct notice after drain".into());
        assert_eq!(backend_scrollback(live.backend()), expected);
    }

    #[test]
    fn aggregate_retention_keeps_live_turns_and_exact_target_history() {
        use crate::tui::app::Target;
        use crate::tui::render_context::LiveExecution;

        let mut live = new_live(90, 20);
        let mut app = App::new("test-project".to_owned());
        let selector = Target::from_run("run");
        let invocation = |index: usize| Target::invocation("run", "review", index.to_string());
        let execution = LiveExecution {
            run_id: "run".into(),
            stage: "review".into(),
            stage_type: "exec".into(),
            stage_run_id: "0".into(),
        };
        app.live_executions.insert(execution.key(), execution);
        live.bind_target(&app.selected_target);
        live.with_target_transcript(&invocation(2), |transcript, _| {
            transcript.submit_prompt("exact draft".into());
            transcript.push_response("exact transcript");
        });
        for index in 0..ENDED_INVOCATIONS_PER_SELECTOR + 5 {
            live.with_invocation_transcript(&selector, &invocation(index), |transcript, _| {
                if index == 1 {
                    transcript.submit_prompt("in progress".into());
                } else {
                    transcript.push_transcript_line(format!("ended {index}"));
                }
            });
        }
        // Prune background aggregates even while the watch screen is visible.
        app.show_runs();
        live.show_runs();
        compose(&mut live, &app, None).unwrap();
        let states = &live.invocation_states[&selector];
        assert_eq!(states.len(), ENDED_INVOCATIONS_PER_SELECTOR + 2);
        assert!(states.iter().any(|(target, _)| *target == invocation(0)));
        assert!(states.iter().any(|(target, _)| *target == invocation(1)));
        assert!(!states.iter().any(|(target, _)| *target == invocation(2)));
        assert_eq!(states[2].0, invocation(5));
        assert!(live.target_has_current_turn(&invocation(2)));
        live.with_target_transcript(&invocation(2), |transcript, _| {
            assert_eq!(transcript.response_accumulator(), "exact transcript");
        });

        app.live_executions.clear();
        live.with_invocation_transcript(&selector, &invocation(1), |transcript, _| {
            transcript.finish_turn(crate::tui::widgets::TurnEnding::Completed);
        });
        compose(&mut live, &app, None).unwrap();
        let states = &live.invocation_states[&selector];
        assert_eq!(states.len(), ENDED_INVOCATIONS_PER_SELECTOR);
        assert_eq!(states[0].0, invocation(5));

        // An early invocation may finish last; retain its displayed completion
        // within the same ended-history budget.
        for index in ENDED_INVOCATIONS_PER_SELECTOR + 5..ENDED_INVOCATIONS_PER_SELECTOR + 10 {
            live.with_invocation_transcript(&selector, &invocation(index), |transcript, _| {
                transcript.push_transcript_line(format!("ended {index}"));
            });
        }
        live.with_invocation_transcript(&selector, &invocation(5), |_, reasoning| {
            reasoning.turn_complete(
                &[],
                Some(gremlins::events::UsageStats {
                    prompt_tokens: Some(80),
                    cached_input_tokens: Some(0),
                    completion_tokens: Some(21),
                    ..Default::default()
                }),
                chrono::Utc::now(),
            );
            reasoning.complete(chrono::Utc::now());
        });
        compose(&mut live, &app, None).unwrap();
        let states = &live.invocation_states[&selector];
        assert_eq!(states.len(), ENDED_INVOCATIONS_PER_SELECTOR);
        assert_eq!(states[0].0, invocation(5));
        assert_eq!(states[1].0, invocation(11));
        assert!(states[0].1.reasoning.completed());
    }

    #[test]
    fn receipt_preserves_history_search_and_composer() {
        use crate::daemon_client::Execution;
        use crate::tui::app::ComposerAction;

        for success in [true, false] {
            let mut live = new_live(90, 20);
            let mut app = App::new("test-project".to_owned());
            let session_chat = app.session_chat_target();
            app.conversations.set_execution(
                session_chat.clone(),
                Some(Execution {
                    run_id: "session_chat".into(),
                    stage_run_id: "session_chat-turn".into(),
                    nonce: 1,
                }),
            );
            app.input.replace_all("session_chat correction");
            app.input_cursor = 4;
            let ComposerAction::Correction { id, .. } =
                app.conversations.submit(&session_chat, &app.input)
            else {
                panic!("expected correction")
            };
            let queued = composed_text(&mut live, &app);
            assert_eq!(queued.matches("queued: session_chat correction").count(), 1);
            let rows: Vec<_> = queued.lines().collect();
            let queued_row = rows
                .iter()
                .position(|row| row.contains("queued: session_chat correction"))
                .unwrap();
            let composer_row = rows
                .iter()
                .position(|row| row.contains(motif::glyph::CHEVRON))
                .unwrap();
            assert_eq!(queued_row + 1, composer_row);
            assert!(!live.scrollback().iter().any(|row| row.contains("queued:")));
            app.enter_search();
            app.search_push_char('é');
            let result = if success {
                Ok(())
            } else {
                Err("failed".into())
            };
            let receipt = app.finish_delivery(id, result).unwrap();
            show_receipt(&mut live, &app, receipt);

            assert!(app.history_search.is_some());
            assert_eq!(app.input.text(), "é");
            assert_eq!(app.input_cursor, "é".len());
            app.cancel_search();
            assert_eq!(app.input.text(), "session_chat correction");
            assert_eq!(app.input_cursor, 4);
            let visible = composed_text(&mut live, &app);
            let confirmation = if success {
                "correction delivered: session_chat correction"
            } else {
                "correction: session_chat correction"
            };
            assert!(!visible.contains("queued:"));
            assert_eq!(visible.matches(confirmation).count(), 1, "{visible}");
            assert_eq!(visible.contains("failed"), !success);
        }
    }

    #[test]
    fn background_receipt_preserves_composers_and_updates_only_its_transcript() {
        use crate::daemon_client::Execution;
        use crate::tui::app::{ComposerAction, Target};
        for success in [true, false] {
            let mut live = new_live(90, 20);
            let mut app = App::new("test-project".to_owned());
            live.set_target_active_request(&app.selected_target, true);
            let session_chat = app.session_chat_target();
            app.conversations.set_execution(
                session_chat.clone(),
                Some(Execution {
                    run_id: "session_chat".into(),
                    stage_run_id: "session_chat-turn".into(),
                    nonce: 1,
                }),
            );
            app.replace_input("session_chat correction");
            let ComposerAction::Correction { id, .. } =
                app.conversations.submit(&session_chat, &app.input)
            else {
                panic!("expected correction")
            };
            let stage = Target::invocation("pipeline", "review", "original");
            select_conversation(&mut live, &mut app, stage.clone());
            app.replace_input("stage draft");
            assert!(!composed_text(&mut live, &app).contains("queued:"));
            select_conversation(&mut live, &mut app, session_chat);
            assert_eq!(
                composed_text(&mut live, &app)
                    .matches("queued: session_chat correction")
                    .count(),
                1
            );
            select_conversation(&mut live, &mut app, stage);
            let receipt = app.finish_delivery(
                id,
                if success {
                    Ok(())
                } else {
                    Err("delivery uncertain".into())
                },
            );
            show_receipt(&mut live, &app, receipt.unwrap());
            assert_eq!(app.input.text(), "stage draft");
            assert!(!live.target_active_request(&app.selected_target));
            compose(&mut live, &app, None).unwrap();
            assert!(!dump_buffer(live.backend().buffer()).contains("session_chat correction"));
            let target = app.session_chat_target();
            select_conversation(&mut live, &mut app, target);
            assert!(live.target_active_request(&app.selected_target));
            assert_eq!(app.input.text(), "session_chat correction");
            assert!(app.finish_delivery(id, Ok(())).is_none()); // duplicate receipt is inert
            let visible = composed_text(&mut live, &app);
            if success {
                assert_eq!(
                    visible
                        .matches("correction delivered: session_chat correction")
                        .count(),
                    1,
                    "{visible}"
                );
            } else {
                assert_eq!(
                    visible
                        .matches("correction: session_chat correction")
                        .count(),
                    1,
                    "{visible}"
                );
            }
            assert_eq!(visible.contains("delivery uncertain"), !success);
        }
    }

    include!("screen_tests.rs");

    #[test]
    fn target_transcripts_isolate_background_updates_across_switches() {
        use crate::tui::app::Target;

        let mut live = new_live(90, 24);
        let mut app = App::new("test-project".to_owned());
        let stage = Target::invocation("pipeline", "review", "original");
        live.submit_prompt("session_chat prompt".into());
        live.with_target_transcript(&app.selected_target, |transcript, _| {
            transcript.push_response("session_chat response");
        });
        select_conversation(&mut live, &mut app, stage.clone());
        live.submit_prompt("stage prompt".into());
        live.with_target_transcript(&app.selected_target, |transcript, _| {
            transcript.push_response("stage response");
        });

        live.with_target_transcript(&app.session_chat_target(), |transcript, _| {
            transcript.push_transcript_block(vec!["session_chat background update".into()]);
        });
        let visible = composed_text(&mut live, &app);
        assert!(visible.contains("stage response"));
        assert!(!visible.contains("session_chat response"));
        assert!(!visible.contains("session_chat background update"));

        let target = app.session_chat_target();
        select_conversation(&mut live, &mut app, target);
        let visible = composed_text(&mut live, &app);
        assert!(visible.contains("session_chat response"));
        assert!(visible.contains("session_chat background update"));
        assert!(!visible.contains("stage response"));

        select_conversation(&mut live, &mut app, stage);
        let visible = composed_text(&mut live, &app);
        assert!(visible.contains("stage response"));
        assert!(!visible.contains("session_chat background update"));
    }

    #[test]
    fn narrow_prompt_keeps_live_and_scrollback_cells_identical() {
        use ratatui::buffer::CellWidth;
        for (width, prompt, expected) in
            [(2, "abc", "»abc"), (3, "abc", "»abc"), (4, "界a", "»界a")]
        {
            let app = App::new("test-project".to_owned());
            let ctx = render_context(&app, "0", None, |_| false);
            let mut transcript = TranscriptWidget::new();
            transcript.submit_prompt(prompt.into());
            LiveAreaWidget::finalize(&mut transcript, width);
            let area = Rect::new(0, 0, width, 12);
            let mut painted = Buffer::empty(area);
            LiveAreaWidget::render(&mut transcript, area, &mut painted, &ctx);
            let prompt_rows: Vec<_> = (0..area.height)
                .filter(|&y| painted[(1, y)].bg == DEFAULT_THEME.prompt_bg)
                .collect();
            transcript.push_response("response");
            transcript.finish_turn(crate::tui::widgets::TurnEnding::Completed);
            LiveAreaWidget::finalize(&mut transcript, width);
            let overflow = LiveAreaWidget::take_overflow(&mut transcript, 1, width, &ctx);
            let mut live = new_live(width, 12);
            live.commit_scrollback(&overflow, width).unwrap();
            let history = live.backend().scrollback();
            let history_rows: Vec<_> = (0..history.area.height)
                .filter(|&y| history[(1, y)].bg == DEFAULT_THEME.prompt_bg)
                .collect();
            assert_eq!(prompt_rows.len(), history_rows.len(), "width={width}");
            let mut text = String::new();
            for (&live_y, &history_y) in prompt_rows.iter().zip(&history_rows) {
                for (buffer, y) in [(&painted, live_y), (history, history_y)] {
                    assert_eq!(buffer[(0, y)].symbol(), " ");
                    assert_eq!(buffer[(0, y)].bg, ratatui::style::Color::Reset);
                    for x in 1..width {
                        assert_eq!(buffer[(x, y)].bg, DEFAULT_THEME.prompt_bg);
                    }
                }
                let mut x = 1;
                while x < width {
                    let cell = &painted[(x, live_y)];
                    assert_eq!(cell, &history[(x, history_y)], "width={width}, x={x}");
                    if cell.symbol() == "»" {
                        assert_eq!(cell.fg, DEFAULT_THEME.prompt_glyph);
                    }
                    text.push_str(cell.symbol());
                    x += cell.symbol().cell_width().max(1);
                }
            }
            assert_eq!(text.replace(' ', ""), expected, "width={width}");
        }
    }

    #[test]
    fn commit_scrollback_pushes_to_backend_scrollback() {
        let mut live = new_live(40, 5); // 3 scrollable rows

        let lines: Vec<TuiLine> = vec![plain("alpha"), plain("beta")];
        let committed = live.commit_scrollback(&lines, 40).unwrap();
        assert_eq!(committed, 2);

        let la_sb = live.scrollback();
        let be_sb = backend_scrollback(live.backend());
        assert_eq!(la_sb.len(), 2);
        assert_eq!(la_sb, be_sb);
        assert!(la_sb[0].contains("alpha"));
        assert!(la_sb[1].contains("beta"));

        let mut live = new_live(5, 5); // 3 scrollable rows
        let lines = vec![plain("aa b界 11111 aa b界 22222 aa b界 33333")];
        let committed = live.commit_scrollback(&lines, 5).unwrap();
        // Each over-width wrapped row needs an extra physical row for 界.
        let expected = [
            "aa b", "界", "11111", "aa b", "界", "22222", "aa b", "界", "33333",
        ];
        let be_sb = backend_scrollback(live.backend());
        assert_eq!(be_sb, expected);
        assert_eq!(live.scrollback(), be_sb);
        assert_eq!(committed, expected.len());
    }

    #[test]
    fn commit_scrollback_then_draw_does_not_duplicate() {
        let mut live = new_live(40, 6); // 4 scrollable rows

        // Frame 1: paint initial content.
        live.draw(|buf| {
            put_line(buf, 0, "line 0");
            put_line(buf, 1, "line 1");
            put_line(buf, 2, "line 2");
            put_line(buf, 3, "line 3");
        })
        .unwrap();

        // Commit "line 0" to scrollback.
        let lines: Vec<TuiLine> = vec![plain("line 0")];
        live.commit_scrollback(&lines, 40).unwrap();

        // Frame 2: paint tail (line 1-3 + new).
        live.draw(|buf| {
            put_line(buf, 0, "line 1");
            put_line(buf, 1, "line 2");
            put_line(buf, 2, "line 3");
            put_line(buf, 3, "line 4");
        })
        .unwrap();

        let la_sb = live.scrollback();
        let be_sb = backend_scrollback(live.backend());

        // Scrollback should contain "line 0" exactly once.
        let count = la_sb.iter().filter(|r| r.contains("line 0")).count();
        assert_eq!(
            count, 1,
            "line 0 should appear once in scrollback: {la_sb:?}"
        );

        // Visible frame should show lines 1-4.
        let buf = live.backend().buffer();
        let visible: Vec<String> = (0..buf.area.height)
            .map(|y| {
                (0..buf.area.width)
                    .map(|x| buf[(x, y)].symbol())
                    .collect::<String>()
                    .trim_end()
                    .to_string()
            })
            .collect();
        assert!(visible.iter().any(|r| r.contains("line 4")));
        assert!(
            !visible.iter().any(|r| r.contains("line 0")),
            "line 0 should not be visible"
        );
        assert_eq!(la_sb, be_sb, "scrollback must agree");
    }

    #[test]
    fn live_tool_output_never_reaches_scrollback() {
        let mut live = new_live(40, 8);
        let mut app = App::new("test-project".to_owned());
        app.project_name = "gremlins".to_string();

        for i in 0..10 {
            live.push_transcript_line(format!("transcript line {i}"));
        }
        for i in 0..20 {
            live.with_target_transcript(&app.selected_target, |transcript, _| {
                transcript.push_tool_output_chunk(
                    "t1",
                    "Bash(command=\"live\")",
                    &format!("tool live {i}\n"),
                    chrono::Utc::now(),
                );
            });
        }

        compose(&mut live, &app, None).unwrap();

        let scrollback = live.scrollback().join("\n");
        assert!(
            !scrollback.contains("tool live"),
            "live tool output must never enter terminal scrollback.\nScrollback:\n{scrollback}"
        );

        let visible = dump_buffer(live.backend().buffer());
        assert!(
            visible.contains("tool live"),
            "live tool tail should remain visible.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn shift_buffer_up_clears_whole_region_when_amount_exceeds_it() {
        let area = Rect::new(0, 0, 2, 3);
        let mut buf = Buffer::empty(area);
        buf.set_string(0, 0, "ab", Style::default());
        buf.set_string(0, 1, "cd", Style::default());
        buf.set_string(0, 2, "ef", Style::default());

        shift_buffer_up(&mut buf, 2, 5);

        let mut expected = Buffer::empty(area);
        expected.set_string(0, 2, "ef", Style::default());
        assert_eq!(buf, expected);
    }

    // ── compose() frame tests ────────────────────────────────────

    #[test]
    fn compose_in_progress_tall_response_overflows_and_tail_visible() {
        let (mut live_area, mut app) = chat_test_area(40, 8);
        live_area.submit_prompt("question alpha beta gamma delta epsilon zeta".to_string());

        let assert_words = |live: &LiveArea<TestBackend>, expected: &[String], stage: &str| {
            let history = backend_scrollback(live.backend()).join("\n");
            let visible = dump_buffer(live.backend().buffer());
            let combined = format!("{history}\n{visible}");
            let actual: Vec<_> = combined
                .split_whitespace()
                .map(|token| token.strip_prefix("**").unwrap_or(token))
                .filter(|token| token.starts_with("word"))
                .collect();
            assert_eq!(actual, expected, "{stage}:\n{combined}");
        };
        let mut words = Vec::new();
        let mut answer = String::from("**");
        live_area.with_target_transcript(&app.session_chat_target(), |transcript, _| {
            transcript.push_response("**");
        });
        for i in 0..100 {
            let word = format!("word{i:03}");
            let chunk = format!("{word} ");
            words.push(word);
            answer.push_str(&chunk);
            live_area.with_target_transcript(&app.session_chat_target(), |transcript, _| {
                transcript.push_response(&chunk);
            });
            compose(&mut live_area, &app, None).unwrap();
        }
        assert_words(&live_area, &words, "streamed response before completion");
        let scrollback = live_area.backend().scrollback();
        let prompt_row = (0..scrollback.area.height)
            .find(|&y| {
                let text: String = (0..scrollback.area.width)
                    .map(|x| scrollback[(x, y)].symbol())
                    .collect();
                text.contains("» question")
            })
            .expect("prompt must reach terminal history");
        assert_eq!(scrollback[(0, prompt_row)].symbol(), " ");
        assert_ne!(scrollback[(0, prompt_row)].bg, DEFAULT_THEME.prompt_bg);
        assert_eq!(scrollback[(1, prompt_row)].symbol(), "»");
        assert_eq!(scrollback[(1, prompt_row)].fg, DEFAULT_THEME.prompt_glyph);
        let continuation_row = prompt_row + 1;
        assert_eq!(scrollback[(0, continuation_row)].symbol(), " ");
        assert_ne!(
            scrollback[(0, continuation_row)].bg,
            DEFAULT_THEME.prompt_bg
        );
        for x in 1..3 {
            assert_eq!(scrollback[(x, continuation_row)].symbol(), " ");
        }
        let continuation: String = (3..scrollback.area.width)
            .map(|x| scrollback[(x, continuation_row)].symbol())
            .collect();
        assert_eq!(continuation.trim_end(), "epsilon zeta");
        for y in [prompt_row, continuation_row] {
            for x in 1..scrollback.area.width {
                assert_eq!(
                    scrollback[(x, y)].bg,
                    DEFAULT_THEME.prompt_bg,
                    "prompt background must fill scrollback cell ({x}, {y})"
                );
            }
        }
        let history = backend_scrollback(live_area.backend()).join("\n");
        let visible = dump_buffer(live_area.backend().buffer());
        assert!(
            history.contains("word000"),
            "response head must reach terminal history: {history}"
        );
        assert!(
            visible.contains("word099"),
            "response tail must remain visible: {visible}"
        );
        assert!(
            !visible.contains("word000"),
            "response head must leave the frame: {visible}"
        );

        compose(&mut live_area, &app, None).unwrap();
        assert_words(&live_area, &words, "unchanged compose");

        for i in 100..110 {
            let word = format!("word{i:03}");
            let chunk = if i == 100 {
                format!("{word}** ")
            } else {
                format!("{word} ")
            };
            answer.push_str(&chunk);
            live_area.with_target_transcript(&app.session_chat_target(), |transcript, _| {
                transcript.push_response(&chunk);
            });
            words.push(word);
            compose(&mut live_area, &app, None).unwrap();
            assert_words(&live_area, &words, "continued streaming");
        }

        words.push("word110".to_string());
        answer.push_str("word110");
        live_area.with_target_transcript(&app.session_chat_target(), |transcript, _| {
            transcript.reconcile_response(&answer);
        });
        compose(&mut live_area, &app, None).unwrap();
        assert_words(&live_area, &words, "authoritative full-text reconciliation");

        live_area.with_target_transcript(&app.session_chat_target(), |_, reasoning| {
            reasoning.start(chrono::Utc::now());
            reasoning.reasoning("thinking\n", chrono::Utc::now());
            reasoning.flush();
            reasoning.turn_complete(
                &[],
                Some(gremlins::events::UsageStats {
                    prompt_tokens: Some(100),
                    cached_input_tokens: Some(0),
                    completion_tokens: Some(111),
                    ..Default::default()
                }),
                chrono::Utc::now(),
            );
        });
        let target = app.session_chat_target();
        let value = serde_json::json!({
            "ts": 1,
            "seq": 1,
            "corr_id": target.to_string(),
            "event": {"type": "done", "text": answer, "summary": ""},
        });
        super::super::apply_attachment_frame(
            &mut app,
            &mut live_area,
            &mut super::super::Attachment::default(),
            super::super::AttachmentFrame { target, value },
        );
        compose(&mut live_area, &app, None).unwrap();
        assert_words(&live_area, &words, "finished with reasoning stats");

        live_area.submit_prompt("next?".to_string());
        compose(&mut live_area, &app, None).unwrap();
        assert_words(&live_area, &words, "next prompt");
        live_area.with_target_transcript(&app.session_chat_target(), |transcript, _| {
            transcript.push_response("word111");
        });
        words.push("word111".to_string());
        compose(&mut live_area, &app, None).unwrap();
        assert_words(&live_area, &words, "first word of next response");
        assert!(dump_buffer(live_area.backend().buffer()).contains("word111"));
    }

    #[test]
    fn compose_short_viewport_shows_fresh_prompt_not_oldest_line() {
        let cols: u16 = 40;
        let rows: u16 = 6;
        let (mut live_area, app) = chat_test_area(cols, rows);

        // A completed turn that pushes content beyond the viewport.
        for i in 0..12 {
            live_area.push_transcript_line(format!("completed line {i}"));
        }
        // Fresh prompt: the tail the user just submitted.
        live_area.submit_prompt("brand new prompt".to_string());

        compose(&mut live_area, &app, None).unwrap();

        let visible = dump_buffer(live_area.backend().buffer());
        let combined = format!("{}\n\n{}", live_area.scrollback().join("\n"), visible);
        assert!(
            visible.contains("brand new prompt"),
            "the freshly submitted prompt (tail) must be visible: {visible}"
        );
        assert!(
            !visible.contains("completed line 0"),
            "the oldest completed line (head) must not be visible: {visible}"
        );
        assert!(
            combined.contains("completed line 0"),
            "the oldest completed line belongs in scrollback, not dropped: {combined}"
        );
    }

    #[test]
    fn compose_tail_anchor_is_wrapping_aware() {
        let cols: u16 = 10;
        let rows: u16 = 6;
        let (mut live_area, mut app) = chat_test_area(cols, rows);
        app.set_chat_run_id("other-chat".into());
        // A non-empty input keeps the empty-state hint out of the input bar
        // so this test exercises transcript tail anchoring in isolation.
        app.input.replace_all("x");
        app.input_cursor = 1;

        // Two long raw lines, each longer than the 10-col width so each wraps
        // to multiple rows. The transcript gets fewer rows than the combined
        // wrapped height, so tail anchoring must show the wrapped tail of the
        // newest line rather than clipping at a raw line index.
        live_area.push_transcript_line("abcdefghijklmnopqrstuvwxyz".to_string());
        live_area.push_transcript_line("ABCDEFGHIJKLMNOPQRSTUVWXYZ".to_string());

        compose(&mut live_area, &app, None).unwrap();

        let visible = dump_buffer(live_area.backend().buffer());
        // The wrapped tail of the newest line must be visible.
        assert!(
            visible.contains("WXYZ") || visible.contains("UVWXYZ"),
            "the wrapped tail of the newest line must be visible: {visible}"
        );
        // The full oldest line must not be visible: its head overflowed.
        assert!(
            !visible.contains("abcdefghijklmnopqrstuvwxyz"),
            "the oldest line's full text must not be visible: {visible}"
        );
    }

    #[test]
    fn compose_multi_frame_streaming_response_visible_after_done() {
        let cols: u16 = 80;
        let rows: u16 = 24;
        let (mut live_area, app) = chat_test_area(cols, rows);

        live_area.push_transcript_line(
            "gremlins tui — type /help for commands — Ctrl+C clears/cancels (repeat within 1s to exit)"
                .to_string(),
        );

        live_area.submit_prompt("hi".to_string());
        live_area.with_target_transcript(&app.session_chat_target(), |_, reasoning| {
            reasoning.start(chrono::Utc::now());
            reasoning.reasoning("thinking...", chrono::Utc::now());
            reasoning.flush();
        });
        compose(&mut live_area, &app, None).unwrap();

        live_area.with_target_transcript(&app.session_chat_target(), |_, reasoning| {
            reasoning.reasoning("The user just said hi.", chrono::Utc::now());
            reasoning.flush();
        });
        compose(&mut live_area, &app, None).unwrap();

        live_area.with_target_transcript(&app.session_chat_target(), |_, reasoning| {
            reasoning.reasoning("I should respond briefly.", chrono::Utc::now());
            reasoning.flush();
        });
        live_area.push_tool("Done");
        compose(&mut live_area, &app, None).unwrap();

        live_area.with_target_transcript(&app.session_chat_target(), |transcript, _| {
            transcript.push_response("Greeted the user; no task was requested yet.");
        });
        compose(&mut live_area, &app, None).unwrap();

        let visible = dump_buffer(live_area.backend().buffer());
        assert!(
            visible.contains("Greeted the user"),
            "Response should be visible after Done.\nBuffer:\n{visible}"
        );
        assert!(
            visible.contains("» hi"),
            "Prompt should be visible.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn compose_renders_prompt_reasoning_tool_response_in_order() {
        let (mut live_area, app) = prompted_chat_test_area();
        live_area.with_target_transcript(&app.session_chat_target(), |transcript, reasoning| {
            reasoning.start(chrono::Utc::now());
            reasoning.reasoning("thinking\n", chrono::Utc::now());
            reasoning.flush();
            transcript.push_tool_output_chunk(
                "t1",
                "Bash(command=\"run\")",
                "running a tool\n",
                chrono::Utc::now(),
            );
            transcript.push_response("answer");
        });

        compose(&mut live_area, &app, None).unwrap();

        let visible = dump_buffer(live_area.backend().buffer());
        let lines: Vec<&str> = visible.lines().collect();
        let prompt = lines.iter().position(|l| l.contains("» hi"));
        let reasoning_header = lines.iter().position(|l| l.contains("◈")).unwrap();
        let reasoning = lines.iter().position(|l| l.trim() == "thinking");
        let tool = lines.iter().position(|l| l.contains("    running a tool"));
        let response = lines.iter().position(|l| l.contains("answer"));
        assert!(
            prompt.is_some() && reasoning.is_some() && tool.is_some() && response.is_some(),
            "prompt, reasoning, tool, and response should all be visible.\nBuffer:\n{visible}"
        );
        let (Some(prompt), Some(reasoning), Some(tool), Some(response)) =
            (prompt, reasoning, tool, response)
        else {
            unreachable!("checked above");
        };
        let info = lines.iter().position(|l| l.contains("Gremlin:")).unwrap();
        let input = lines.iter().rposition(|l| l.contains("»")).unwrap();
        assert!(
            prompt < response
                && response < tool
                && tool < reasoning_header
                && reasoning_header + 1 == reasoning
                && reasoning + 1 == input
                && input + 1 == info,
            "a turn must render transcript (prompt → response → tool), then the bottom reasoning band directly above the input bar, then the info bar.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn fresh_reasoning_after_stats_keeps_stats_title() {
        let (mut live_area, mut app) = prompted_chat_test_area();
        app.conversations.begin_session_chat_turn("turn".into());
        super::super::session_chat_events::apply_session_chat_event(
            &mut app,
            &mut live_area,
            &mut Default::default(),
            serde_json::from_value(
                serde_json::json!({"type":"reasoning_chunk","text":"first turn thinking\n"}),
            )
            .unwrap(),
            Some("turn".into()),
            None,
            None,
        )
        .unwrap();
        super::super::session_chat_events::apply_session_chat_event(
            &mut app,
            &mut live_area,
            &mut Default::default(),
            serde_json::from_value(serde_json::json!(
                {
                    "type": "turn_complete",
                    "turn": 1,
                    "text": "",
                    "tool_calls": [],
                    "stats": {
                        "turn": 1,
                        "prompt_tokens": 100,
                        "completion_tokens": 50,
                        "reasoning_tokens": 30,
                        "cached_input_tokens": 40
                    },
                    "totals": {"turns":99, "prompt_tokens":9999},
                    "invocation_totals": {
                        "turns": 1,
                        "prompt_tokens": 100,
                        "cached_input_tokens": 0
                    }
                }
            ))
            .unwrap(),
            Some("turn".into()),
            None,
            None,
        )
        .unwrap();
        compose(&mut live_area, &app, None).unwrap();
        let visible = dump_buffer(live_area.backend().buffer());
        assert!(
            visible.contains("↑100"),
            "TurnComplete invocation totals should carry the stats header.\nBuffer:\n{visible}"
        );

        // A new agent-loop iteration streams reasoning under the previous
        // turn's stats header. The header stays sticky: the latest completed
        // agent-loop turn's numbers remain visible until the next
        // `TurnComplete` overwrites them.
        super::super::session_chat_events::apply_session_chat_event(
            &mut app,
            &mut live_area,
            &mut Default::default(),
            serde_json::from_value(
                serde_json::json!({"type":"reasoning_chunk","text":"second turn thinking\n"}),
            )
            .unwrap(),
            Some("turn".into()),
            None,
            None,
        )
        .unwrap();
        compose(&mut live_area, &app, None).unwrap();
        let visible = dump_buffer(live_area.backend().buffer());
        assert!(
            visible.contains("↑100"),
            "the latest completed turn's stats title must persist over the next turn's reasoning.\nBuffer:\n{visible}"
        );
        assert!(
            visible.contains("second turn thinking"),
            "the next turn's reasoning body should be visible.\nBuffer:\n{visible}"
        );
        assert_eq!(
            visible.matches('◈').count(),
            1,
            "the stats header should render the reasoning glyph exactly once.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn clear_transcript_clears_embedded_reasoning() {
        let (mut live_area, app) = prompted_chat_test_area();
        live_area.with_target_transcript(&app.session_chat_target(), |_, reasoning| {
            reasoning.start(chrono::Utc::now());
            reasoning.reasoning("thinking\n", chrono::Utc::now());
            reasoning.flush();
        });
        live_area.clear_transcript();

        compose(&mut live_area, &app, None).unwrap();

        let visible = dump_buffer(live_area.backend().buffer());
        assert!(
            !visible.contains("thinking"),
            "reasoning must vanish when the transcript is cleared.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn clear_current_turn_clears_embedded_reasoning_and_truncates_fifo() {
        let (mut live_area, app) = prompted_chat_test_area();
        live_area.with_target_transcript(&app.session_chat_target(), |transcript, reasoning| {
            reasoning.start(chrono::Utc::now());
            reasoning.reasoning("thinking\n", chrono::Utc::now());
            reasoning.flush();
            transcript.push_response("partial answer");
        });
        live_area.clear_current_turn();

        compose(&mut live_area, &app, None).unwrap();

        let visible = dump_buffer(live_area.backend().buffer());
        assert!(
            !visible.contains("thinking"),
            "reasoning must vanish when the current turn is cancelled.\nBuffer:\n{visible}"
        );
        assert!(
            !visible.contains("» hi") && !visible.contains("partial answer"),
            "clearing the current turn must truncate the prompt and draft response.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn overflow_commits_fifo_lines_only_never_reasoning() {
        let cols: u16 = 80;
        let rows: u16 = 8;
        let (mut live_area, app) = chat_test_area(cols, rows);

        // Enough FIFO content to force overflow while reasoning streams.
        for i in 0..6 {
            live_area.push_transcript_line(format!("completed line {i}"));
        }
        live_area.submit_prompt("hi".to_string());
        live_area.with_target_transcript(&app.session_chat_target(), |_, reasoning| {
            reasoning.start(chrono::Utc::now());
            for i in 0..6 {
                reasoning.reasoning(&format!("reasoning line {i}\n"), chrono::Utc::now());
            }
        });
        live_area.with_target_transcript(&app.session_chat_target(), |transcript, _| {
            transcript.push_response("answer");
        });

        compose(&mut live_area, &app, None).unwrap();

        let scrollback = live_area.scrollback().join("\n");
        assert!(
            scrollback.contains("completed line") || scrollback.contains("» hi"),
            "transcript FIFO head lines should be committed to scrollback.\nScrollback:\n{scrollback}"
        );
        assert!(
            !scrollback.contains("reasoning"),
            "reasoning is display-only and must never enter scrollback.\nScrollback:\n{scrollback}"
        );

        let visible = dump_buffer(live_area.backend().buffer());
        assert!(
            visible.contains("reasoning line 5"),
            "the reasoning tail should remain visible.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn compose_short_viewport_reserves_bars_and_defers_overflow() {
        let cols: u16 = 80;
        let rows: u16 = 2;
        let (mut live_area, app) = chat_test_area(cols, rows);
        live_area.push_transcript_line("some transcript line".to_string());
        live_area.submit_prompt("hi".to_string());
        live_area.with_target_transcript(&app.session_chat_target(), |transcript, _| {
            transcript.push_response("a response");
        });

        compose(&mut live_area, &app, None).unwrap();
        compose(&mut live_area, &app, None).unwrap();

        // With zero content rows, history waits while the bars remain visible.
        assert!(live_area.scrollback().is_empty());

        let visible = dump_buffer(live_area.backend().buffer());
        // The two fixed bars must still be rendered even when the content
        // area has zero height.
        assert!(
            visible.contains("Gremlin:"),
            "Info bar should be visible.\nBuffer:\n{visible}"
        );
        assert!(
            visible.contains("»"),
            "Input bar prompt should be visible.\nBuffer:\n{visible}"
        );

        let rows = 12;
        live_area.rows = rows;
        live_area.backend.resize(cols, rows);
        let area = Rect::new(0, 0, cols, rows);
        live_area.curr = Buffer::empty(area);
        live_area.prev = Buffer::empty(area);
        compose(&mut live_area, &app, None).unwrap();

        let history = live_area.scrollback().to_vec();
        let combined = format!(
            "{}\n{}",
            live_area.scrollback().join("\n"),
            dump_buffer(live_area.backend().buffer())
        );
        let expected = ["some transcript line", "» hi", "a response"];
        let mut previous = 0;
        for text in expected {
            assert_eq!(combined.matches(text).count(), 1, "{combined}");
            let position = combined.find(text).unwrap();
            assert!(position >= previous, "{combined}");
            previous = position + text.len();
        }
        compose(&mut live_area, &app, None).unwrap();
        assert_eq!(live_area.scrollback(), history);

        live_area.with_target_transcript(&app.session_chat_target(), |transcript, _| {
            transcript.push_response(" continued");
        });
        compose(&mut live_area, &app, None).unwrap();
        assert_eq!(live_area.scrollback(), history);
        let visible = dump_buffer(live_area.backend().buffer());
        assert!(visible.contains("continued"), "{visible}");
        let combined = format!("{}\n{visible}", live_area.scrollback().join("\n"));
        for text in expected {
            assert_eq!(combined.matches(text).count(), 1, "{combined}");
        }
    }

    #[test]
    fn submit_prompt_clears_live_reasoning_widget() {
        let cols: u16 = 80;
        let rows: u16 = 24;
        let (mut live_area, app) = chat_test_area(cols, rows);

        // First turn: reasoning ends WITHOUT a trailing newline, so the
        // final fragment sits in the reasoning widget as a live partial.
        live_area.submit_prompt("first".to_string());
        live_area.with_target_transcript(&app.session_chat_target(), |_, reasoning| {
            reasoning.reasoning("thinking without a newline", chrono::Utc::now());
        });

        // Submitting the next prompt resets the live region so the prior
        // turn's reasoning never becomes part of the next turn's transcript.
        live_area.submit_prompt("second".to_string());

        let mut app = App::new("test-project".to_owned());
        app.project_name = "gremlins".to_string();
        compose(&mut live_area, &app, None).unwrap();

        let visible = dump_buffer(live_area.backend().buffer());
        assert!(
            !visible.contains("thinking without a newline"),
            "Previous turn reasoning should be cleared on the next prompt.\nBuffer:\n{visible}"
        );
    }

    // ── Full-screen view switch tests ────────────────────────────

    #[test]
    fn runs_screen_occludes_chat_and_switches_back() {
        let mut live = new_live(80, 24);
        let mut app = App::new("test-project".to_owned());
        app.project_name = "gremlins".to_string();

        app.active_runs.insert(
            "g1".to_string(),
            ActiveRun {
                status: "running".to_string(),
                stage: "build".to_string(),
                sub_stage: String::new(),
                definition: "def".to_string(),
                project_root: Some("gremlins".into()),
                usage_revision: None,
                prompt_tokens: None,
                completion_tokens: None,
                reasoning_tokens: None,
                cached_input_tokens: None,
                cache_creation_input_tokens: None,
                turns: None,
                last_prompt_tokens: None,
                last_cached_input_tokens: None,
                ..Default::default()
            },
        );

        live.push_transcript_line("some transcript line".to_string());
        live.submit_prompt("hi".to_string());
        live.with_target_transcript(&app.selected_target, |transcript, _| {
            transcript.push_response("a response");
        });

        app.screen = Screen::Runs;
        live.show_runs();
        compose(&mut live, &app, None).unwrap();

        let visible = dump_buffer(live.backend().buffer());
        assert!(
            visible.contains("g1") && visible.contains("running"),
            "Runs view should show the run table.\nBuffer:\n{visible}"
        );
        assert!(
            !visible.contains("a response"),
            "Chat transcript must be occluded by the runs screen.\nBuffer:\n{visible}"
        );

        // Esc returns to chat.
        assert!(app.exit_screen());
        live.exit_screen_view();
        compose(&mut live, &app, None).unwrap();
        let visible = dump_buffer(live.backend().buffer());
        assert!(
            visible.contains("a response"),
            "Transcript should be restored after switching back to chat.\nBuffer:\n{visible}"
        );
        assert!(
            !visible.contains("g r e m l i n s") && !visible.contains("g1"),
            "Runs view text must not survive the switch back to chat.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn watch_pane_shows_followed_stream_and_restores_chat() {
        let (mut live, mut app) = setup_watch_test(80, 20, "running");

        live.push_transcript_line("chat seed line".to_string());
        activate_watch_test(&mut live, &mut app);

        live.push_watch_line("log one".to_string());
        live.push_watch_line("log two".to_string());
        live.push_watch_line("log three".to_string());

        compose(&mut live, &app, None).unwrap();

        let buffer = live.backend().buffer();
        for (y, expected) in ["log one", "log two", "log three"].into_iter().enumerate() {
            let row: String = (41..80).map(|x| buffer[(x, y as u16)].symbol()).collect();
            assert_eq!(row.trim_end(), expected);
        }
        let visible = dump_buffer(buffer);
        assert!(
            !visible.contains("chat seed line"),
            "Chat transcript must be occluded by the watch screen.\nBuffer:\n{visible}"
        );

        // Esc returns to chat.
        assert!(app.exit_screen());
        live.exit_screen_view();
        compose(&mut live, &app, None).unwrap();
        let visible = dump_buffer(live.backend().buffer());
        assert!(
            visible.contains("chat seed line"),
            "Transcript should be restored after switching back to chat.\nBuffer:\n{visible}"
        );
        for text in ["log one", "log two", "log three"] {
            assert!(
                !visible.contains(text),
                "Watch pane text must not survive the switch back to chat.\nBuffer:\n{visible}"
            );
        }
    }

    #[test]
    fn watch_stream_pins_disconnect_footer_below_log_tail() {
        for (error, legend_open, expected) in [
            (
                "connection lost",
                false,
                vec![
                    "log 1",
                    "log 2",
                    "log 3",
                    "log 4",
                    "  ◆ disconnected: connection lost",
                ],
            ),
            (
                "a long disconnected message that wraps",
                true,
                vec![
                    "log 2",
                    "log 3",
                    "log 4",
                    "  ◆ disconnected: a long disconnected",
                    "message that wraps",
                ],
            ),
        ] {
            let (mut live, mut app) = setup_watch_test(80, 6, "running");
            activate_watch_test(&mut live, &mut app);
            app.watch_follow_error = Some(error.into());
            live.runs_view_mut().unwrap().legend_open = legend_open;
            for index in 0..5 {
                live.push_watch_line(format!("log {index}"));
            }
            compose(&mut live, &app, None).unwrap();
            let buffer = live.backend().buffer();
            let rows: Vec<String> = (0..live.scrollable_rows())
                .map(|y| {
                    let row: String = (41..80).map(|x| buffer[(x, y)].symbol()).collect();
                    row.trim_end().to_string()
                })
                .collect();
            assert_eq!(rows, expected, "error={error:?}");
        }
    }

    #[test]
    fn watch_pane_rendered_stream_cases() {
        use gremlins::events::EventKind;

        let cases = [
            (
                "tail_accounts_for_wrapped_lines",
                40,
                10,
                (0..4)
                    .map(|i| format!("prior {i} long line wraps!"))
                    .chain(["NEWEST_TAIL_END".to_string()])
                    .collect(),
                vec!["NEWEST"],
                vec![],
                None,
            ),
            (
                "replays_native_tool_events",
                90,
                16,
                [
                    EventKind::ToolOutputChunk {
                        id: "t1".into(),
                        name: "Bash".into(),
                        call: "Bash(command=ls)".into(),
                        text: "partial output\nsecond line".into(),
                    },
                    EventKind::ToolResult {
                        id: "t1".into(),
                        name: "Bash".into(),
                        call: "Bash(command=ls)".into(),
                        display: gremlins::events::ToolDisplay::new(
                            "final output\nsecond line",
                            gremlins::events::DisplayEnd::Start,
                            None,
                        ),
                        status: gremlins::events::ToolStatus::Succeeded,
                        duration_secs: 0.0,
                    },
                ]
                .iter()
                .map(|event| test_stream_record(serde_json::to_value(event).unwrap()).to_string())
                .collect(),
                vec!["◇ Bash partial output", "◇ Bash final output"],
                vec!["second line", "tool_output_chunk"],
                None,
            ),
            (
                "suppresses_whitespace_only_entries",
                50,
                12,
                vec![
                    test_stream_record(
                        serde_json::json!({"type":"stream_chunk","text":"first visible\n"}),
                    )
                    .to_string(),
                    test_stream_record(serde_json::json!({"type":"stream_chunk","text":"   \n"}))
                        .to_string(),
                    test_stream_record(serde_json::json!({"type":"stream_chunk","text":"\t\t\n"}))
                        .to_string(),
                    "  ".to_string(),
                    test_stream_record(serde_json::json!({"type":"done","text":"","summary":""}))
                        .to_string(),
                    test_stream_record(
                        serde_json::json!({"type":"stream_chunk","text":"last visible"}),
                    )
                    .to_string(),
                ],
                vec!["first visible", "last visible", "── done"],
                vec![],
                Some(("first visible", "last visible", 2)),
            ),
            (
                "coalesces_space_fragment_with_adjacent_text",
                50,
                12,
                ["hello", " ", "world"]
                    .iter()
                    .map(|text| {
                        test_stream_record(serde_json::json!({"type":"stream_chunk","text":text}))
                            .to_string()
                    })
                    .collect(),
                vec!["hello world"],
                vec![],
                None,
            ),
            (
                "trailing_whitespace_only_does_not_scroll_visible_out",
                40,
                10,
                (0..8)
                    .map(|i| {
                        test_stream_record(
                            serde_json::json!({"type":"stream_chunk","text":format!("line {i}\n")}),
                        )
                        .to_string()
                    })
                    .chain([test_stream_record(
                        serde_json::json!({"type":"stream_chunk","text":"ANCHOR_TAIL_LINE"}),
                    )
                    .to_string()])
                    .chain((0..12).map(|_| "   ".to_string()))
                    .collect(),
                vec!["ANCHOR_TAIL_LINE"],
                vec![],
                None,
            ),
        ];

        for (name, cols, rows, input, present, absent, max_gap) in cases {
            let (mut live, mut app) = setup_watch_test(cols, rows, "running");
            activate_watch_test(&mut live, &mut app);
            for line in input {
                live.push_watch_line(line);
            }
            compose(&mut live, &app, None).unwrap();
            let visible = dump_buffer(live.backend().buffer());
            for text in present {
                assert!(
                    visible.contains(text),
                    "{name}: missing {text:?}\n{visible}"
                );
            }
            for text in absent {
                assert!(
                    !visible.contains(text),
                    "{name}: unexpected {text:?}\n{visible}"
                );
            }
            if let Some((first, last, max)) = max_gap {
                let lines: Vec<&str> = visible.lines().collect();
                let first_idx = lines.iter().position(|line| line.contains(first)).unwrap();
                let last_idx = lines.iter().position(|line| line.contains(last)).unwrap();
                let gap = last_idx.saturating_sub(first_idx);
                assert!(gap <= max, "{name}: row gap {gap} exceeds {max}\n{visible}");
            }
        }
    }

    // ── Blank-entry suppression ────────────────────────────────────

    /// Creates a chat live area and an app with one gremlin with the given status.
    fn setup_watch_test(cols: u16, rows: u16, status: &str) -> (LiveArea<TestBackend>, App) {
        let live = new_live(cols, rows);
        let mut app = App::new("test-project".to_owned());
        app.project_name = "gremlins".to_string();
        app.active_runs.insert(
            "g1".to_string(),
            ActiveRun {
                status: status.to_string(),
                stage: "build".to_string(),
                sub_stage: String::new(),
                definition: "def".to_string(),
                project_root: Some("gremlins".into()),
                usage_revision: None,
                prompt_tokens: None,
                completion_tokens: None,
                reasoning_tokens: None,
                cached_input_tokens: None,
                cache_creation_input_tokens: None,
                turns: None,
                last_prompt_tokens: None,
                last_cached_input_tokens: None,
                ..Default::default()
            },
        );
        (live, app)
    }

    fn activate_watch_test(live: &mut LiveArea<TestBackend>, app: &mut App) {
        app.screen = Screen::Runs;
        app.watch_selection = Some("g1".to_string());
        app.watch_following = Some("g1".to_string());
        live.show_runs();
    }

    #[test]
    fn watch_pane_notices_are_visible_and_break_text_coalescing() {
        for (kind, message, label) in [
            (
                "reconnecting",
                "retrying attachment",
                "reconnecting: retrying attachment",
            ),
            (
                "reconnected",
                "attachment restored",
                "reconnected: attachment restored",
            ),
            (
                "watch_ended",
                "attachment ended",
                "watch_ended: attachment ended",
            ),
        ] {
            let notice = serde_json::json!({"type": kind, "skipped": 7, "message": message});
            assert!(
                matches!(StreamFrame::classify(&notice), StreamFrame::Notice(actual) if actual == kind)
            );
            for text_kind in ["stream_chunk", "reasoning_chunk"] {
                let (mut live, mut app) = setup_watch_test(90, 16, "running");
                activate_watch_test(&mut live, &mut app);
                live.push_watch_line(
                    test_stream_record(serde_json::json!({"type": text_kind, "text": "before"}))
                        .to_string(),
                );
                live.push_watch_line(notice.to_string());
                live.push_watch_line(
                    test_stream_record(serde_json::json!({"type": text_kind, "text": "after"}))
                        .to_string(),
                );
                let view = live.runs_view_mut().unwrap();
                assert_eq!(
                    view.stream_pane.stream_lines.len(),
                    3,
                    "{kind}: {text_kind}"
                );
                compose(&mut live, &app, None).unwrap();
                let rendered = dump_buffer(live.backend().buffer());
                assert!(rendered.contains(label), "{kind}: {rendered}");
                assert!(!rendered.contains("\"type\""), "{kind}: {rendered}");
                let before = rendered.find("before").unwrap();
                let notice = rendered.find(label).unwrap();
                let after = rendered.find("after").unwrap();
                assert!(before < notice && notice < after, "{kind}: {rendered}");
            }
        }
    }

    #[test]
    fn error_notices_keep_invocation_state_and_readable_rendering() {
        for kind in ["error", "transport_error"] {
            for text in [None, Some("diagnostic text")] {
                let (mut live, mut app) = setup_watch_test(120, 20, "running");
                activate_watch_test(&mut live, &mut app);
                let view = live.runs_view_mut().unwrap();
                push_invocation_stream(view, "b", "stream_chunk", "sibling");
                push_invocation_stream(view, "a", "stream_chunk", "before");
                let invocation = view.stream_pane.stream_invocation.clone();
                let siblings = view.stream_pane.invocation_agent_text.clone();
                let mut notice = serde_json::json!({"type": kind, "message": "connection changed"});
                if let Some(text) = text {
                    notice["text"] = text.into();
                }
                assert!(
                    matches!(StreamFrame::classify(&notice), StreamFrame::Notice(actual) if actual == kind)
                );
                let line = notice.to_string();
                view.push_stream_line(line.clone());
                assert_eq!(view.stream_pane.stream_invocation, invocation);
                assert_eq!(view.stream_pane.invocation_agent_text, siblings);
                assert_eq!(view.stream_pane.streamed_agent_text, "before");
                assert!(!view.stream_pane.stream_tail_open);
                assert_eq!(view.stream_pane.stream_tail_kind, None);
                assert_eq!(
                    view.stream_pane.stream_lines.back(),
                    Some(&StreamEntry::new(StreamKind::Notice, "connection changed"))
                );
                push_invocation_stream(view, "a", "stream_chunk", "after");
                push_invocation_stream(view, "a", "done", "beforeafter");
                assert_eq!(stream_texts(view), vec!["sibling", "before", "after"]);
            }
        }
    }

    #[test]
    fn watch_pane_lagged_frame_marks_discontinuity_and_breaks_coalescing() {
        let (mut live, mut app) = setup_watch_test(90, 16, "running");
        activate_watch_test(&mut live, &mut app);
        live.push_watch_line(
            test_stream_record(serde_json::json!({"type":"stream_chunk","text":"before"}))
                .to_string(),
        );
        live.push_watch_line(
            serde_json::json!({"type":"lagged","message":"display fell behind"}).to_string(),
        );
        live.push_watch_line(
            test_stream_record(serde_json::json!({"type":"stream_chunk","text":"after"}))
                .to_string(),
        );
        assert_eq!(
            stream_texts(live.runs_view_mut().unwrap()),
            vec!["before", "after"]
        );
        compose(&mut live, &app, None).unwrap();
        let rendered = dump_buffer(live.backend().buffer());
        assert!(
            rendered.contains("[lagged: display fell behind]"),
            "{rendered}"
        );
    }

    #[test]
    fn reserved_session_chat_renders_before_registration_without_duplicate_rows() {
        let mut live = new_live(160, 20);
        let mut app = App::new("test-project".to_owned());
        let id = "reserved-session-chat";
        app.set_chat_run_id(id.into());
        app.show_runs();
        live.show_runs();
        app.watch_selection = Some(id.into());
        compose(&mut live, &app, None).unwrap();
        let visible = dump_buffer(live.backend().buffer());
        assert!(visible.contains(id), "{visible}");
        assert!(visible.contains("session chat"), "{visible}");
        assert!(visible.contains("0 running · 1 total"), "{visible}");
        assert!(!visible.contains("no gremlins"), "{visible}");

        app.active_runs.insert(id.into(), ActiveRun::new("running"));
        compose(&mut live, &app, None).unwrap();
        let visible = dump_buffer(live.backend().buffer());
        assert_eq!(visible.matches(id).count(), 1, "{visible}");
        assert!(visible.contains("1 running · 1 total"), "{visible}");
    }

    #[test]
    fn watch_table_cumulative_metrics_align_wide_narrow_and_restored() {
        use unicode_width::UnicodeWidthStr;

        let mut app = App::new("test-project".to_owned());
        let stage = "構築🦀e\u{301}長いステージ".repeat(3);
        for (id, started_at, prompt, cached, output, reasoning, turns) in [
            ("g1", "2025-01-01T12:13:26Z", 1_000, 260, 36, 5, 4),
            ("g2", "2025-01-01T12:02:55Z", 90_000, 90_000, 7, 123, 12),
        ] {
            let mut run = ActiveRun::new("running");
            run.started_at = started_at.into();
            run.stage = stage.clone();
            run.definition = "definition".into();
            run.prompt_tokens = Some(prompt);
            run.cached_input_tokens = Some(cached);
            run.completion_tokens = Some(output);
            run.reasoning_tokens = Some(reasoning);
            run.turns = Some(turns);
            // Neither cache creation nor last-turn usage belongs in listing cells.
            run.cache_creation_input_tokens = Some(987_654);
            run.last_prompt_tokens = Some(100);
            run.last_cached_input_tokens = Some(75);
            app.active_runs.insert(id.into(), run);
        }
        app.watch_selection = Some("g1".into());
        let mut ctx = render_context(&app, "0", None, |_| false);
        ctx.now = "2025-01-01T12:15:00Z".parse().unwrap();
        ctx.watch_ids = ["g1", "g2"].map(String::from).to_vec();
        ctx.watch_selection = Some("g1");
        let view = RunsView::new();
        let expected = [
            ["740", "36", "5", "26%", "1k", "4"],
            ["0", "7", "123", "100%", "90k", "12"],
        ];
        let mut wide = None;
        // Duration survives after usage is dropped, but yields to identity minima.
        for (width, metric_count, show_duration) in [
            (240, 6, true),
            (42, 3, true),
            (28, 0, true),
            (27, 0, false),
            (240, 6, true),
            (4, 0, false),
        ] {
            let area = Rect::new(0, 0, width, 20);
            let mut buf = Buffer::empty(area);
            view.render_table(area, &mut buf, &ctx);
            // Skip continuation cells of wide glyphs when reconstructing text.
            let row = |y| {
                let mut text = String::new();
                let mut x = 0;
                while x < width {
                    let symbol = buf[(x, y)].symbol();
                    if symbol == "│" {
                        break;
                    }
                    text.push_str(symbol);
                    x += UnicodeWidthStr::width(symbol).max(1) as u16;
                }
                text.trim_end().to_owned()
            };
            let header = if width == 4 { String::new() } else { row(1) };
            let first = (0..area.height)
                .find(|&y| row(y).starts_with("▶ "))
                .expect("first run remains visible");
            for y in [first, first + 1] {
                assert_eq!(buf[(2, y)].symbol(), motif::glyph::RUNNING);
                assert_eq!(buf[(1, y)].symbol(), " ");
                assert_eq!(buf[(3, y)].symbol(), " ");
            }
            assert_eq!(buf[(2, first + 1)].fg, DEFAULT_THEME.sunburst);
            if width > 4 {
                assert_eq!(first, 3);
                assert_eq!(buf[(5, first + 1)].fg, DEFAULT_THEME.text);
                assert_eq!(buf[(9, first + 1)].fg, DEFAULT_THEME.text);
                assert!(header.starts_with("     ID"), "{header}");
                for x in [0, 2, 5, 9] {
                    assert_eq!(buf[(x, first)].fg, DEFAULT_THEME.midnight);
                    assert_eq!(buf[(x, first)].bg, DEFAULT_THEME.cursor);
                    assert!(buf[(x, first)].modifier.contains(Modifier::BOLD));
                }
            }
            let rows = [row(first), row(first + 1)];
            if width > 4 {
                assert!(rows[0].starts_with("▶ ▲  g1"), "{rows:?}");
                assert!(rows[1].starts_with("  ▲  g2"), "{rows:?}");
            }
            assert_eq!(row(first + 2), "");
            for text in [&header, &rows[0], &rows[1]] {
                assert!(UnicodeWidthStr::width(text.as_str()) <= width as usize);
            }
            assert_eq!(
                header.split_whitespace().skip(3).collect::<Vec<_>>(),
                std::iter::once("◷")
                    .take(usize::from(show_duration))
                    .chain(USAGE_HEADERS[..metric_count].iter().copied())
                    .collect::<Vec<_>>(),
                "{header}"
            );
            for ((text, values), duration) in rows.iter().zip(expected).zip(["1m34s", "12m05s"]) {
                if width == 4 {
                    assert_eq!(text, if text == &rows[0] { "▶ ▲" } else { "  ▲" });
                    continue;
                }
                if show_duration {
                    let duration_value = text.split_whitespace().rev().nth(metric_count).unwrap();
                    assert_eq!(duration_value, duration, "{text}");
                    let header_end = header.find('◷').unwrap() + '◷'.len_utf8();
                    let duration_end = text.rfind(duration).unwrap() + duration.len();
                    assert_eq!(
                        UnicodeWidthStr::width(&header[..header_end]),
                        UnicodeWidthStr::width(&text[..duration_end]),
                        "width={width}, duration: {text}"
                    );
                }
                assert_eq!(
                    text.split_whitespace()
                        .rev()
                        .take(metric_count)
                        .collect::<Vec<_>>(),
                    values[..metric_count]
                        .iter()
                        .rev()
                        .copied()
                        .collect::<Vec<_>>(),
                    "{text}"
                );
                let mut before = text.len();
                let mut header_before = header.len();
                for index in (0..metric_count).rev() {
                    let label = USAGE_HEADERS[index];
                    let value = values[index];
                    let header_start = header[..header_before].rfind(label).unwrap();
                    let header_end = header_start + label.len();
                    header_before = header_start;
                    let value_start = text[..before].rfind(value).unwrap();
                    let value_end = value_start + value.len();
                    before = value_start;
                    assert_eq!(
                        UnicodeWidthStr::width(&header[..header_end]),
                        UnicodeWidthStr::width(&text[..value_end]),
                        "width={width}, label={label}: {text}"
                    );
                }
                assert!(!text.contains("75%"), "{text}");
                assert!(!text.contains("987"), "{text}");
            }
            if width == 240 {
                assert!(rows[0].contains(&stage), "{}", rows[0]);
                if let Some(previous) = &wide {
                    assert_eq!(previous, &buf);
                } else {
                    wide = Some(buf);
                }
            }
        }
    }

    #[test]
    fn reasoning_band_trims_to_five_rows() {
        let cols: u16 = 80;
        let rows: u16 = 24;
        let (mut live_area, app) = chat_test_area(cols, rows);

        live_area.submit_prompt("hi".to_string());
        // The bottom reasoning band caps at 5 rows; only the newest 5
        // lines stay visible even when no other widget contests the space.
        live_area.with_target_transcript(&app.session_chat_target(), |_, reasoning| {
            reasoning.start(chrono::Utc::now());
            for i in 0..8 {
                reasoning.reasoning(&format!("reasoning line {i}\n"), chrono::Utc::now());
            }
        });

        compose(&mut live_area, &app, None).unwrap();

        let visible = dump_buffer(live_area.backend().buffer());
        for i in 3..8 {
            assert!(
                visible.contains(&format!("reasoning line {i}")),
                "reasoning line {i} should be visible (tail of the 5-row band).\nBuffer:\n{visible}"
            );
        }
        for i in 0..3 {
            assert!(
                !visible.contains(&format!("reasoning line {i}")),
                "reasoning line {i} should be trimmed from the band head.\nBuffer:\n{visible}"
            );
        }
    }

    #[test]
    fn response_wins_and_shrinks_reasoning_while_tools_stay_in_transcript() {
        let (mut live_area, app) = prompted_chat_test_area();
        // Plenty of reasoning content and tool lines, then a tall response.
        live_area.with_target_transcript(&app.session_chat_target(), |_, reasoning| {
            reasoning.start(chrono::Utc::now());
            for i in 0..10 {
                reasoning.reasoning(&format!("reasoning line {i}\n"), chrono::Utc::now());
            }
        });
        for i in 0..10 {
            live_area.push_tool(&format!("tool-{i}"));
        }
        let body: String = (0..20)
            .map(|i| format!("response line {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        live_area.with_target_transcript(&app.session_chat_target(), |transcript, _| {
            transcript.push_response(&body);
        });

        compose(&mut live_area, &app, None).unwrap();

        let visible = dump_buffer(live_area.backend().buffer());
        // The response must be present (it wins the contested space). The
        // transcript is tail-anchored, so the newest response line is what
        // stays visible.
        assert!(
            visible.contains("response line 19"),
            "response should be visible.\nBuffer:\n{visible}"
        );
        // Reasoning (priority 5) shrinks before the response (priority 10),
        // keeping its tail and trimming its head.
        assert!(
            visible.contains("reasoning line 9"),
            "reasoning should keep its tail.\nBuffer:\n{visible}"
        );
        assert!(
            !visible.contains("reasoning line 0"),
            "reasoning head should be trimmed.\nBuffer:\n{visible}"
        );
        // Tool lines are now ordinary transcript content: they overflow into
        // scrollback ahead of the tall response rather than being trimmed.
        let scrollback = live_area.scrollback().join("\n");
        assert!(
            scrollback.contains("tool-0") && scrollback.contains("tool-9"),
            "tool lines should overflow into scrollback.\nScrollback:\n{scrollback}"
        );
        // Reasoning content is never committed to scrollback.
        assert!(
            !scrollback.contains("reasoning"),
            "reasoning content must not reach scrollback: {scrollback}"
        );
    }

    #[test]
    fn empty_reasoning_leaves_no_blank_gap() {
        let cols: u16 = 80;
        let rows: u16 = 6;
        let (mut live_area, app) = chat_test_area(cols, rows);

        live_area.submit_prompt("hi".to_string());
        live_area.with_target_transcript(&app.session_chat_target(), |transcript, _| {
            transcript.push_response("answer");
        });

        compose(&mut live_area, &app, None).unwrap();

        let visible = dump_buffer(live_area.backend().buffer());
        // The transcript content sits directly above the input/info bars with
        // no rows consumed by the empty reasoning widget.
        assert!(visible.contains("» hi"));
        assert!(visible.contains("answer"));
        let lines: Vec<&str> = visible.lines().collect();
        let prompt_idx = lines
            .iter()
            .position(|l| l.contains("» hi"))
            .expect("prompt row present");
        assert!(
            lines[prompt_idx + 1].trim().is_empty() && lines[prompt_idx + 2].contains("answer"),
            "only the prompt/prose boundary should separate them.\nBuffer:\n{visible}"
        );
        assert!(
            !visible.contains("reasoning"),
            "empty reasoning widget should render nothing.\nBuffer:\n{visible}"
        );
    }

    // ── push_stream_line tests ──────────────────────────────────

    /// Build a wire envelope and fail at the fixture if its payload is invalid.
    fn test_stream_record(event: serde_json::Value) -> serde_json::Value {
        let record = serde_json::json!({
            "ts": 1, "seq": 1,
            "corr_id": "r:run:s:agent:k:2.a3f1:x:b:y:agent",
            "event": event
        });
        assert!(gremlins::log_record::LogRecord::from_value(&record).is_ok());
        record
    }

    /// Extract text from retained text, reasoning, stdout, and stderr lines.
    fn stream_texts(view: &RunsView) -> Vec<String> {
        view.stream_pane
            .stream_lines
            .iter()
            .filter(|line| {
                matches!(
                    line.kind,
                    StreamKind::Text
                        | StreamKind::Reasoning
                        | StreamKind::Stdout
                        | StreamKind::Stderr
                )
            })
            .map(|line| line.text.clone())
            .collect()
    }

    #[test]
    fn push_stream_line_exec_cases() {
        for (case, is_stderr, text, expected, first_kind) in [
            (
                "exec_consecutive_newlines_drops_empty_parts",
                false,
                "a\n\nb",
                vec!["a", "b"],
                Some(StreamKind::Stdout),
            ),
            (
                "exec_trailing_newline_no_blank_extras",
                false,
                "a\n",
                vec!["a"],
                None,
            ),
            (
                "exec_newline_only_produces_nothing",
                false,
                "\n\n",
                vec![],
                None,
            ),
            (
                "stderr_filters_empty_like_stdout",
                true,
                "err\n\nout",
                vec!["err", "out"],
                None,
            ),
        ] {
            let mut v = RunsView::new();
            v.push_stream_line(
                test_stream_record(serde_json::json!({"type":"exec_output","is_stderr":is_stderr,"text":text,"ts":"now"}))
                    .to_string(),
            );
            assert_eq!(v.stream_pane.stream_lines.len(), expected.len(), "{case}");
            assert_eq!(stream_texts(&v), expected, "{case}");
            if let Some(kind) = first_kind {
                assert_eq!(v.stream_pane.stream_lines[0].kind, kind, "{case}");
            }
        }
    }

    #[test]
    fn push_stream_line_chunk_cases() {
        for (case, kind, chunks, expected, raw_text) in [
            (
                "agent_text_newline_only_accumulates_raw_text",
                "stream_chunk",
                vec!["\n\n"],
                vec![],
                Some("\n\n"),
            ),
            (
                "agent_chunks_coalesce_abc",
                "stream_chunk",
                vec!["a", "\n\n", "b", "c"],
                vec!["a", "bc"],
                Some("a\n\nbc"),
            ),
            (
                "reasoning_newline_closes_tail",
                "reasoning_chunk",
                vec!["think\n", "more"],
                vec!["think", "more"],
                None,
            ),
        ] {
            let mut v = RunsView::new();
            for text in chunks {
                v.push_stream_line(
                    test_stream_record(serde_json::json!({"type":kind,"text":text})).to_string(),
                );
            }
            assert_eq!(v.stream_pane.stream_lines.len(), expected.len(), "{case}");
            assert_eq!(stream_texts(&v), expected, "{case}");
            if let Some(raw_text) = raw_text {
                // Preserve raw newlines even when no visible line is emitted.
                assert_eq!(v.stream_pane.streamed_agent_text, raw_text, "{case}");
            }
        }
    }

    #[test]
    fn push_stream_line_done_cases() {
        for (case, streamed, text, summary) in [
            (
                "done_fallback_when_no_agent_text",
                false,
                "result without streaming",
                "finished",
            ),
            (
                "done_no_duplicate_when_already_streamed",
                true,
                "streamed result",
                "did it",
            ),
        ] {
            let mut v = RunsView::new();
            if streamed {
                v.push_stream_line(
                    test_stream_record(serde_json::json!({"type":"stream_chunk","text":text}))
                        .to_string(),
                );
            }
            v.push_stream_line(
                test_stream_record(
                    serde_json::json!({"type":"done","text":text,"summary":summary}),
                )
                .to_string(),
            );
            // One text line, the distinct summary, and the raw done line.
            assert_eq!(v.stream_pane.stream_lines.len(), 3, "{case}");
            assert_eq!(stream_texts(&v), vec![text], "{case}");
            if streamed {
                assert_eq!(
                    Some(v.stream_pane.stream_lines[0].text.as_str()),
                    Some(text),
                    "{case}"
                );
            }
            assert!(
                v.stream_pane.stream_lines[1].text.contains("── summary:"),
                "{case}: expected done_summary: {}",
                v.stream_pane.stream_lines[1].text
            );
        }
    }

    fn push_invocation_stream(view: &mut RunsView, invocation: &str, kind: &str, text: &str) {
        let mut record = test_stream_record(serde_json::json!({
            "type": kind, "text": text, "summary": ""
        }));
        record["corr_id"] =
            serde_json::json!(format!("r:run:s:agent:k:2.a3f1:x:{invocation}:y:agent"));
        assert!(gremlins::log_record::LogRecord::from_value(&record).is_ok());
        view.push_stream_line(record.to_string());
    }

    #[test]
    fn duplicate_record_identities_preserve_stream_state() {
        let mut view = RunsView::new();
        push_invocation_stream(&mut view, "a", "stream_chunk", "before");
        let lines = view.stream_pane.stream_lines.clone();
        let invocation = view.stream_pane.stream_invocation.clone();
        let siblings = view.stream_pane.invocation_agent_text.clone();
        let line = r#"{"ts":1,"seq":1,"corr_id":"r:run:s:agent:x:a:y:agent","corr_id":"r:run:s:agent:x:b:y:agent","event":{"type":"stream_chunk","text":"wrong identity"}}"#;
        assert!(gremlins::log_record::LogRecord::decode(line).is_err());
        view.push_stream_line(line.into());
        assert_eq!(view.stream_pane.stream_lines, lines);
        assert_eq!(view.stream_pane.stream_invocation, invocation);
        assert_eq!(view.stream_pane.invocation_agent_text, siblings);
        assert_eq!(view.stream_pane.streamed_agent_text, "before");
        assert!(view.stream_pane.stream_tail_open);
        push_invocation_stream(&mut view, "a", "stream_chunk", "after");
        assert_eq!(stream_texts(&view), vec!["beforeafter"]);
    }

    #[test]
    fn invalid_envelopes_preserve_every_stream_state_field() {
        let valid = test_stream_record(serde_json::json!({
            "type": "stream_chunk", "text": "must not appear"
        }));
        let mut cases = vec![serde_json::json!({"event": valid["event"]})];
        for field in ["ts", "seq", "corr_id"] {
            let mut record = valid.clone();
            record.as_object_mut().unwrap().remove(field);
            cases.push(record);
        }
        let mut malformed = valid.clone();
        malformed["corr_id"] = serde_json::json!("not-a-correlation-id");
        cases.push(malformed);
        for event in [
            serde_json::json!({"type": "stream_chunk"}),
            serde_json::json!({"type": "stream_chunk", "text": 7}),
            serde_json::json!({"type": "tool_result","duration_secs":0.0, "id": "t1", "name": "Bash", "display":{"text":"missing call","keep":"start","note":null}, "status": "succeeded"}),
            serde_json::json!({"type": "done", "text": "missing summary"}),
        ] {
            let mut record = valid.clone();
            record["event"] = event;
            cases.push(record);
        }
        for record in cases {
            let mut view = RunsView::new();
            push_invocation_stream(&mut view, "a", "stream_chunk", "A");
            push_invocation_stream(&mut view, "b", "stream_chunk", "B");
            push_invocation_stream(&mut view, "a", "stream_chunk", " continued");
            view.watch_pending = true;
            let lines = view.stream_pane.stream_lines.clone();
            let tail_kind = view.stream_pane.stream_tail_kind;
            let tail_open = view.stream_pane.stream_tail_open;
            let agent_text = view.stream_pane.streamed_agent_text.clone();
            let invocation = view.stream_pane.stream_invocation.clone();
            let siblings = view.stream_pane.invocation_agent_text.clone();
            let pending = view.watch_pending;
            assert!(!siblings.is_empty());
            assert!(gremlins::log_record::LogRecord::from_value(&record).is_err());
            assert!(matches!(StreamFrame::classify(&record), StreamFrame::Other));
            view.push_stream_line(record.to_string());
            assert_eq!(view.stream_pane.stream_lines, lines, "{record}: lines");
            assert_eq!(
                view.stream_pane.stream_tail_kind, tail_kind,
                "{record}: tail kind"
            );
            assert_eq!(
                view.stream_pane.stream_tail_open, tail_open,
                "{record}: tail open"
            );
            assert_eq!(
                view.stream_pane.streamed_agent_text, agent_text,
                "{record}: text"
            );
            assert_eq!(
                view.stream_pane.stream_invocation, invocation,
                "{record}: identity"
            );
            assert_eq!(
                view.stream_pane.invocation_agent_text, siblings,
                "{record}: siblings"
            );
            assert_eq!(view.watch_pending, pending, "{record}: pending");
        }
    }

    #[test]
    fn push_stream_line_sibling_cases() {
        for (case, frames, expected, reset) in [
            (
                "push_stream_line_sibling_done_only_keeps_its_answer",
                vec![
                    ("a", "stream_chunk", "A streamed"),
                    ("b", "done", "B final"),
                    ("a", "done", "A streamed"),
                ],
                vec!["A streamed", "B final"],
                false,
            ),
            (
                "push_stream_line_sibling_interleaving_never_joins_lines",
                ["stream_chunk", "reasoning_chunk"]
                    .into_iter()
                    .flat_map(|kind| {
                        [
                            ("a", kind, "A1"),
                            ("b", kind, "B1"),
                            ("a", kind, "A2"),
                            ("a", kind, "A3"),
                            ("b", kind, "B2"),
                        ]
                    })
                    .chain([("a", "done", "A1A2A3"), ("b", "done", "B1B2")])
                    .collect(),
                vec!["A1", "B1", "A2A3", "B2", "A1", "B1", "A2A3", "B2"],
                false,
            ),
            (
                "push_stream_line_sibling_reset_only_clears_its_own_reconciliation",
                vec![
                    ("a", "stream_chunk", "A"),
                    ("b", "stream_chunk", "B"),
                    ("a", "stream_reset", ""),
                    ("b", "done", "B"),
                    ("a", "done", "A final"),
                ],
                vec!["A", "B", "A final"],
                true,
            ),
        ] {
            let mut view = RunsView::new();
            for (invocation, kind, text) in frames {
                push_invocation_stream(&mut view, invocation, kind, text);
            }
            assert_eq!(stream_texts(&view), expected, "{case}");
            if reset {
                view.clear_stream();
                assert!(view.stream_pane.invocation_agent_text.is_empty(), "{case}");
                assert!(view.stream_pane.stream_invocation.is_none(), "{case}");
                push_invocation_stream(&mut view, "b", "done", "B fresh");
                assert_eq!(stream_texts(&view), vec!["B fresh"], "{case}");
            }
        }
    }

    #[test]
    fn plain_line_interrupts_streamed_text() {
        let mut view = RunsView::new();
        view.push_stream_line(
            test_stream_record(serde_json::json!({"type":"stream_chunk","text":"before"}))
                .to_string(),
        );
        view.push_stream_line("plain diagnostic".to_string());
        view.push_stream_line(
            test_stream_record(serde_json::json!({"type":"stream_chunk","text":"after\n"}))
                .to_string(),
        );
        assert_eq!(view.stream_pane.stream_lines.len(), 3);
        assert_eq!(view.stream_pane.stream_lines[1].text, "plain diagnostic");
        assert_eq!(stream_texts(&view), vec!["before", "after"]);
    }

    #[test]
    fn push_stream_line_clear_stream_resets_all_state() {
        let mut v = RunsView::new();
        v.push_stream_line(
            test_stream_record(serde_json::json!({"type":"stream_chunk","text":"hello"}))
                .to_string(),
        );
        v.push_stream_line("msg".to_string());
        assert!(!v.stream_pane.stream_lines.is_empty());
        assert!(!v.stream_pane.streamed_agent_text.is_empty());

        v.clear_stream();

        assert!(v.stream_pane.stream_lines.is_empty());
        assert!(v.stream_pane.streamed_agent_text.is_empty());
        assert!(v.stream_pane.stream_tail_kind.is_none());
        assert!(!v.stream_pane.stream_tail_open);
    }

    // ── typed stream classification tests ─────────────────────────────

    #[test]
    fn classify_event_kind_cases() {
        for (case, value, expected) in [
            (
                "stream_chunk",
                serde_json::json!({"type":"stream_chunk","text":"hello"}),
                "text",
            ),
            (
                "reasoning_chunk",
                serde_json::json!({"type":"reasoning_chunk","text":"thinking"}),
                "reasoning",
            ),
            (
                "exec_output_stdout",
                serde_json::json!({"type":"exec_output","is_stderr":false,"text":"out","ts":"now"}),
                "stdout",
            ),
            (
                "exec_output_stderr",
                serde_json::json!({"type":"exec_output","is_stderr":true,"text":"err","ts":"now"}),
                "stderr",
            ),
            (
                "tool_output_chunk",
                serde_json::json!({"type":"tool_output_chunk","id":"t1","name":"Bash","call":"Bash(echo)","text":"output"}),
                "tool_output",
            ),
            (
                "tool_result",
                serde_json::json!({"type":"tool_result","duration_secs":0.0,"id":"t1","name":"Bash","call":"Bash(echo)","display":{"text":"result","keep":"start","note":null},"status":"succeeded"}),
                "tool_result",
            ),
            (
                "turn_complete",
                serde_json::json!({"type":"turn_complete","turn":1,"text":"done","tool_calls":[]}),
                "turn_complete",
            ),
            (
                "done",
                serde_json::json!({"type":"done","text":"done","summary":""}),
                "done",
            ),
            (
                "stream_reset",
                serde_json::json!({"type":"stream_reset"}),
                "stream_reset",
            ),
            (
                "stage_boundary",
                serde_json::json!({"type":"stage_boundary","stage_run_id":"1","stage":"implement","stage_type":"agent","active":true}),
                "stage_boundary",
            ),
        ] {
            let mut view = RunsView::new();
            view.push_stream_line(test_stream_record(value).to_string());
            let kind = match expected {
                "text" => StreamKind::Text,
                "reasoning" => StreamKind::Reasoning,
                "stdout" => StreamKind::Stdout,
                "stderr" => StreamKind::Stderr,
                "tool_output" | "tool_result" => StreamKind::Tool,
                _ => StreamKind::Boundary,
            };
            assert_eq!(
                view.stream_pane.stream_lines.back().unwrap().kind,
                kind,
                "{case}: envelope"
            );
        }
    }

    #[test]
    fn shared_classifier_notices_break_coalescing_but_invalid_envelopes_do_not() {
        for kind in [
            "lagged",
            "reconnecting",
            "reconnected",
            "watch_ended",
            "transport_error",
            "error",
        ] {
            let notice = serde_json::json!({"type": kind, "message": "connection changed"});
            assert!(
                matches!(StreamFrame::classify(&notice), StreamFrame::Notice(actual) if actual == kind)
            );
            let mut view = RunsView::new();
            push_invocation_stream(&mut view, "a", "stream_chunk", "before");
            let mut malformed = notice.clone();
            malformed["event"] = serde_json::Value::Null;
            assert!(matches!(
                StreamFrame::classify(&malformed),
                StreamFrame::Other
            ));
            view.push_stream_line(malformed.to_string());
            assert_eq!(view.stream_pane.stream_lines.len(), 1);
            assert!(view.stream_pane.stream_tail_open);
            view.push_stream_line(notice.to_string());
            assert!(!view.stream_pane.stream_tail_open);
            assert_eq!(view.stream_pane.stream_tail_kind, None);
            push_invocation_stream(&mut view, "a", "stream_chunk", "after");
            assert_eq!(stream_texts(&view), vec!["before", "after"]);
            let retained = &view.stream_pane.stream_lines[1];
            assert_eq!(retained.kind, StreamKind::Notice);
            if matches!(kind, "error" | "transport_error") {
                assert_eq!(retained.text, "connection changed");
            } else {
                assert_eq!(retained.text, format!("[{kind}: connection changed]"));
            }
        }
    }

    fn identity_draft(app: &mut App, text: &str, cursor: usize) {
        app.replace_input(text);
        app.input_cursor = cursor;
    }
}
