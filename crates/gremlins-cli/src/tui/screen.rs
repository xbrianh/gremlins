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

use std::collections::{HashMap, VecDeque};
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

use crate::presentation::{REASONING_COMPLETED_TITLE, REASONING_PLACEHOLDER_TITLE};
use crate::tui::buffer::{line_wrapped_height, wrapped_height};
use crate::tui::motif;
#[cfg(test)]
use crate::tui::protocol::StreamFrame;
use crate::tui::render_context::{ActiveRun, LiveExecution, RenderContext, Target};
use crate::tui::stream_pane::StreamPane;
#[cfg(test)]
use crate::tui::stream_pane::{StreamEntry, StreamInvocation, StreamKind};
use crate::tui::theme::DEFAULT_THEME;
use crate::tui::widgets::{
    layout_widgets, render_wrapped_tail, InfoBarWidget, InputBarWidget, LiveAreaWidget,
    StreamingWidget, TranscriptWidget,
};

/// Approximate number of rows reserved at the bottom of the screen for the
/// input and info bars before the first layout pass runs. The real value is
/// tracked each frame from the live widget stack.
const INITIAL_RESERVED_ROWS: u16 = 2;
const ENDED_INVOCATIONS_PER_SELECTOR: usize = 64;

/// A fresh reasoning band: the shared reasoning stream configured with the
/// transcript's one-cell left inset so its title and body align with the
/// transcript's own inner margin. Constructed identically in
/// [`Scene::default`] and [`LiveArea::finish_turn`] so the two cannot drift.
pub(crate) fn new_reasoning_band() -> StreamingWidget {
    StreamingWidget::reasoning(TranscriptWidget::STREAM_MAX_ROWS).with_left_margin(1)
}

/// The typed widget owner.
///
/// Chat widgets live in concrete fields, and full-screen bodies live behind
/// [`ScreenView`]. Screen composition takes the scene out temporarily,
/// erases each field to `&mut dyn LiveAreaWidget` for the recursive layout
/// engine, then puts it back. The renderer only calls trait methods.
struct Scene {
    transcript: TranscriptWidget,
    reasoning: StreamingWidget,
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
    reasoning: StreamingWidget,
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
    /// Whether [`Drop`] should restore the terminal (raw mode, cursor).
    needs_terminal_cleanup: bool,
    /// Typed widget owner; taken out per frame so chat widgets or the active
    /// full-screen body can be erased into an ordered slice of
    /// `&mut dyn LiveAreaWidget` for the shared recursive layout engine.
    scene: Scene,
    /// Whether the previous composed screen was chat. Used to clear the
    /// visible frame exactly once when leaving a full-screen view.
    last_screen_was_chat: bool,
    /// Rows occupied by the bottom bars (input + info) in the most recent
    /// frame. These rows are excluded from the scrollback region.
    reserved_rows: u16,
    /// Per-target render state. The active target's widgets are in `scene`;
    /// all other targets are stored here.
    target_states: std::collections::HashMap<Target, RenderTargetState>,
    /// The target whose widgets are currently loaded into `scene`.
    active_target: Option<Target>,
    /// Aggregate selectors own independent invocation widgets, in first-seen order.
    invocation_states: std::collections::HashMap<Target, Vec<(Target, RenderTargetState)>>,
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
    ) -> io::Result<u16> {
        use ratatui::widgets::{Paragraph, Widget, Wrap};

        let height = {
            let h = Paragraph::new(lines.to_vec())
                .wrap(Wrap { trim: false })
                .line_count(width);
            if h == 0 {
                return Ok(0);
            }
            h.min(u16::MAX as usize) as u16
        };

        log::debug!(
            "LiveArea::commit_scrollback rows={height} lines={}",
            lines.len()
        );

        // Render the overflow content into a temporary buffer.
        let area = Rect::new(0, 0, width, height);
        let mut tmp = Buffer::empty(area);
        Paragraph::new(lines.to_vec())
            .wrap(Wrap { trim: false })
            .render(area, &mut tmp);

        #[cfg(feature = "telemetry")]
        {
            let fingerprints: Vec<String> = (0..height)
                .map(|y| {
                    let row: String = (0..width).map(|x| tmp[(x, y)].symbol()).collect();
                    let trimmed = row.trim_end();
                    let preview: String = trimmed.chars().take(40).collect();
                    format!("{}|{}c", preview, trimmed.len())
                })
                .collect();
            log::info!(
                "SCROLLBACK_COMMIT rows={height} cells=[{}]",
                fingerprints.join(" ; "),
            );
        }

        // The terminal scroll region is only `region_rows` tall, so a
        // single draw+scroll can commit at most that many rows. Commit the
        // overflow in chunks so a response taller than the viewport is
        // preserved in full instead of being clipped.
        let region_rows = self.scrollable_rows();
        let mut committed = 0u16;
        while committed < height {
            let chunk = (height - committed).min(region_rows);
            if chunk == 0 {
                break;
            }

            // Write this chunk at the top of the scroll region.
            let mut cells: Vec<(u16, u16, &Cell)> = Vec::new();
            for y in 0..chunk {
                for x in 0..width {
                    cells.push((x, y, &tmp[(x, committed + y)]));
                }
            }
            self.backend
                .draw(cells.into_iter())
                .map_err(|e| io::Error::other(e.to_string()))?;

            // Push the chunk into terminal scrollback.
            self.backend
                .scroll_region_up(0..region_rows, chunk)
                .map_err(|e| io::Error::other(e.to_string()))?;

            // Keep prev buffer in lockstep with the terminal.
            shift_buffer_up(&mut self.prev, region_rows, chunk);

            // Capture for tests.
            for y in 0..chunk {
                let row: String = (0..width as usize)
                    .map(|x| tmp[(x as u16, committed + y)].symbol())
                    .collect();
                self.scrollback_log.push(trim_trailing_whitespace(&row));
            }

            committed += chunk;
        }

        self.backend
            .flush()
            .map_err(|e| io::Error::other(e.to_string()))?;
        Ok(committed)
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

    /// Rows that participate in scrollback. The bottom bars (input + info)
    /// are kept out of the scrolling region; their combined height is
    /// tracked each frame in [`Self::reserved_rows`].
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
        if chat_layout && !overflow.is_empty() {
            let lines: Vec<Line<'static>> = overflow.into_iter().map(|(_, line)| line).collect();
            self.commit_scrollback(&lines, self.cols)?;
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

        self.draw(|_| {})
    }

    /// Bind an uninitialized renderer without replacing its current widgets.
    pub(super) fn bind_target(&mut self, target: &Target) {
        self.active_target.get_or_insert_with(|| target.clone());
    }

    pub(super) fn is_active_target(&self, target: &Target) -> bool {
        self.active_target.as_ref() == Some(target)
    }

    pub(super) fn sync_target_state(&mut self, active_request: bool, chat_model: Option<String>) {
        let target = self
            .active_target
            .as_ref()
            .expect("target bound before sync");
        let state = self.target_states.entry(target.clone()).or_default();
        state.active_request = active_request;
        state.chat_model = chat_model;
    }

    pub(super) fn target_state(&self) -> Option<(bool, Option<String>)> {
        let state = self.target_states.get(self.active_target.as_ref()?)?;
        Some((state.active_request, state.chat_model.clone()))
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
        let live: std::collections::HashSet<_> = live_executions
            .values()
            .map(|execution| execution.target())
            .collect();
        for states in self.invocation_states.values_mut() {
            let protected = |target: &Target, state: &RenderTargetState| {
                live.contains(target) || state.transcript.has_current_turn()
            };
            let ended = states
                .iter()
                .filter(|(target, state)| !protected(target, state))
                .count();
            let mut excess = ended.saturating_sub(ENDED_INVOCATIONS_PER_SELECTOR);
            // Exact target state and drafts remain independent of aggregate history.
            states.retain(|(target, state)| {
                if excess > 0 && !protected(target, state) {
                    excess -= 1;
                    false
                } else {
                    true
                }
            });
        }
    }

    fn compose_chat(&mut self, scene: &mut Scene, ctx: &RenderContext) -> io::Result<()> {
        let target = self.active_target.clone().expect("bound during compose");
        let mut invocations = self.invocation_states.remove(&target).unwrap_or_default();
        // Run accounting is a live projection, never transcript history.
        let reasoning_title = scene.reasoning.title().map(str::to_owned);
        if ctx.target_is_session_chat
            && reasoning_title
                .as_deref()
                .is_some_and(|title| title != REASONING_PLACEHOLDER_TITLE && !title.is_empty())
        {
            let mut retained_run = ActiveRun::default();
            if let Some(usage) = ctx.retained_chat_usage {
                retained_run.merge_usage(usage);
            }
            let run = ctx
                .chat_run_id
                .and_then(|id| ctx.active_runs.get(id))
                .unwrap_or(&retained_run);
            let title = run.home_usage_title(reasoning_title.as_deref());
            scene.reasoning.set_title(&title);
        }
        let mut widgets: Vec<&mut dyn LiveAreaWidget> =
            vec![&mut scene.transcript, &mut scene.reasoning];
        for (_, state) in &mut invocations {
            widgets.push(&mut state.transcript);
            widgets.push(&mut state.reasoning);
        }
        widgets.push(&mut scene.input_bar);
        widgets.push(&mut scene.info_bar);
        let layout = layout_widgets(widgets.as_mut_slice(), self.cols, self.rows, ctx);
        self.reserved_rows = layout
            .heights
            .get(widgets.len() - 2)
            .copied()
            .unwrap_or(0)
            .saturating_add(layout.heights.last().copied().unwrap_or(0));
        let result = self.finish_compose(
            widgets.as_mut_slice(),
            &layout.heights,
            layout.overflow,
            ctx,
            true,
        );
        // An empty title clears StreamingText's Option, restoring an idle scene
        // to None rather than retaining the temporary accounting projection.
        scene
            .reasoning
            .set_title(reasoning_title.as_deref().unwrap_or_default());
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

    /// Update the `active_request` flag in the stored state for `target`.
    ///
    /// When `target` is the active target the live `App` field is authoritative;
    /// this only writes into the per-target map so the value is restored correctly
    /// on the next target switch.
    pub fn set_target_active_request(&mut self, target: &Target, active: bool) {
        self.target_states
            .entry(target.clone())
            .or_default()
            .active_request = active;
    }

    /// Store a model reply for restoration when `target` is selected.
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
    pub fn with_target_transcript<R>(
        &mut self,
        target: &Target,
        f: impl FnOnce(&mut TranscriptWidget, &mut StreamingWidget) -> R,
    ) -> R {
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
    pub fn with_invocation_transcript(
        &mut self,
        target: &Target,
        invocation: &Target,
        f: impl FnOnce(&mut TranscriptWidget, &mut StreamingWidget),
    ) {
        if target == invocation {
            self.with_target_transcript(target, f);
            return;
        }
        let states = self.invocation_states.entry(target.clone()).or_default();
        let index = states.iter().position(|(key, _)| key == invocation);
        let index = index.unwrap_or_else(|| {
            states.push((invocation.clone(), RenderTargetState::new()));
            states.len() - 1
        });
        let state = &mut states[index].1;
        f(&mut state.transcript, &mut state.reasoning);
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

    fn reasoning_mut(&mut self) -> &mut StreamingWidget {
        &mut self.scene.reasoning
    }

    /// Clear the live reasoning band's title and body for a new turn.
    fn reset_reasoning(&mut self) {
        self.reasoning_mut().set_title("");
        self.reasoning_mut().clear();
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

    /// Start a new turn with the given prompt: push a separator and the
    /// markdown-rendered prompt, then pin the turn start. The live reasoning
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

    /// Flush the reasoning partial buffer (if any) into a completed
    /// reasoning line.
    #[allow(dead_code)]
    pub fn flush_reasoning(&mut self) {
        self.reasoning_mut().flush();
    }

    /// Append reasoning text (may be a partial chunk). When the title is empty
    /// (i.e. before the first `TurnComplete` of the turn) this establishes the
    /// `clanking` placeholder title so the live band shows its header
    /// immediately instead of waiting for `TurnComplete`. An existing stats
    /// title is left intact so the latest completed agent-loop turn's numbers
    /// stay visible throughout the next agent-loop turn's reasoning.
    #[allow(dead_code)]
    pub fn push_reasoning_text(&mut self, text: &str) {
        let reasoning = self.reasoning_mut();
        if reasoning.title_is_empty() {
            reasoning.set_title(REASONING_PLACEHOLDER_TITLE);
        }
        reasoning.push_text(text);
    }

    /// Replace the reasoning stream's title row with the live
    /// token/cache stats string.
    #[allow(dead_code)]
    pub fn set_reasoning_title(&mut self, title: &str) {
        self.reasoning_mut().set_title(title);
    }

    /// Relabel the current reasoning title's leading word from the active
    /// `clanking` placeholder to the finished `clawnked` label without
    /// disturbing the turn number or trailing token/cache stats.
    #[allow(dead_code)]
    pub fn relabel_reasoning_title(&mut self) {
        let new_title = self
            .scene
            .reasoning
            .title()
            .map(|t| t.replacen(REASONING_PLACEHOLDER_TITLE, REASONING_COMPLETED_TITLE, 1));
        if let Some(new_title) = new_title {
            self.scene.reasoning.set_title(&new_title);
        }
    }

    /// Append a live tool-output chunk to the transcript's tool stream keyed
    /// by tool-call id.
    #[allow(dead_code)]
    pub fn push_tool_output_chunk(&mut self, id: &str, call: &str, text: &str) {
        self.transcript_mut().push_tool_output_chunk(id, call, text);
    }

    /// Route Task progress to the active invocation's transcript.
    #[allow(dead_code)]
    pub fn apply_task_event(
        &mut self,
        corr: &gremlins::events::CorrId,
        context: &gremlins::events::EventContext,
        event: &gremlins::events::EventKind,
    ) -> bool {
        self.transcript_mut().apply_task_event(corr, context, event)
    }

    /// Commit the finished tool stream (or a single `◇` event line for a
    /// non-streaming tool) into the transcript's permanent tool segment.
    #[allow(dead_code)]
    pub fn commit_tool_result(&mut self, id: &str, call: &str) {
        self.transcript_mut().commit_tool_result(id, call);
    }

    /// Seed the current turn's tool-call list for exactly-once completion
    /// reconciliation.
    #[allow(dead_code)]
    pub fn reconcile_tool_calls(&mut self, calls: &[String]) {
        self.transcript_mut().reconcile_tool_calls(calls);
    }

    /// Clear the embedded tool streams at a turn boundary.
    pub fn clear_tool_output(&mut self) {
        self.transcript_mut().clear_tool_output();
    }

    /// Record a tool call with a bare `◇` name line. Production routing
    /// uses `commit_tool_result`; this direct insertion path exists for
    /// tests and future non-streaming callers.
    #[cfg(test)]
    pub fn push_tool(&mut self, name: &str) {
        self.transcript_mut().push_tool_line(name);
    }

    /// Append streaming response text.
    #[allow(dead_code)]
    pub fn push_response(&mut self, text: &str) {
        self.transcript_mut().push_response(text);
    }

    /// Replace the entire response text (used for Done reconciliation).
    #[allow(dead_code)]
    pub fn replace_response(&mut self, text: &str) {
        self.transcript_mut().replace_response(text);
    }

    /// Reconcile the current turn's streamed response against the
    /// authoritative full text from `TurnComplete`.
    #[allow(dead_code)]
    pub fn reconcile_response(&mut self, text: &str) {
        self.transcript_mut().reconcile_response(text);
    }

    /// Unpin the current turn and clear its draft state. The live reasoning
    /// band is replaced with a fresh title-less stream so it collapses and its
    /// body is discarded; after the transcript has rebuilt the response and
    /// reconciled pending tool results, the band's title line is committed as
    /// the final FIFO line of the finished turn.
    #[allow(dead_code)]
    pub fn finish_turn(&mut self) {
        let stream = std::mem::replace(&mut self.scene.reasoning, new_reasoning_band());
        let had_turn = self.transcript_mut().has_current_turn();
        self.transcript_mut().finish_turn();
        if had_turn {
            self.transcript_mut().commit_reasoning_title(stream);
        }
    }

    /// Whether the current turn has any content.
    #[allow(dead_code)]
    pub fn has_current_turn(&self) -> bool {
        self.scene.transcript.has_current_turn()
    }

    /// Whether the current turn's streaming response is empty.
    #[allow(dead_code)]
    pub fn response_is_empty(&self) -> bool {
        self.scene.transcript.response_is_empty()
    }

    /// Borrow the current turn's streaming response text.
    #[cfg(test)]
    pub fn response_text(&self) -> &str {
        self.scene.transcript.response_accumulator()
    }

    /// Finish the current turn's response at `Done` time.
    ///
    /// `text` is the authoritative final model text (the `Done` tool's
    /// summary when nothing was streamed, otherwise the streamed response).
    /// `summary` is the `Done` tool's `summary` argument, appended to the
    /// response so it is displayed as part of the finished turn.
    ///
    /// The summary is skipped when it is empty or when it already equals the
    /// text now on screen (e.g. the fallback above used it as the response
    /// body), so it is never duplicated.
    #[allow(dead_code)]
    pub fn finish_response(&mut self, text: &str, summary: &str) {
        if self.response_is_empty() && !text.is_empty() {
            self.replace_response(text);
        }
        if !summary.is_empty() && summary != text {
            self.push_response("\n\n");
            self.push_response(summary);
        }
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
        self.transcript_mut().push_transcript_line(line);
    }

    /// Append a block of system messages to the transcript with default
    /// style, applying blank-line padding once before the block.
    pub fn push_transcript_block(&mut self, block: Vec<String>) {
        self.transcript_mut().push_transcript_block(block);
    }

    /// Append a pre-styled line to the transcript (e.g. the startup spire).
    pub fn push_styled_line(&mut self, line: ratatui::text::Line<'static>) {
        self.transcript_mut().push_styled_line(line);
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

    /// Measure the same Runs allocation and stream chrome used during painting.
    pub(super) fn watch_body_height(&self, ctx: &RenderContext) -> usize {
        let Some(id) = ctx.watch_following else {
            return 0;
        };
        if !ctx.watch_screen {
            return 0;
        }
        // Measuring scratch widgets avoids changing the live viewport or transcript.
        let mut view = RunsView::new();
        if let Some(ScreenView::Runs(current)) = &self.scene.screen_view {
            view.watch_pending = current.watch_pending;
            view.legend_open = current.legend_open;
        }
        let mut info = InfoBarWidget;
        let layout = layout_widgets(&mut [&mut view, &mut info], self.cols, self.rows, ctx);
        let area = Rect::new(0, 0, self.cols, layout.heights[0]);
        let (area, _) = view.split_legend_layout(area, ctx, id);
        let Some((_, stream_area)) = watch_panes(area) else {
            return 0;
        };
        view.stream_layout(stream_area, ctx, id).body.height as usize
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

/// Minimum rows kept for the inline stream body so the wrapped header cannot
/// crowd the live tail out of a short or narrow terminal.
const WATCH_STREAM_MIN_BODY_ROWS: u16 = 3;

#[cfg(test)]
fn stream_invocation(value: &serde_json::Value) -> Option<StreamInvocation> {
    let record = gremlins::log_record::LogRecord::from_value(value).ok()?;
    super::protocol::stream_identity_from_record(&record)
}

use super::app::WatchRow;

#[derive(Default)]
struct WatchViewport {
    area: Option<Rect>,
    visible: Vec<WatchRow>,
    heights: Vec<usize>,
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
    pub(crate) watch_execution: Option<LiveExecution>,
    stream_pane: StreamPane,
    viewport: std::cell::RefCell<WatchViewport>,
}

use super::text::truncate_str;

use crate::presentation::{Usage, DURATION_HEADER, DURATION_LABEL, USAGE_HEADERS, USAGE_LABELS};
use unicode_width::UnicodeWidthStr;

fn run_usage_cells(run: &ActiveRun) -> [String; 7] {
    Usage {
        prompt_tokens: run.prompt_tokens,
        completion_tokens: run.completion_tokens,
        reasoning_tokens: run.reasoning_tokens,
        cached_input_tokens: run.cached_input_tokens,
        cache_creation_input_tokens: None,
        turns: run.turns.map(|n| n as u64),
        cost_usd: run.cost_usd,
    }
    .listing_cells()
}

fn run_status(run: &ActiveRun) -> &'static str {
    match run.status.as_str() {
        "running" => motif::glyph::RUNNING,
        "done" => motif::glyph::DONE,
        "failed" => motif::glyph::FAILED,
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
    id: usize,
    status: usize,
    stage: usize,
    definition: usize,
    duration: Option<usize>,
    metrics: Vec<usize>,
    clip_width: Option<usize>,
}

impl ColumnWidths {
    fn line(
        &self,
        cursor: &str,
        identity: [&str; 4],
        duration: &str,
        metrics: &[String; 7],
    ) -> (String, Option<Range<usize>>) {
        use unicode_segmentation::UnicodeSegmentation;

        let widths = [self.id, self.status, self.stage, self.definition];
        let mut line = format!("{cursor} ");
        let mut glyph_range = None;
        for (index, (value, width)) in identity.into_iter().zip(widths).enumerate() {
            if index > 0 {
                line.push_str("  ");
            }
            let cell = truncate_str(value, width);
            if index == 1 && !value.is_empty() && cell == value {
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
            id: 2,
            status: 0,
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
            let raw_def = run.definition.as_str();
            let cells = run_usage_cells(run);
            let duration = run.duration(now);
            w.duration = Some(w.duration.unwrap_or_default().max(duration.width()));

            // For text columns we measure display width, not byte length.
            w.id = w.id.max(unicode_width::UnicodeWidthStr::width(raw_id));
            w.status = w
                .status
                .max(unicode_width::UnicodeWidthStr::width(raw_status));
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

    /// Drop usage from the right, then duration, preserving the identity minima.
    fn clamp(&mut self, max_width: usize) {
        let identity_min = 2 + self.status + 5 + 4;
        const OVERHEAD: usize = 2 + 3 * 2;
        self.clip_width = (max_width < OVERHEAD + identity_min).then_some(max_width);
        while OVERHEAD
            + identity_min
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
        let text_desired = self.id + self.status + self.stage + self.definition;
        if text_desired <= text_budget {
            return;
        }
        let mins = [2usize, self.status, 5, 4]; // id, status, stage, definition
        let cols = [
            &mut self.id,
            &mut self.status,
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

impl RunsView {
    pub fn new() -> Self {
        Self {
            watch_pending: false,
            legend_open: false,
            watch_execution: None,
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
        self.watch_execution = None;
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
        let glyph = run_status(run);
        let (text, glyph_range) = w.line(
            sel,
            [id, glyph, &run.stage, &run.definition],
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

    fn invocation_row(invocation: &LiveExecution, selected: bool) -> Line<'static> {
        let style = if selected {
            Style::default()
                .fg(DEFAULT_THEME.midnight)
                .bg(DEFAULT_THEME.cursor)
                .add_modifier(Modifier::BOLD)
        } else {
            Style::default().fg(DEFAULT_THEME.text)
        };
        let marker = if selected { "▶" } else { " " };
        Line::from(Span::styled(
            format!(
                "{marker}   ↳ {} [{}] {}",
                invocation.stage, invocation.stage_type, invocation.stage_run_id
            ),
            style,
        ))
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

    fn split_legend_layout(
        &self,
        area: Rect,
        ctx: &RenderContext,
        id: &str,
    ) -> (Rect, Vec<Line<'static>>) {
        if !self.legend_open {
            return (area, Vec::new());
        }
        let Some((_, stream)) = watch_panes(area) else {
            return (area, Vec::new());
        };
        let layout = self.stream_layout(stream, ctx, id);
        let footer = wrapped_height(&layout.footer_lines, stream.width) as u16;
        self.duration_legend_layout(
            area,
            2.max(footer.saturating_add(WATCH_STREAM_MIN_BODY_ROWS)),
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

    fn render_table(&self, area: Rect, buf: &mut Buffer, ctx: &RenderContext) {
        for y in 0..area.height {
            for x in 0..area.width {
                buf[(area.x + x, area.y + y)].reset();
            }
        }
        if area.width == 0 || area.height == 0 {
            *self.viewport.borrow_mut() = WatchViewport::default();
            return;
        }

        let mut reserved = ActiveRun::new("idle");
        reserved.definition = "session chat".into();
        let runs: Vec<_> = ctx
            .watch_ids
            .iter()
            .filter_map(|id| {
                ctx.active_runs
                    .get(id)
                    .or_else(|| (ctx.chat_run_id == Some(id.as_str())).then_some(&reserved))
                    .map(|run| (id.as_str(), run))
            })
            .collect();
        let mut widths = ColumnWidths::from_runs(&runs, ctx.now);
        widths.clamp(area.width as usize);

        let header_style = Style::default()
            .fg(DEFAULT_THEME.heading_primary)
            .add_modifier(Modifier::BOLD);
        let subhead_style = Style::default()
            .fg(DEFAULT_THEME.accent_secondary)
            .add_modifier(Modifier::BOLD);

        // Column-header row using the same computed widths.
        let (col_header, _) = widths.line(
            " ",
            ["ID", "", "STAGE", "DEF"],
            DURATION_HEADER,
            &USAGE_HEADERS.map(str::to_string),
        );

        let header_lines = vec![
            Line::from(Span::styled("  g r e m l i n s", header_style)),
            Line::from(Span::styled(col_header, subhead_style)),
            motif::streamline_rule_brass(area.width),
        ];
        let header_wrapped = wrapped_height(&header_lines, area.width) as u16;
        let running = runs.iter().filter(|(_, r)| r.status == "running").count();
        let total = runs.len();
        let counts = format!("  {running} running · {total} total");
        let hint = "? legend";
        let gap = (area.width as usize).saturating_sub(counts.width() + hint.width());
        let mut footer_line = Line::from(Span::styled(
            counts,
            Style::default()
                .fg(DEFAULT_THEME.accent_secondary)
                .add_modifier(Modifier::BOLD),
        ));
        if gap > 0 {
            footer_line.spans.push(Span::raw(" ".repeat(gap)));
            footer_line.spans.push(Span::styled(
                hint,
                Style::default().fg(DEFAULT_THEME.subtle),
            ));
        }
        let footer_wrapped = line_wrapped_height(&footer_line, area.width) as u16;
        let (area, legend) = self.legend_layout(
            area,
            header_wrapped
                .saturating_add(footer_wrapped)
                .saturating_add(1),
        );
        self.render_legend(area, legend, buf);

        // Pin the header and footer, and give the run list the space between
        // them. On a one-row viewport the footer wins and the list disappears.
        let footer_rows = footer_wrapped.min(area.height);
        let header_rows = header_wrapped.min(area.height.saturating_sub(footer_rows));
        let body_rows = area
            .height
            .saturating_sub(header_rows)
            .saturating_sub(footer_rows);

        Paragraph::new(header_lines)
            .wrap(Wrap { trim: false })
            .render(Rect::new(area.x, area.y, area.width, header_rows), buf);

        let body_area = Rect::new(
            area.x,
            area.y.saturating_add(header_rows),
            area.width,
            body_rows,
        );
        let rows = &ctx.watch_ids;
        let selected = ctx.watch_selection.map(|id| WatchRow::List(id.to_owned()));
        let mut viewport = self.viewport.borrow_mut();
        let reuse = viewport.reusable(body_area, selected.as_ref())
            && rows.get(viewport.range.clone()).is_some();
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
            // Scroll a contiguous window of running rows so the highlighted
            // id stays visible even when the sorted list is taller than the
            // table body.
            let selected_idx = ctx
                .watch_selection
                .and_then(|selected| rows.iter().position(|id| id == selected))
                .unwrap_or(0);
            let row_line = |id: &String| {
                let selected = ctx.watch_selection == Some(id.as_str());
                if let Some(invocation) = ctx.live_executions.get(id) {
                    Some(Self::invocation_row(invocation, selected))
                } else {
                    ctx.active_runs
                        .get(id)
                        .or_else(|| (ctx.chat_run_id == Some(id.as_str())).then_some(&reserved))
                        .map(|run| Self::run_row(id, run, selected, &widths, ctx.now))
                }
            };
            // Validate wrapping as well as identity before retaining a window.
            let pinned_lines: Vec<_> = if reuse {
                rows[viewport.range.clone()]
                    .iter()
                    .filter_map(row_line)
                    .collect()
            } else {
                Vec::new()
            };
            let pinned_heights: Vec<_> = pinned_lines
                .iter()
                .map(|line| line_wrapped_height(line, area.width))
                .collect();
            let pinned_ids: Vec<_> = if reuse {
                rows[viewport.range.clone()]
                    .iter()
                    .filter(|id| {
                        ctx.live_executions.contains_key(*id)
                            || ctx.active_runs.contains_key(*id)
                            || ctx.chat_run_id == Some(id.as_str())
                    })
                    .cloned()
                    .map(WatchRow::List)
                    .collect()
            } else {
                Vec::new()
            };
            let reuse =
                reuse && pinned_heights == viewport.heights && pinned_ids == viewport.visible;
            let mut lines = VecDeque::new();
            let mut start = selected_idx;
            let mut end = selected_idx + 1;
            if reuse {
                start = viewport.range.start;
                end = viewport.range.end;
                lines.extend(pinned_lines);
            } else {
                let mut height = 0;
                if let Some(line) = row_line(&rows[selected_idx]) {
                    height = line_wrapped_height(&line, area.width);
                    lines.push_back(line);
                }
                // Count a partially clipped selection once, but never unknown IDs.
                for index in (0..selected_idx).rev() {
                    let Some(line) = row_line(&rows[index]) else {
                        start = index;
                        continue;
                    };
                    let h = line_wrapped_height(&line, area.width);
                    if height + h > body_rows as usize {
                        break;
                    }
                    start = index;
                    height += h;
                    lines.push_front(line);
                }
                for (index, id) in rows.iter().enumerate().skip(selected_idx + 1) {
                    let Some(line) = row_line(id) else {
                        end = index + 1;
                        continue;
                    };
                    let h = line_wrapped_height(&line, area.width);
                    if height + h > body_rows as usize {
                        break;
                    }
                    end = index + 1;
                    height += h;
                    lines.push_back(line);
                }
            }
            next.range = start..end;
            next.heights = lines
                .iter()
                .map(|line| line_wrapped_height(line, area.width))
                .collect();
            next.visible = rows[start..end]
                .iter()
                .filter(|id| {
                    ctx.live_executions.contains_key(*id)
                        || ctx.active_runs.contains_key(*id)
                        || ctx.chat_run_id == Some(id.as_str())
                })
                .cloned()
                .map(WatchRow::List)
                .collect();
            next.pinned = reuse;

            Paragraph::new(Vec::from(lines))
                .wrap(Wrap { trim: false })
                .render(body_area, buf);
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

    fn stream_layout(&self, area: Rect, ctx: &RenderContext, id: &str) -> StreamLayout {
        let status = ctx
            .active_runs
            .get(id)
            .map(|run| (run.status.as_str(), run.stage.as_str()))
            .unwrap_or(("unknown", ""));
        let finished = status.0 != "running";
        let stream_error = ctx.watch_follow_error;

        let header_label = if stream_error.is_some() {
            "◆ stream error: "
        } else if self.watch_pending {
            "◆ connecting: "
        } else {
            "◆ following: "
        };
        let mut header_spans = vec![
            Span::styled(
                header_label,
                Style::default()
                    .fg(DEFAULT_THEME.heading_primary)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(
                id.to_string(),
                Style::default()
                    .fg(DEFAULT_THEME.danger)
                    .add_modifier(Modifier::BOLD),
            ),
        ];
        let selected = ctx.watch_tree.and_then(|tree| match &tree.cursor {
            crate::tui::stage_tree::RowKey::Stage(path)
            | crate::tui::stage_tree::RowKey::Child(path) => Some(path.as_str()),
            _ => None,
        });
        header_spans.push(Span::styled(
            "  stage: ",
            Style::default().fg(DEFAULT_THEME.subtle),
        ));
        header_spans.push(Span::styled(
            selected.unwrap_or("(all)").to_string(),
            Style::default().fg(DEFAULT_THEME.chrome),
        ));
        let current = ctx
            .watch_tree
            .and_then(|tree| tree.current_stage())
            .or_else(|| (!status.1.is_empty()).then_some(status.1));
        if let Some(current) = current.filter(|current| Some(*current) != selected) {
            header_spans.push(Span::styled(
                format!("  current: {current}"),
                Style::default().fg(DEFAULT_THEME.subtle),
            ));
        }

        let status_line = Line::from(vec![
            Span::styled("  status: ", Style::default().fg(DEFAULT_THEME.subtle)),
            Span::styled(
                status.0.to_string(),
                match status.0 {
                    "running" => Style::default().fg(DEFAULT_THEME.success),
                    "failed" => Style::default().fg(DEFAULT_THEME.danger),
                    _ => Style::default().fg(DEFAULT_THEME.text),
                },
            ),
        ]);

        let header_lines = vec![Line::from(header_spans), status_line];
        let header_wrapped = wrapped_height(&header_lines, area.width) as u16;

        let mut footer_lines: Vec<Line<'static>> = Vec::new();
        if let Some(message) = stream_error {
            footer_lines.push(Line::from(Span::styled(
                format!("  ◆ disconnected: {message}"),
                Style::default()
                    .fg(DEFAULT_THEME.danger)
                    .add_modifier(Modifier::BOLD),
            )));
        } else if finished && !self.watch_pending {
            footer_lines.push(Line::from(Span::styled(
                "  ◆ stream finished",
                Style::default()
                    .fg(DEFAULT_THEME.accent_secondary)
                    .add_modifier(Modifier::BOLD),
            )));
        }
        let footer_wrapped = if footer_lines.is_empty() {
            0
        } else {
            wrapped_height(&footer_lines, area.width) as u16
        };

        // Reserve a minimum body band for the log tail, then pin the footer
        // and let the wrapped header take whatever remains.
        let footer_rows = footer_wrapped.min(area.height);
        let max_header_rows = area
            .height
            .saturating_sub(footer_rows)
            .saturating_sub(WATCH_STREAM_MIN_BODY_ROWS);
        let header_rows = header_wrapped.min(max_header_rows);
        let body_rows = area
            .height
            .saturating_sub(header_rows)
            .saturating_sub(footer_rows);

        StreamLayout {
            header_lines,
            footer_lines,
            header: Rect::new(area.x, area.y, area.width, header_rows),
            body: Rect::new(
                area.x,
                area.y.saturating_add(header_rows),
                area.width,
                body_rows,
            ),
            footer: Rect::new(
                area.x,
                area.y.saturating_add(header_rows).saturating_add(body_rows),
                area.width,
                footer_rows,
            ),
        }
    }

    fn render_stream(&self, area: Rect, buf: &mut Buffer, ctx: &RenderContext, id: &str) {
        for y in 0..area.height {
            for x in 0..area.width {
                buf[(area.x + x, area.y + y)].reset();
            }
        }
        if area.width == 0 || area.height == 0 {
            return;
        }

        let layout = self.stream_layout(area, ctx, id);

        if layout.header.height > 0 {
            Paragraph::new(layout.header_lines)
                .wrap(Wrap { trim: false })
                .render(layout.header, buf);
        }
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

fn watch_panes(area: Rect) -> Option<(Rect, Rect)> {
    if area.width < 2 || area.height == 0 {
        return None;
    }
    let tree_width = area.width / 2;
    Some((
        Rect::new(area.x, area.y, tree_width, area.height),
        Rect::new(
            area.x + tree_width,
            area.y,
            area.width - tree_width,
            area.height,
        ),
    ))
}

struct StreamLayout {
    header_lines: Vec<Line<'static>>,
    footer_lines: Vec<Line<'static>>,
    header: Rect,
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

        let area = if let Some(id) = ctx.watch_following {
            let (content, legend) = self.split_legend_layout(area, ctx, id);
            self.render_legend(content, legend, buf);
            content
        } else {
            area
        };
        match (ctx.watch_following, watch_panes(area)) {
            (Some(following), Some((tree_area, stream_area))) => {
                self.render_stage_tree(tree_area, buf, ctx);
                self.render_stream(stream_area, buf, ctx, following);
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
    use crate::tui::screen_app::{
        compose, render_context, select_conversation, show_receipt, sync_app_state,
    };
    use crate::tui::theme::DEFAULT_THEME;
    use ratatui::{backend::TestBackend, buffer::Buffer, style::Style, text::Line as TuiLine};

    #[test]
    fn watch_body_measurement_matches_painted_layout_without_mutation() {
        for (width, height) in [
            (160, 45),
            (41, 18),
            (13, 8),
            (3, 3),
            (2, 3),
            (1, 3),
            (80, 0),
        ] {
            for status in ["running", "done", "error"] {
                let mut app = App::new();
                app.on_run_started("long-run-identity".into(), "saved".into(), String::new());
                app.show_runs();
                app.watch_following = Some("long-run-identity".into());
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
                        .filter(|&y| (width / 2..width).any(|x| buffer[(x, y)].symbol() == "z"))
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
                        assert!(rendered.contains("$ cost in USD"));
                        assert!(painted < closed_rows);
                    }
                }
            }
        }
    }

    #[test]
    fn watch_body_measurement_is_zero_without_a_visible_stream() {
        let mut app = App::new();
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
        let mut app = App::new();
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
    fn stream_header_distinguishes_cursor_from_current_stage() {
        use crate::tui::stage_tree::{RowKey, RowKind, StageKind, StageRow, StageTree, Status};

        let app = App::new();
        let mut tree = StageTree::new("run".into());
        tree.rows.push(StageRow {
            key: RowKey::Stage("inspect.plan".into()),
            connectors: vec![],
            path: "inspect.plan".into(),
            name: "plan".into(),
            kind: RowKind::Stage(StageKind::Exec),
            depth: 2,
            status: Status::Running,
        });
        let view = RunsView::new();
        for (cursor, selected, show_current) in [
            (RowKey::Stage("publish".into()), "publish", true),
            (RowKey::Root, "(all)", true),
            (RowKey::Stage("inspect.plan".into()), "inspect.plan", false),
        ] {
            tree.cursor = cursor;
            let mut ctx = render_context(&app, "0");
            ctx.watch_selection = Some("unrelated-run");
            ctx.watch_tree = Some(&tree);
            let area = Rect::new(0, 0, 120, 10);
            let mut buf = Buffer::empty(area);
            view.render_stream(area, &mut buf, &ctx, "run");
            let text = dump_buffer(&buf);
            assert!(text.contains(&format!("stage: {selected}")), "{text}");
            assert_eq!(
                text.contains("current: inspect.plan"),
                show_current,
                "{text}"
            );
            assert!(!text.contains("unrelated-run"), "{text}");
        }
    }

    #[test]
    fn watch_snapshot_table_jumps_retain_wrapped_invocation_window() {
        let mut app = App::new();
        for id in ["0", "a", "b", "c", "d", "e", "f"] {
            app.active_runs.insert(id.into(), ActiveRun::new("running"));
        }
        app.live_executions.insert(
            "c".into(),
            LiveExecution {
                run_id: "b".into(),
                stage: "wrapped".into(),
                stage_type: "exec".into(),
                stage_run_id: "x".repeat(260),
            },
        );
        let mut ctx = render_context(&app, "0");
        ctx.watch_ids = ["0", "a", "b", "c", "d", "e", "f"]
            .map(String::from)
            .to_vec();
        ctx.watch_selection = Some("d");
        // Leave six body rows for three runs and the wrapped invocation.
        let area = Rect::new(0, 0, 240, 10);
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
        view.render_table(Rect::new(0, 0, 240, 8), &mut buf, &ctx);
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
    fn watch_snapshot_clipping_unknown_rows_and_height_changes() {
        let mut app = App::new();
        app.live_executions.insert(
            "inv".into(),
            LiveExecution {
                run_id: "root".into(),
                stage: "stage".into(),
                stage_type: "exec".into(),
                stage_run_id: "x".repeat(700),
            },
        );
        let mut view = RunsView::new();
        let area = Rect::new(0, 0, 240, 5);
        let mut buf = Buffer::empty(area);
        {
            let mut ctx = render_context(&app, "0");
            ctx.watch_ids = vec!["unknown".into(), "inv".into()];
            ctx.watch_selection = Some("inv");
            view.render_table(area, &mut buf, &ctx);
            assert_eq!(
                view.viewport.borrow().visible,
                vec![WatchRow::List("inv".into())]
            );
            assert_eq!(view.jump_target('M'), Some(WatchRow::List("inv".into())));
        }
        app.live_executions.get_mut("inv").unwrap().stage_run_id = "short".into();
        let mut ctx = render_context(&app, "0");
        ctx.watch_ids = vec!["unknown".into(), "inv".into()];
        ctx.watch_selection = Some("inv");
        view.render_table(area, &mut buf, &ctx);
        assert!(!view.viewport.borrow().pinned);
        view.render_table(Rect::new(0, 0, 240, 1), &mut buf, &ctx);
        assert_eq!(view.jump_target('H'), None);
        ctx.watch_ids = vec!["unknown".into()];
        ctx.watch_selection = Some("unknown");
        view.render_table(area, &mut buf, &ctx);
        assert_eq!(view.jump_target('L'), None);
    }

    #[test]
    fn watch_snapshot_tree_jumps_pin_both_pane_widths() {
        use crate::tui::stage_tree::RowKey;
        let app = App::new();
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
                let mut ctx = render_context(&app, "0");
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
                Some(Rect::new(
                    0,
                    0,
                    if width >= 2 { width / 2 } else { width },
                    6
                ))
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
        let app = App::new();
        let tree = crate::tui::stage_tree::StageTree::new("root".into());
        let mut ctx = render_context(&app, "0");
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
        let app = App::new();
        let tree = scrolling_tree();
        let mut ctx = render_context(&app, "0");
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
                let row = |y| {
                    (area.x..area.x + pane_width)
                        .map(|x| buf[(x, y)].symbol())
                        .collect::<String>()
                };
                if height > 1 {
                    let header = row(area.y);
                    assert_eq!(
                        header.split_whitespace().collect::<Vec<_>>().join(" "),
                        "Run / stage ◷ ↑ ↓ ∴ % Σ↑ ↻ $"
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

        let mut app = App::new();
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
                        cost_usd: Some(0.25),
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
                        cost_usd: Some(0.125),
                        ..RunUsage::default()
                    },
                ),
            ],
        );
        let mut ctx = render_context(&app, "0");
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
                "Run / stage ◷ ↑ ↓ ∴ % Σ↑ ↻ $"
            );
            let selected = row(pane.bottom() - 1);
            for (label, value) in [
                ("↑", "617"),
                ("↓", "56"),
                ("∴", "89"),
                ("%", "50%"),
                ("Σ↑", "1.23k"),
                ("↻", "7"),
                ("$", "$0.1250"),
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
            assert!(header.ends_with('$'), "{header}");
            assert!(selected.ends_with("$0.1250"), "{selected}");
            assert!(selected.contains('▶'), "{selected}");
            assert!(!header.contains("Activity"), "{header}");
            let root = row(pane.y + 1);
            assert!(root.contains("root"), "{root}");
            assert!(!root.contains("stage9"), "split={split}: {root}");
            assert!(root.ends_with("$0.2500"), "split={split}: {root}");
            for (label, value) in [
                ("↑", "1.85k"),
                ("↓", "135"),
                ("∴", "92"),
                ("%", "25%"),
                ("Σ↑", "2.47k"),
                ("↻", "8"),
                ("$", "$0.2500"),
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
        let app = App::new();
        let tree = scrolling_tree();
        let mut ctx = render_context(&app, "0");
        ctx.watch_tree = Some(&tree);
        ctx.watch_following = Some("root");
        for split in [false, true] {
            for (pane_width, expected) in [
                (29, "Run / stage ◷ ↑ ↓ ∴ % Σ↑ ↻ $"),
                (28, "Run / stage ◷ ↑ ↓ ∴ % Σ↑ ↻"),
                (11, "Run / stage"),
            ] {
                let area = Rect::new(5, 2, pane_width * 2, 4);
                let pane = if split {
                    watch_panes(area).unwrap().0
                } else {
                    Rect::new(area.x, area.y, pane_width, area.height)
                };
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
                    "split={split}, pane width={pane_width}"
                );
                let selected = row(pane.bottom() - 1);
                if pane_width >= 12 {
                    assert!(selected.contains("stage9"), "{selected}");
                } else {
                    assert!(selected.contains("sta"), "{selected}");
                }
            }
        }
    }

    #[test]
    fn render_context_running_flag_tracks_daemon_run_status() {
        let mut app = App::new();
        assert!(!render_context(&app, "0").has_running_runs);

        app.active_runs.insert("run".into(), ActiveRun::new("done"));
        assert!(!render_context(&app, "1").has_running_runs);

        app.active_runs.get_mut("run").unwrap().status = "running".into();
        assert!(render_context(&app, "1").has_running_runs);

        app.active_runs.get_mut("run").unwrap().status = "stopped".into();
        assert!(!render_context(&app, "1").has_running_runs);
    }

    fn composed_text(live: &mut LiveArea<TestBackend>, app: &App) -> String {
        compose(live, app, None).unwrap();
        dump_buffer(live.backend().buffer())
    }

    #[test]
    fn selected_identity_survives_missing_metadata_and_follow_failure() {
        use crate::tui::app::Target;
        let mut app = App::new();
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
        let mut app = App::new();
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
            let mut app = App::new();
            let mut live = new_live(80, 24);
            let old = app.session_chat_target();
            let new = Target::from_run("identified");
            let other = Target::from_run("other");
            sync_app_state(&mut live, &app);
            live.submit_prompt("prompt".into());
            live.push_response("partial response");
            live.set_reasoning_title("thinking");
            live.push_reasoning_text("live reasoning");
            identity_draft(&mut app, "next draft", 4);
            app.active_request = true;
            app.chat_model = Some("model".into());
            app.set_conversation_status(old.clone(), ConversationStatus::Running);
            if background {
                select_conversation(&mut live, &mut app, other.clone());
                identity_draft(&mut app, "other draft", 2);
            }

            sync_app_state(&mut live, &app);
            live.migrate_target(&old, new.clone());
            app.migrate_chat_run_id("identified".into());
            assert!(!live.target_states.contains_key(&old));
            assert_eq!(app.conversation_status(&new), ConversationStatus::Running);
            if background {
                assert_eq!(app.selected_target, other);
                assert_eq!(app.input.text(), "other draft");
                assert_eq!(app.input_cursor, 2);
                assert!(!app.active_request);
                select_conversation(&mut live, &mut app, new.clone());
            }
            assert_eq!(app.selected_target, new);
            assert_eq!(live.active_target.as_ref(), Some(&new));
            assert_eq!(app.input.text(), "next draft");
            assert_eq!(app.input_cursor, 4);
            assert!(app.active_request);
            assert_eq!(app.chat_model.as_deref(), Some("model"));
            assert_eq!(live.response_text(), "partial response");
            assert!(live.has_current_turn());
            assert_eq!(live.scene.reasoning.title(), Some("thinking"));
            assert!(!live.scene.reasoning.is_empty());
            live.migrate_target(&new, new.clone());
            assert_eq!(live.response_text(), "partial response");
        }
    }

    fn receipt_bus_output(live: &mut LiveArea<TestBackend>, target: &Target) {
        live.with_target_transcript(target, |transcript, _| {
            transcript.push_transcript_block(vec!["unique operator message".into()]);
            transcript.push_response("unique model response");
            transcript.finish_turn();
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
                let mut app = App::new();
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
            let mut app = App::new();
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
    fn aggregate_retention_keeps_live_turns_and_exact_target_history() {
        use crate::tui::app::{LiveExecution, Target};

        let mut live = new_live(90, 20);
        let mut app = App::new();
        let selector = Target::from_run("run");
        let invocation = |index: usize| Target::invocation("run", "review", index.to_string());
        let execution = LiveExecution {
            run_id: "run".into(),
            stage: "review".into(),
            stage_type: "exec".into(),
            stage_run_id: "0".into(),
        };
        app.live_executions.insert(execution.key(), execution);
        sync_app_state(&mut live, &app);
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
            transcript.finish_turn();
        });
        compose(&mut live, &app, None).unwrap();
        let states = &live.invocation_states[&selector];
        assert_eq!(states.len(), ENDED_INVOCATIONS_PER_SELECTOR);
        assert_eq!(states[0].0, invocation(5));
    }

    #[test]
    fn receipt_preserves_history_search_and_composer() {
        use crate::daemon_client::Execution;
        use crate::tui::app::ComposerAction;

        for success in [true, false] {
            let mut live = new_live(90, 20);
            let mut app = App::new();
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
            let mut app = App::new();
            app.active_request = true;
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
            select_conversation(&mut live, &mut app, stage);
            app.replace_input("stage draft");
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
            assert!(!app.active_request);
            compose(&mut live, &app, None).unwrap();
            assert!(!dump_buffer(live.backend().buffer()).contains("session_chat correction"));
            let target = app.session_chat_target();
            select_conversation(&mut live, &mut app, target);
            assert!(app.active_request);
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

    #[test]
    fn target_transcripts_isolate_background_updates_across_switches() {
        use crate::tui::app::Target;

        let mut live = new_live(90, 24);
        let mut app = App::new();
        let stage = Target::invocation("pipeline", "review", "original");
        live.submit_prompt("session_chat prompt".into());
        live.replace_response("session_chat response");
        select_conversation(&mut live, &mut app, stage.clone());
        live.submit_prompt("stage prompt".into());
        live.replace_response("stage response");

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
    }

    #[test]
    fn commit_scrollback_shifts_prev_buffer() {
        let mut live = new_live(40, 5); // 3 scrollable rows

        // Paint a frame so prev has content.
        live.draw(|buf| {
            put_line(buf, 0, "visible");
            put_line(buf, 1, "content");
            put_line(buf, 2, "here");
        })
        .unwrap();

        // Commit scrollback — prev should shift.
        let lines: Vec<TuiLine> = vec![plain("header")];
        live.commit_scrollback(&lines, 40).unwrap();

        // The prev buffer was shifted: "visible" -> "content" -> "" (blank)
        // at rows 0, 1, 2 of the scrollable region.
        assert_eq!(live.prev[(0, 0)].symbol(), "c"); // "content" shifted up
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
    fn reserved_rows_excluded_from_scrollback() {
        let mut live = new_live(50, 6); // 4 scrollable rows

        // Frame: put content in scrollable + reserved.
        live.draw(|buf| {
            put_line(buf, 0, "content 0");
            put_line(buf, 1, "content 1");
            put_line(buf, 2, "content 2");
            put_line(buf, 3, "content 3");
            put_line(buf, 4, "> input bar");
            put_line(buf, 5, "info bar");
        })
        .unwrap();

        // Commit overflow.
        let lines: Vec<TuiLine> = vec![plain("content 0")];
        live.commit_scrollback(&lines, 50).unwrap();

        let la_sb = live.scrollback();
        for line in la_sb {
            assert!(
                !line.contains("input bar"),
                "INPUT BAR LEAKED TO SCROLLBACK: {line:?}"
            );
            assert!(
                !line.contains("info bar"),
                "INFO BAR LEAKED TO SCROLLBACK: {line:?}"
            );
        }
    }

    #[test]
    fn live_tool_output_never_reaches_scrollback() {
        let mut live = new_live(40, 8);
        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        for i in 0..10 {
            live.push_transcript_line(format!("transcript line {i}"));
        }
        for i in 0..20 {
            live.push_tool_output_chunk(
                "t1",
                "Bash(command=\"live\")",
                &format!("tool live {i}\n"),
            );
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
    fn shift_buffer_up_moves_rows_and_clears_bottom() {
        let area = Rect::new(0, 0, 3, 4);
        let mut buf = Buffer::empty(area);
        for (y, row) in ["abc", "def", "ghi", "jkl"].iter().enumerate() {
            buf.set_string(0, y as u16, *row, Style::default());
        }

        shift_buffer_up(&mut buf, 3, 1);

        let mut expected = Buffer::empty(area);
        for (y, row) in ["def", "ghi", "   "].iter().enumerate() {
            expected.set_string(0, y as u16, *row, Style::default());
        }
        expected.set_string(0, 3, "jkl", Style::default());
        assert_eq!(buf, expected);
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
        let (mut live_area, app) = chat_test_area(40, 8);
        live_area.submit_prompt("question".to_string());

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
        live_area.push_response("**");
        for i in 0..100 {
            let word = format!("word{i:03}");
            let chunk = format!("{word} ");
            words.push(word);
            answer.push_str(&chunk);
            live_area.push_response(&chunk);
            compose(&mut live_area, &app, None).unwrap();
        }
        assert_words(&live_area, &words, "streamed response before completion");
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
            live_area.push_response(&chunk);
            words.push(word);
            compose(&mut live_area, &app, None).unwrap();
            assert_words(&live_area, &words, "continued streaming");
        }

        words.push("word110".to_string());
        answer.push_str("word110");
        live_area.reconcile_response(&answer);
        compose(&mut live_area, &app, None).unwrap();
        assert_words(&live_area, &words, "authoritative full-text reconciliation");

        live_area.push_reasoning_text("thinking\n");
        live_area.flush_reasoning();
        live_area.set_reasoning_title("clanking · ↑100 · ↓111");
        live_area.finish_turn();
        compose(&mut live_area, &app, None).unwrap();
        assert_words(&live_area, &words, "finished with reasoning stats");

        live_area.submit_prompt("next?".to_string());
        compose(&mut live_area, &app, None).unwrap();
        assert_words(&live_area, &words, "next prompt");
        live_area.push_response("word111");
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
    fn compose_chat_response_visible_after_done() {
        let cols: u16 = 80;
        let rows: u16 = 24;
        let (mut live_area, app) = chat_test_area(cols, rows);

        live_area.push_transcript_line(
            "gremlins tui — type /help for commands — Ctrl+C clears/cancels (repeat within 1s to exit)"
                .to_string(),
        );
        live_area.submit_prompt("hi".to_string());
        live_area.push_reasoning_text("thinking...");
        live_area.flush_reasoning();
        live_area.push_reasoning_text("The user just said hi.");
        live_area.flush_reasoning();
        live_area.push_tool("Done");
        live_area.replace_response("Greeted the user; no task was requested yet.");

        compose(&mut live_area, &app, None).unwrap();

        // In a 24-row terminal, this content should not overflow.
        assert!(live_area.scrollback().is_empty());

        let visible = dump_buffer(live_area.backend().buffer());
        assert!(
            visible.contains("Greeted the user"),
            "Response text should be visible.\nBuffer:\n{visible}"
        );
        assert!(
            visible.contains("▍» hi"),
            "Prompt should be visible.\nBuffer:\n{visible}"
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
        live_area.push_reasoning_text("thinking...");
        live_area.flush_reasoning();
        compose(&mut live_area, &app, None).unwrap();

        live_area.push_reasoning_text("The user just said hi.");
        live_area.flush_reasoning();
        compose(&mut live_area, &app, None).unwrap();

        live_area.push_reasoning_text("I should respond briefly.");
        live_area.flush_reasoning();
        live_area.push_tool("Done");
        compose(&mut live_area, &app, None).unwrap();

        live_area.replace_response("Greeted the user; no task was requested yet.");
        compose(&mut live_area, &app, None).unwrap();

        let visible = dump_buffer(live_area.backend().buffer());
        assert!(
            visible.contains("Greeted the user"),
            "Response should be visible after Done.\nBuffer:\n{visible}"
        );
        assert!(
            visible.contains("▍» hi"),
            "Prompt should be visible.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn compose_renders_prompt_reasoning_tool_response_in_order() {
        let (mut live_area, app) = prompted_chat_test_area();
        live_area.push_reasoning_text("thinking\n");
        live_area.flush_reasoning();
        live_area.push_tool_output_chunk("t1", "Bash(command=\"run\")", "running a tool\n");
        live_area.replace_response("answer");

        compose(&mut live_area, &app, None).unwrap();

        let visible = dump_buffer(live_area.backend().buffer());
        let lines: Vec<&str> = visible.lines().collect();
        let prompt = lines.iter().position(|l| l.contains("▍» hi"));
        let reasoning = lines.iter().position(|l| l.contains("thinking"));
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
                && tool < reasoning
                && reasoning + 1 == input
                && input + 1 == info,
            "a turn must render transcript (prompt → response → tool), then the bottom reasoning band directly above the input bar, then the info bar.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn compose_renders_prompt_reasoning_response_in_order() {
        let (mut live_area, app) = prompted_chat_test_area();
        live_area.push_reasoning_text("thinking\n");
        live_area.flush_reasoning();
        live_area.replace_response("answer");

        compose(&mut live_area, &app, None).unwrap();

        let visible = dump_buffer(live_area.backend().buffer());
        let lines: Vec<&str> = visible.lines().collect();
        let prompt = lines.iter().position(|l| l.contains("▍» hi"));
        let reasoning = lines.iter().position(|l| l.contains("thinking"));
        let response = lines.iter().position(|l| l.contains("answer"));
        assert!(
            prompt.is_some() && reasoning.is_some() && response.is_some(),
            "prompt, reasoning, and response should all be visible.\nBuffer:\n{visible}"
        );
        let (Some(prompt), Some(reasoning), Some(response)) = (prompt, reasoning, response) else {
            unreachable!("checked above");
        };
        let info = lines.iter().position(|l| l.contains("Gremlin:")).unwrap();
        let input = lines.iter().rposition(|l| l.contains("»")).unwrap();
        assert!(
            prompt < response
                && response < reasoning
                && reasoning + 1 == input
                && input + 1 == info,
            "a turn must render prompt → response, then the bottom reasoning band directly above the input bar, then the info bar.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn finish_turn_commits_reasoning_cases() {
        let (mut live_area, app) = prompted_chat_test_area();
        live_area.push_reasoning_text("thinking\n");
        live_area.flush_reasoning();
        live_area.replace_response("answer");
        live_area.finish_turn();

        compose(&mut live_area, &app, None).unwrap();
        let visible = dump_buffer(live_area.backend().buffer());
        let lines: Vec<&str> = visible.lines().collect();
        let prompt = lines.iter().position(|l| l.contains("▍» hi"));
        let header = lines.iter().position(|l| l.contains("◈ clanking"));
        let reasoning = lines.iter().position(|l| l.contains("    thinking"));
        let response = lines.iter().position(|l| l.contains("answer"));
        assert_eq!(
            visible.matches("◈ clanking").count(),
            1,
            "exactly one committed reasoning header should carry clanking.\nBuffer:\n{visible}"
        );
        assert!(
            reasoning.is_none(),
            "reasoning body must not be committed.\nBuffer:\n{visible}"
        );
        let (Some(prompt), Some(header), Some(response)) = (prompt, header, response) else {
            panic!(
                "prompt, clanking header, and response should all be visible.\nBuffer:\n{visible}"
            );
        };
        assert!(
            prompt < response && response < header,
            "committed order must be prompt → response → clanking header.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn done_relabels_finished_reasoning_title_to_clawnked() {
        let (mut live_area, app) = prompted_chat_test_area();
        live_area.push_reasoning_text("thinking\n");
        live_area.flush_reasoning();
        live_area.set_reasoning_title("clanking · turn 2 · ↑100 · ↓50 · ∴30 · cache 40%");
        live_area.replace_response("answer");

        live_area.relabel_reasoning_title();
        live_area.finish_turn();
        compose(&mut live_area, &app, None).unwrap();

        let visible = dump_buffer(live_area.backend().buffer());
        assert!(
            visible.contains("◈ clawnked · turn 2 · ↑100 · ↓50 · ∴30 · cache 40%"),
            "Done should commit the clawnked header with its stats and turn number intact.\nBuffer:\n{visible}"
        );
        assert!(
            !visible.contains("◈ clanking · turn 2"),
            "active clanking label must be replaced on the finished header.\nBuffer:\n{visible}"
        );
        assert_eq!(
            visible.matches("◈ clawnked").count(),
            1,
            "the committed clawnked header should render exactly once.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn reasoning_placeholder_title_gives_way_to_turn_complete_stats() {
        let (mut live_area, mut app) = prompted_chat_test_area();
        app.set_chat_run_id("another-chat".into());
        live_area.push_reasoning_text("thinking\n");
        live_area.flush_reasoning();

        compose(&mut live_area, &app, None).unwrap();
        let visible = dump_buffer(live_area.backend().buffer());
        assert!(
            visible.contains("◈ clanking"),
            "first reasoning chunk should surface the clanking placeholder header.\nBuffer:\n{visible}"
        );
        assert!(
            visible.contains("thinking"),
            "first reasoning body should paint beside the placeholder header.\nBuffer:\n{visible}"
        );
        assert_eq!(
            visible.matches('◈').count(),
            1,
            "the placeholder header should render the reasoning glyph exactly once.\nBuffer:\n{visible}"
        );

        live_area.set_reasoning_title("clanking · turn 1 · ↑100 · ↓50 · ∴30 · cache 40%");
        compose(&mut live_area, &app, None).unwrap();
        let visible = dump_buffer(live_area.backend().buffer());
        assert!(
            visible.contains("◈ clanking · turn 1 · ↑100"),
            "TurnComplete stats should replace the placeholder without losing the turn-number or clanking prefix.\nBuffer:\n{visible}"
        );
        assert_eq!(
            visible.matches('◈').count(),
            1,
            "the stats header should render the reasoning glyph exactly once.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn fresh_reasoning_after_stats_keeps_stats_title() {
        let (mut live_area, mut app) = prompted_chat_test_area();
        app.set_chat_run_id("another-chat".into());
        live_area.push_reasoning_text("first turn thinking\n");
        live_area.flush_reasoning();
        live_area.set_reasoning_title("clanking · turn 1 · ↑100 · ↓50 · ∴30 · cache 40%");
        compose(&mut live_area, &app, None).unwrap();
        let visible = dump_buffer(live_area.backend().buffer());
        assert!(
            visible.contains("clanking · turn 1 · ↑100"),
            "TurnComplete stats should carry the turn-1 header.\nBuffer:\n{visible}"
        );

        // A new agent-loop iteration streams reasoning under the previous
        // turn's stats header. The header stays sticky: the latest completed
        // agent-loop turn's numbers remain visible until the next
        // `TurnComplete` overwrites them.
        live_area.push_reasoning_text("second turn thinking\n");
        live_area.flush_reasoning();
        compose(&mut live_area, &app, None).unwrap();
        let visible = dump_buffer(live_area.backend().buffer());
        assert!(
            visible.contains("clanking · turn 1 · ↑100"),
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
    fn turn_without_reasoning_commits_clanking_stats_header_once() {
        let (mut live_area, app) = prompted_chat_test_area();
        live_area.set_reasoning_title("clanking · turn 1 · ↑10 · ↓5 · ∴3 · cache 40%");
        live_area.replace_response("answer");
        live_area.finish_turn();

        compose(&mut live_area, &app, None).unwrap();
        let visible = dump_buffer(live_area.backend().buffer());
        let lines: Vec<&str> = visible.lines().collect();
        let header = lines.iter().position(|l| l.contains("◈ clanking · turn 1"));
        let response = lines.iter().position(|l| l.contains("answer"));
        assert_eq!(
            visible.matches("◈ clanking · turn 1").count(),
            1,
            "no-body turns should commit exactly one clanking stats header with turn number.\nBuffer:\n{visible}"
        );
        let (Some(header), Some(response)) = (header, response) else {
            panic!(
                "clanking stats header and response should both be visible.\nBuffer:\n{visible}"
            );
        };
        assert!(
            response < header,
            "committed stats header must be the final line of the turn.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn clear_transcript_clears_embedded_reasoning() {
        let (mut live_area, app) = prompted_chat_test_area();
        live_area.push_reasoning_text("thinking\n");
        live_area.flush_reasoning();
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
        live_area.push_reasoning_text("thinking\n");
        live_area.flush_reasoning();
        live_area.replace_response("partial answer");
        live_area.clear_current_turn();

        compose(&mut live_area, &app, None).unwrap();

        let visible = dump_buffer(live_area.backend().buffer());
        assert!(
            !visible.contains("thinking"),
            "reasoning must vanish when the current turn is cancelled.\nBuffer:\n{visible}"
        );
        assert!(
            !visible.contains("▍» hi") && !visible.contains("partial answer"),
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
        for i in 0..6 {
            live_area.push_reasoning_text(&format!("reasoning line {i}\n"));
        }
        live_area.replace_response("answer");

        compose(&mut live_area, &app, None).unwrap();

        let scrollback = live_area.scrollback().join("\n");
        assert!(
            scrollback.contains("completed line") || scrollback.contains("▍» hi"),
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
    fn short_reasoning_band_keeps_newest_lines() {
        let cols: u16 = 80;
        let rows: u16 = 6;
        let (mut live_area, app) = chat_test_area(cols, rows);

        live_area.submit_prompt("hi".to_string());
        // A title header plus more reasoning than the short band can show.
        // The stats title is sticky: streaming the next agent-loop turn's
        // reasoning leaves it in place, so the short-band layout math still
        // has a header row.
        live_area.set_reasoning_title("turn 1 stats");
        for i in 0..6 {
            live_area.push_reasoning_text(&format!("reasoning line {i}\n"));
        }

        compose(&mut live_area, &app, None).unwrap();

        let visible = dump_buffer(live_area.backend().buffer());
        // The reasoning band carries the live header, so with 4
        // transcript rows (1 reserved for the prompt + 3 for the reasoning
        // band) only two body rows remain after the header. The band must
        // still keep the newest reasoning lines, not the head, and later
        // taller frames must not resurrect lines trimmed from this shorter
        // band.
        assert!(
            visible.contains("turn 1 stats"),
            "reasoning header should stay visible in the short band.\nBuffer:\n{visible}"
        );
        for i in 4..6 {
            assert!(
                visible.contains(&format!("reasoning line {i}")),
                "reasoning line {i} should be visible in the short-band tail.\nBuffer:\n{visible}"
            );
        }
        for i in 0..4 {
            assert!(
                !visible.contains(&format!("reasoning line {i}")),
                "reasoning line {i} should be trimmed by the short band.\nBuffer:\n{visible}"
            );
        }
    }

    #[test]
    fn compose_short_viewport_reserves_bars_and_skips_overflow() {
        let cols: u16 = 80;
        let rows: u16 = 2;
        let (mut live_area, app) = chat_test_area(cols, rows);
        live_area.push_transcript_line("some transcript line".to_string());
        live_area.submit_prompt("hi".to_string());
        live_area.replace_response("a response");

        compose(&mut live_area, &app, None).unwrap();

        // With zero content rows, nothing can scroll into the terminal.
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
    }

    #[test]
    fn submit_prompt_clears_live_reasoning_widget() {
        let cols: u16 = 80;
        let rows: u16 = 24;
        let mut live_area = new_live(cols, rows);

        // First turn: reasoning ends WITHOUT a trailing newline, so the
        // final fragment sits in the reasoning widget as a live partial.
        live_area.submit_prompt("first".to_string());
        live_area.push_reasoning_text("thinking without a newline");

        // Submitting the next prompt resets the live region so the prior
        // turn's reasoning never becomes part of the next turn's transcript.
        live_area.submit_prompt("second".to_string());

        let mut app = App::new();
        app.project_name = "gremlins".to_string();
        compose(&mut live_area, &app, None).unwrap();

        let visible = dump_buffer(live_area.backend().buffer());
        assert!(
            !visible.contains("thinking without a newline"),
            "Previous turn reasoning should be cleared on the next prompt.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn submit_prompt_clears_newline_terminated_reasoning() {
        let cols: u16 = 80;
        let rows: u16 = 24;
        let mut live_area = new_live(cols, rows);

        live_area.submit_prompt("first".to_string());
        live_area.push_reasoning_text("thinking with a newline\n");
        live_area.submit_prompt("second".to_string());

        let mut app = App::new();
        app.project_name = "gremlins".to_string();
        compose(&mut live_area, &app, None).unwrap();

        let visible = dump_buffer(live_area.backend().buffer());
        assert!(
            !visible.contains("thinking with a newline"),
            "Previous newline-terminated reasoning should be cleared.\nBuffer:\n{visible}"
        );
    }

    // ── Full-screen view switch tests ────────────────────────────

    #[test]
    fn runs_screen_occludes_chat_and_switches_back() {
        let mut live = new_live(80, 24);
        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        app.active_runs.insert(
            "g1".to_string(),
            ActiveRun {
                status: "running".to_string(),
                stage: "build".to_string(),
                sub_stage: String::new(),
                definition: "def".to_string(),
                project: "gremlins".to_string(),
                usage_revision: None,
                prompt_tokens: None,
                completion_tokens: None,
                reasoning_tokens: None,
                cached_input_tokens: None,
                cache_creation_input_tokens: None,
                turns: None,
                cost_usd: None,
                last_prompt_tokens: None,
                last_cached_input_tokens: None,
                ..Default::default()
            },
        );

        live.push_transcript_line("some transcript line".to_string());
        live.submit_prompt("hi".to_string());
        live.replace_response("a response");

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
    fn watch_pane_shows_followed_stream_and_status() {
        let (mut live, mut app) = setup_watch_test(80, 20, "running");

        live.push_transcript_line("chat seed line".to_string());
        activate_watch_test(&mut live, &mut app);

        live.push_watch_line("log one".to_string());
        live.push_watch_line("log two".to_string());

        compose(&mut live, &app, None).unwrap();

        let visible = dump_buffer(live.backend().buffer());
        assert!(
            visible.contains("following: g1"),
            "Watch pane should render its header.\nBuffer:\n{visible}"
        );
        assert!(
            visible.contains("running") && visible.contains("build"),
            "Watch pane should render live status and stage.\nBuffer:\n{visible}"
        );
        assert!(
            visible.contains("log two"),
            "Watch pane should show the newest log line.\nBuffer:\n{visible}"
        );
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
        assert!(
            !visible.contains("following: g1"),
            "Watch pane text must not survive the switch back to chat.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn watch_pane_rendered_stream_cases() {
        use gremlins::events::EventKind;

        let cases = [
            (
                "keeps_tail_and_marks_finished_run",
                80,
                20,
                "failed",
                vec!["final terminal line".to_string()],
                vec!["final terminal line", "stream finished"],
                vec![],
                None,
            ),
            (
                "tail_accounts_for_wrapped_lines",
                40,
                10,
                "running",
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
                "running",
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
                        output: "final output\nsecond line".into(),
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
                "running",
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
                "running",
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
                "running",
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

        for (name, cols, rows, status, input, present, absent, max_gap) in cases {
            let (mut live, mut app) = setup_watch_test(cols, rows, status);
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
        let mut app = App::new();
        app.project_name = "gremlins".to_string();
        app.active_runs.insert(
            "g1".to_string(),
            ActiveRun {
                status: status.to_string(),
                stage: "build".to_string(),
                sub_stage: String::new(),
                definition: "def".to_string(),
                project: "gremlins".to_string(),
                usage_revision: None,
                prompt_tokens: None,
                completion_tokens: None,
                reasoning_tokens: None,
                cached_input_tokens: None,
                cache_creation_input_tokens: None,
                turns: None,
                cost_usd: None,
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
    fn empty_watch_table_renders_empty_state() {
        let mut live = new_live(40, 8);
        let mut app = App::new();
        app.chat_run_id = None;

        app.screen = Screen::Runs;
        live.show_runs();
        compose(&mut live, &app, None).unwrap();

        let visible = dump_buffer(live.backend().buffer());
        assert!(
            visible.contains("no gremlins"),
            "A watch table with no runs at all should render an empty state.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn reserved_session_chat_renders_before_registration_without_duplicate_rows() {
        let mut live = new_live(160, 20);
        let mut app = App::new();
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
    fn watch_invocations_render_in_selection_order_with_full_identity() {
        use crate::tui::app::LiveExecution;

        let mut live = new_live(160, 20);
        let mut app = App::new();
        app.chat_run_id = None;
        app.active_runs
            .insert("runner".into(), ActiveRun::new("running"));
        app.active_runs
            .insert("finished".into(), ActiveRun::new("done"));
        for (key, stage, kind, id) in [
            (
                "inv-a",
                "build",
                "agent",
                "full-invocation-shared-prefix-0001",
            ),
            (
                "inv-b",
                "build",
                "agent",
                "full-invocation-shared-prefix-0002",
            ),
            ("inv-c", "test", "exec", "full-invocation-test-0003"),
        ] {
            app.live_executions.insert(
                key.into(),
                LiveExecution {
                    run_id: "runner".into(),
                    stage: stage.into(),
                    stage_type: kind.into(),
                    stage_run_id: id.into(),
                },
            );
        }
        app.live_executions.insert(
            "orphan".into(),
            LiveExecution {
                run_id: "missing-parent".into(),
                stage: "orphan-stage".into(),
                stage_type: "exec".into(),
                stage_run_id: "orphan-exact-id".into(),
            },
        );
        app.screen = Screen::Runs;
        live.show_runs();
        compose(&mut live, &app, None).unwrap();
        let visible = dump_buffer(live.backend().buffer());
        let mut last = 0;
        for key in app.watch_ids() {
            let needle = app
                .live_executions
                .get(&key)
                .map(|execution| execution.stage_run_id.as_str())
                .unwrap_or(&key);
            let offset = visible[last..]
                .find(needle)
                .unwrap_or_else(|| panic!("missing or out-of-order {needle}:\n{visible}"));
            last += offset + needle.len();
        }
        assert!(visible.contains("build [agent]"));
        assert!(visible.contains("test [exec]"));
        assert!(visible.contains("1 running · 2 total"));
        assert!(visible.contains(motif::glyph::DONE), "{visible}");

        app.watch_selection = Some("inv-b".into());
        let mut live = new_live(160, 6);
        live.show_runs();
        compose(&mut live, &app, None).unwrap();
        let visible = dump_buffer(live.backend().buffer());
        assert!(
            visible.contains("▶   ↳ build [agent] full-invocation-shared-prefix-0002"),
            "{visible}"
        );

        app.live_executions.remove("inv-b");
        app.ensure_watch_selection();
        compose(&mut live, &app, None).unwrap();
        let visible = dump_buffer(live.backend().buffer());
        assert!(!visible.contains("full-invocation-shared-prefix-0002"));
    }

    #[test]
    fn watch_table_cumulative_metrics_align_wide_narrow_and_restored() {
        use unicode_width::UnicodeWidthStr;

        let mut app = App::new();
        app.chat_run_id = None;
        let stage = "構築🦀e\u{301}長いステージ".repeat(3);
        for (id, started_at, prompt, cached, output, reasoning, turns, cost) in [
            ("g1", "2025-01-01T12:13:26Z", 1_000, 260, 36, 5, 4, 0.25),
            (
                "g2",
                "2025-01-01T12:02:55Z",
                90_000,
                90_000,
                7,
                123,
                12,
                12.5,
            ),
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
            run.cost_usd = Some(cost);
            // Neither cache creation nor last-turn usage belongs in listing cells.
            run.cache_creation_input_tokens = Some(987_654);
            run.last_prompt_tokens = Some(100);
            run.last_cached_input_tokens = Some(75);
            app.active_runs.insert(id.into(), run);
        }
        app.watch_selection = Some("g1".into());
        let mut ctx = render_context(&app, "0");
        ctx.now = "2025-01-01T12:15:00Z".parse().unwrap();
        ctx.watch_ids = ["g1", "g2"].map(String::from).to_vec();
        ctx.watch_selection = Some("g1");
        let view = RunsView::new();
        let expected = [
            ["740", "36", "5", "26%", "1k", "4", "$0.2500"],
            ["0", "7", "123", "100%", "90k", "12", "$12.5000"],
        ];
        let mut wide = None;
        // Duration survives after usage is dropped, but yields to identity minima.
        for (width, metric_count, show_duration) in [
            (240, 7, true),
            (42, 3, true),
            (28, 0, true),
            (27, 0, false),
            (240, 7, true),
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
                    text.push_str(symbol);
                    x += UnicodeWidthStr::width(symbol).max(1) as u16;
                }
                text.trim_end().to_owned()
            };
            let header = if width == 4 { String::new() } else { row(1) };
            let first = (0..area.height)
                .find(|&y| row(y).contains("g1"))
                .expect("first run remains visible");
            if metric_count > 0 {
                assert_eq!(first, 3);
                for y in [first, first + 1] {
                    assert_eq!(buf[(6, y)].symbol(), motif::glyph::RUNNING);
                    assert_eq!(buf[(5, y)].symbol(), " ");
                    assert_eq!(buf[(7, y)].symbol(), " ");
                }
                assert_eq!(buf[(6, first + 1)].fg, DEFAULT_THEME.sunburst);
                assert_eq!(buf[(2, first + 1)].fg, DEFAULT_THEME.text);
                assert_eq!(buf[(9, first + 1)].fg, DEFAULT_THEME.text);
                for x in [0, 2, 6, 9] {
                    assert_eq!(buf[(x, first)].fg, DEFAULT_THEME.midnight);
                    assert_eq!(buf[(x, first)].bg, DEFAULT_THEME.cursor);
                    assert!(buf[(x, first)].modifier.contains(Modifier::BOLD));
                }
            }
            let rows = [row(first), row(first + 1)];
            assert!(rows[0].starts_with("▶ "), "{rows:?}");
            assert!(rows[0].contains("g1"), "{rows:?}");
            assert!(rows[1].contains("g2"), "{rows:?}");
            assert_eq!(view.viewport.borrow().heights, [1, 1]);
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
                    assert_eq!(text, if text == &rows[0] { "▶ g1" } else { "  g2" });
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
    fn screen_mutation_methods_feed_views() {
        let mut live = new_live(80, 24);

        // Inline watch stream pane.
        live.show_runs();
        live.push_watch_line("watch line one".to_string());
        live.push_watch_line("watch line two".to_string());
        live.clear_watch_stream();

        assert!(live
            .runs_view_mut()
            .unwrap()
            .stream_pane
            .stream_lines
            .is_empty());
    }

    #[test]
    fn short_viewport_with_screen_does_not_panic() {
        let mut live = new_live(80, 2);
        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        app.screen = Screen::Runs;
        live.show_runs();

        compose(&mut live, &app, None).unwrap();

        let visible = dump_buffer(live.backend().buffer());
        assert!(
            !visible.is_empty(),
            "A full-screen view should render even on a 2-row viewport.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn full_screen_views_never_commit_to_scrollback() {
        let mut live = new_live(80, 8);
        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        live.push_transcript_line("some transcript line".to_string());
        live.submit_prompt("hi".to_string());
        live.replace_response("a response");

        app.screen = Screen::Runs;
        live.show_runs();
        compose(&mut live, &app, None).unwrap();

        assert!(
            live.scrollback().is_empty(),
            "Full-screen views must never commit chat scrollback.\nScrollback:\n{:?}",
            live.scrollback()
        );
    }

    #[test]
    fn finish_response_cases() {
        for (case, streamed, response, summary, expected) in [
            (
                "appends_distinct_summary_once",
                Some("streamed response"),
                "streamed response",
                "answered the question",
                "streamed response\n\nanswered the question",
            ),
            (
                "fallback_does_not_duplicate_summary",
                None,
                "did the thing",
                "did the thing",
                "did the thing",
            ),
            (
                "ignores_empty_summary",
                Some("streamed response"),
                "streamed response",
                "",
                "streamed response",
            ),
        ] {
            let mut live = new_live(80, 24);
            if let Some(streamed) = streamed {
                live.push_response(streamed);
            }

            // Without streamed text, the summary becomes the response body
            // and must not be appended a second time.
            live.finish_response(response, summary);

            assert_eq!(live.response_text(), expected, "{case}");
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
        for i in 0..8 {
            live_area.push_reasoning_text(&format!("reasoning line {i}\n"));
        }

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
        for i in 0..10 {
            live_area.push_reasoning_text(&format!("reasoning line {i}\n"));
        }
        for i in 0..10 {
            live_area.push_tool(&format!("tool-{i}"));
        }
        let body: String = (0..20)
            .map(|i| format!("response line {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        live_area.replace_response(&body);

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
    fn tool_lines_survive_turn_and_overflow_with_transcript() {
        let cols: u16 = 80;
        let rows: u16 = 8;
        let (mut live_area, app) = chat_test_area(cols, rows);

        live_area.submit_prompt("hi".to_string());
        for i in 0..12 {
            live_area.push_tool(&format!("tool-{i}"));
        }
        live_area.replace_response("answer");
        live_area.finish_turn();

        compose(&mut live_area, &app, None).unwrap();

        // Tool lines persist as transcript content and are visible or in
        // scrollback, between the prompt and the response.
        let visible = dump_buffer(live_area.backend().buffer());
        let sb = live_area.scrollback().join("\n");
        let combined = format!("{sb}\n{visible}");
        for i in 0..12 {
            assert!(
                combined.contains(&format!("tool-{i}")),
                "tool line {i} must survive as transcript content.\nCombined:\n{combined}"
            );
        }
        assert!(
            combined.contains("answer"),
            "response must survive.\nCombined:\n{combined}"
        );
    }

    #[test]
    fn empty_reasoning_leaves_no_blank_gap() {
        let cols: u16 = 80;
        let rows: u16 = 6;
        let (mut live_area, app) = chat_test_area(cols, rows);

        live_area.submit_prompt("hi".to_string());
        live_area.replace_response("answer");

        compose(&mut live_area, &app, None).unwrap();

        let visible = dump_buffer(live_area.backend().buffer());
        // The transcript content sits directly above the input/info bars with
        // no rows consumed by the empty reasoning widget.
        assert!(visible.contains("▍» hi"));
        assert!(visible.contains("answer"));
        let lines: Vec<&str> = visible.lines().collect();
        let prompt_idx = lines
            .iter()
            .position(|l| l.contains("▍» hi"))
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

    #[test]
    fn finish_turn_commits_tall_response_to_scrollback() {
        let cols: u16 = 40;
        let rows: u16 = 8;
        let (mut live_area, app) = chat_test_area(cols, rows);

        live_area.push_transcript_line("banner".to_string());
        live_area.submit_prompt("hi".to_string());
        live_area.push_reasoning_text("thinking...");
        live_area.flush_reasoning();
        live_area.push_tool("Done");
        live_area.push_tool("grep");

        // A response far taller than the viewport.
        let body: String = (0..40)
            .map(|i| format!("response line {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        live_area.replace_response(&body);
        live_area.finish_response(&body, "final summary line");

        // Turn end: commit the transcript response. Tool lines are now part
        // of the transcript FIFO and overflow with it.
        live_area.finish_turn();
        live_area.push_transcript_line("42 tokens".to_string());

        compose(&mut live_area, &app, None).unwrap();

        // The tail (including the summary) must be present in the rendered
        // frame or the scrollback log, not dropped.
        let visible = dump_buffer(live_area.backend().buffer());
        let sb = live_area.scrollback().join("\n");
        let combined = format!("{sb}\n{visible}");
        assert!(
            combined.contains("final summary line"),
            "summary should not be dropped.\nCombined:\n{combined}"
        );

        // Tool lines persist as transcript content in scrollback.
        assert!(
            combined.contains("Done") && combined.contains("grep"),
            "tool lines should survive as transcript content.\nCombined:\n{combined}"
        );
        // The reasoning title commits at turn end after the response; the
        // body is display-only and cleared.
        assert!(
            !combined.contains("    thinking..."),
            "reasoning body must be cleared, not committed.\nCombined:\n{combined}"
        );
        let prompt = combined.find("▍» hi").expect("prompt present");
        let tool = combined.find("◇ Done").expect("tool present");
        let summary = combined
            .find("final summary line")
            .expect("summary present");
        let title = combined
            .find("◈ clanking")
            .expect("reasoning title present");
        let tokens = combined
            .find("42 tokens")
            .expect("post-turn system line present");
        assert!(
            prompt < tool && tool < summary && summary < title && title < tokens,
            "committed order must be prompt → tools → response → reasoning title.\nCombined:\n{combined}"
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

    #[test]
    fn watch_stream_identity_comes_only_from_record_corr_id() {
        let mut frame = test_stream_record(serde_json::json!({
            "type": "stream_chunk", "text": "hello"
        }));
        frame["corr_id"] = serde_json::json!("r:A:s:impl:k:2.a3f1:x:inv:q:t1:y:agent");
        assert!(gremlins::log_record::LogRecord::from_value(&frame).is_ok());
        assert_eq!(
            stream_invocation(&frame),
            Some(("A".into(), "impl".into(), "inv".into()))
        );
        let mut view = RunsView::new();
        view.push_stream_line(frame.to_string());
        assert_eq!(view.stream_pane.stream_lines[0].kind, StreamKind::Text);
        frame["corr_id"] = serde_json::json!("r:B");
        assert!(stream_invocation(&frame).is_none());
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
    fn bare_daemon_payloads_leave_stream_state_unchanged_but_envelopes_are_accepted() {
        for kind in [
            "stream_chunk",
            "reasoning_chunk",
            "exec_output",
            "tool_output_chunk",
            "tool_result",
            "turn_complete",
            "done",
            "stream_reset",
            "stage_boundary",
        ] {
            let mut view = RunsView::new();
            push_invocation_stream(&mut view, "a", "stream_chunk", "A");
            push_invocation_stream(&mut view, "b", "stream_chunk", "B");
            push_invocation_stream(&mut view, "a", "stream_chunk", " continued");
            let lines = view.stream_pane.stream_lines.clone();
            let tail_kind = view.stream_pane.stream_tail_kind;
            let tail_open = view.stream_pane.stream_tail_open;
            let agent_text = view.stream_pane.streamed_agent_text.clone();
            let invocation = view.stream_pane.stream_invocation.clone();
            let invocation_text = view.stream_pane.invocation_agent_text.clone();
            let payload = serde_json::json!({
                "type": kind, "text": "new output", "summary": "finished",
                "id": "t1", "name": "Bash", "call": "Bash(echo)", "output": "tool output",
                "is_stderr": false, "tool_calls": [],
                "turn": 1, "stage_run_id": "1", "stage": "implement", "stage_type": "agent", "active": true,
                "ts": "now", "seq": 1,
                "corr_id": "r:run:s:agent:k:2.a3f1:x:b:y:agent"
            });

            view.push_stream_line(payload.to_string());
            assert_eq!(view.stream_pane.stream_lines, lines, "{kind}: buffer");
            assert_eq!(
                view.stream_pane.stream_tail_kind, tail_kind,
                "{kind}: tail kind"
            );
            assert_eq!(
                view.stream_pane.stream_tail_open, tail_open,
                "{kind}: tail open"
            );
            assert_eq!(
                view.stream_pane.streamed_agent_text, agent_text,
                "{kind}: accumulated text"
            );
            assert_eq!(
                view.stream_pane.stream_invocation, invocation,
                "{kind}: identity"
            );
            assert_eq!(
                view.stream_pane.invocation_agent_text, invocation_text,
                "{kind}: siblings"
            );

            view.push_stream_line(test_stream_record(payload).to_string());
            assert!(
                view.stream_pane.stream_lines.len() > lines.len(),
                "{kind}: envelope accepted"
            );
            assert_eq!(
                view.stream_pane.stream_invocation,
                Some(("run".into(), "agent".into(), "b".into())),
                "{kind}: envelope identity"
            );
            match kind {
                "stream_chunk" => assert_eq!(view.stream_pane.streamed_agent_text, "Bnew output"),
                "stream_reset" => assert!(view.stream_pane.streamed_agent_text.is_empty()),
                "done" => {
                    assert_eq!(view.stream_pane.streamed_agent_text, "B");
                    assert!(!stream_texts(&view).contains(&"new output".to_string()));
                    assert!(view
                        .stream_pane
                        .stream_lines
                        .iter()
                        .any(|line| line.text == "── summary: finished"));
                    assert_eq!(
                        view.stream_pane.stream_lines.back().unwrap().text,
                        "── done"
                    );
                }
                _ => assert_eq!(view.stream_pane.streamed_agent_text, "B"),
            }
        }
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
            serde_json::json!({"type": "tool_result", "id": "t1", "name": "Bash", "output": "missing call"}),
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
            view.watch_execution = Some(LiveExecution {
                run_id: "run".into(),
                stage: "agent".into(),
                stage_type: "agent".into(),
                stage_run_id: "a".into(),
            });
            let lines = view.stream_pane.stream_lines.clone();
            let tail_kind = view.stream_pane.stream_tail_kind;
            let tail_open = view.stream_pane.stream_tail_open;
            let agent_text = view.stream_pane.streamed_agent_text.clone();
            let invocation = view.stream_pane.stream_invocation.clone();
            let siblings = view.stream_pane.invocation_agent_text.clone();
            let pending = view.watch_pending;
            let execution = view.watch_execution.clone();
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
            assert_eq!(view.watch_execution, execution, "{record}: execution");
        }
    }

    #[test]
    fn stage_less_invocations_keep_sibling_reconciliation_and_resets_isolated() {
        let mut view = RunsView::new();
        let identity = |invocation: &str| Some(("run".into(), String::new(), invocation.into()));
        let push = |view: &mut RunsView, invocation: &str, kind: &str, text: &str| {
            let mut record = test_stream_record(serde_json::json!({
                "type": kind, "text": text, "summary": ""
            }));
            record["corr_id"] = serde_json::json!(format!("r:run:x:{invocation}:y:agent"));
            assert!(gremlins::log_record::LogRecord::from_value(&record).is_ok());
            assert_eq!(stream_invocation(&record), identity(invocation));
            view.push_stream_line(record.to_string());
            assert_eq!(view.stream_pane.stream_invocation, identity(invocation));
        };
        push(&mut view, "a", "stream_chunk", "A1");
        push(&mut view, "b", "stream_chunk", "B1");
        push(&mut view, "a", "stream_chunk", "A2");
        push(&mut view, "a", "stream_chunk", "A3");
        push(&mut view, "b", "stream_chunk", "B2");
        assert_eq!(stream_texts(&view), vec!["A1", "B1", "A2A3", "B2"]);
        push(&mut view, "a", "done", "A1A2A3");
        assert_eq!(view.stream_pane.streamed_agent_text, "A1A2A3");
        push(&mut view, "b", "stream_reset", "");
        assert!(view.stream_pane.streamed_agent_text.is_empty());
        assert_eq!(
            view.stream_pane
                .invocation_agent_text
                .get(&identity("a"))
                .map(String::as_str),
            Some("A1A2A3")
        );
        push(&mut view, "a", "done", "A1A2A3");
        push(&mut view, "b", "done", "B fresh");
        assert_eq!(
            stream_texts(&view),
            vec!["A1", "B1", "A2A3", "B2", "B fresh"]
        );
        assert_eq!(view.stream_pane.streamed_agent_text, "B fresh");
        push(&mut view, "a", "stream_reset", "");
        assert!(view.stream_pane.streamed_agent_text.is_empty());
        push(&mut view, "b", "done", "B fresh");
        push(&mut view, "a", "done", "A fresh");
        assert_eq!(
            stream_texts(&view),
            vec!["A1", "B1", "A2A3", "B2", "B fresh", "A fresh"]
        );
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
    fn push_stream_line_stream_reset_clears_accumulated_agent_text() {
        let mut v = RunsView::new();
        v.push_stream_line(
            test_stream_record(serde_json::json!({"type":"stream_chunk","text":"some agent text"}))
                .to_string(),
        );
        assert_eq!(v.stream_pane.streamed_agent_text, "some agent text");

        v.push_stream_line(
            test_stream_record(serde_json::json!({"type":"stream_reset"})).to_string(),
        );
        assert_eq!(v.stream_pane.streamed_agent_text, "");

        // The stream_reset line itself is retained in the buffer.
        assert!(v
            .stream_pane
            .stream_lines
            .iter()
            .any(|l| l.text.contains("stream_reset")));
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
    fn push_stream_line_non_json_passthrough() {
        let mut v = RunsView::new();
        v.push_stream_line("not json at all".to_string());
        assert_eq!(v.stream_pane.stream_lines.len(), 1);
        assert_eq!(v.stream_pane.stream_lines[0].text, "not json at all");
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
                serde_json::json!({"type":"tool_result","id":"t1","name":"Bash","call":"Bash(echo)","output":"result"}),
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
            view.push_stream_line(value.to_string());
            assert!(
                view.stream_pane.stream_lines.is_empty(),
                "{case}: bare payload"
            );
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

    #[test]
    fn classify_unknown_type_ignores_kind_field() {
        let v = serde_json::json!({
            "type": "something_new",
            "kind": "custom",
        });
        assert!(matches!(StreamFrame::classify(&v), StreamFrame::Other));
    }

    #[test]
    fn classify_non_json_object_returns_none() {
        let v = serde_json::json!("just a string");
        assert!(matches!(StreamFrame::classify(&v), StreamFrame::Other));
    }
    fn identity_draft(app: &mut App, text: &str, cursor: usize) {
        app.replace_input(text);
        app.input_cursor = cursor;
    }
}
