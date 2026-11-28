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

use crate::tui::app::App;
use crate::tui::buffer::{line_wrapped_height, wrapped_height};
use crate::tui::motif;
use crate::tui::theme::DEFAULT_THEME;
use crate::tui::widgets::{
    layout_widgets, render_wrapped_tail, ConversationIdentity, HistorySearchRender, InfoBarWidget,
    InputBarWidget, LiveAreaWidget, RenderContext, StreamingWidget, TranscriptWidget,
};
use crate::tui::{REASONING_COMPLETED_TITLE, REASONING_PLACEHOLDER_TITLE};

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
/// [`ScreenView`]. [`LiveArea::compose`] takes the scene out temporarily,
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
pub(crate) struct RenderTargetState {
    transcript: TranscriptWidget,
    reasoning: StreamingWidget,
    active_request: bool,
    chat_model: Option<String>,
}

impl RenderTargetState {
    pub(crate) fn new() -> Self {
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
    target_states: std::collections::HashMap<crate::tui::app::Target, RenderTargetState>,
    /// The target whose widgets are currently loaded into `scene`.
    active_target: Option<crate::tui::app::Target>,
    /// Aggregate selectors own independent invocation widgets, in first-seen order.
    invocation_states: std::collections::HashMap<
        crate::tui::app::Target,
        Vec<(crate::tui::app::Target, RenderTargetState)>,
    >,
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
                    if trimmed.len() > 40 {
                        format!("{}|{}c", preview, trimmed.len())
                    } else {
                        format!("{}|{}c", preview, trimmed.len())
                    }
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

    /// Compose and paint the active screen.
    ///
    /// Chat composes the three chat widgets (transcript, input, info) with
    /// terminal-scrollback overflow. Any other [`Screen`] composes just the
    /// full-screen view body; chat widgets are occluded and no overflow is
    /// committed.
    pub fn compose(&mut self, app: &App) -> io::Result<()> {
        self.active_target
            .get_or_insert_with(|| app.selected_target.clone());
        self.prune_invocation_states(app);
        let chat = app.screen.is_chat();

        // When returning from a full-screen view, clear the visible frame
        // first. Chat widgets paint only their own sub-rects, so any gaps
        // left unpainted would otherwise retain runs text.
        if chat && !self.last_screen_was_chat {
            self.clear_visible()?;
        }
        self.last_screen_was_chat = chat;

        // Take the typed scene out temporarily so the concrete fields can be
        // erased into `&mut dyn LiveAreaWidget` without borrowing through
        // `self`, then put it back once the frame is finished.
        let mut scene = std::mem::take(&mut self.scene);
        let result = if chat {
            self.compose_chat(&mut scene, app)
        } else {
            self.compose_screen_view(&mut scene, app)
        };
        self.scene = scene;
        result
    }

    fn prune_invocation_states(&mut self, app: &App) {
        if self
            .invocation_states
            .values()
            .all(|states| states.len() <= ENDED_INVOCATIONS_PER_SELECTOR)
        {
            return;
        }
        let live: std::collections::HashSet<_> = app
            .live_executions
            .values()
            .map(|execution| execution.target())
            .collect();
        for states in self.invocation_states.values_mut() {
            let protected = |target: &crate::tui::app::Target, state: &RenderTargetState| {
                live.contains(target) || state.transcript.has_current_turn()
            };
            let ended = states
                .iter()
                .filter(|(target, state)| !protected(target, state))
                .count();
            let mut excess = ended.saturating_sub(ENDED_INVOCATIONS_PER_SELECTOR);
            // Drop oldest aggregate history only; exact target state and drafts
            // are independent and must remain available when revisiting a target.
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

    fn render_context<'a>(&self, app: &'a App, gremlin_count: &'a str) -> RenderContext<'a> {
        let (run_id, stage, stage_run_id) = match &app.selected_target {
            crate::tui::app::Target::Run { run_id } => (run_id, None, None),
            crate::tui::app::Target::Invocation {
                run_id,
                stage,
                stage_run_id,
            } => (run_id, Some(stage.clone()), Some(stage_run_id.clone())),
        };
        let definition = if app.chat_run_id.as_ref() == Some(run_id) {
            Some("chat".to_string())
        } else {
            app.active_runs
                .get(run_id)
                .map(|run| run.definition.clone())
        };
        RenderContext {
            input: app.input.text(),
            cursor: app.input_cursor,
            following_log: app.following_log.as_deref(),
            gremlin_count,
            project_name: app.project_name_str(),
            chat_model: app.chat_model.as_deref(),
            identity: ConversationIdentity {
                run_id: run_id.clone(),
                definition,
                stage,
                stage_run_id,
            },
            watch_screen: !app.screen.is_chat(),
            target_is_session_chat: app.is_session_chat(&app.selected_target),
            chat_run_id: app.chat_run_id.as_deref(),
            conversation_status: app.conversation_status(&app.selected_target),
            active_runs: &app.active_runs,
            watch_selection: app.watch_selection.as_deref(),
            watch_following: app.watch_following.as_deref(),
            watch_follow_error: app.watch_follow_error.as_deref(),
            completion_preview: app.completion_preview_suffix(),
            history_search: app
                .history_search
                .as_ref()
                .map(|search| HistorySearchRender {
                    failed: search.is_failed(),
                    match_text: app.search_match_text(),
                }),
        }
    }

    /// Compose the ordered chat stack: transcript, reasoning, input bar,
    /// info bar. The transcript absorbs leftover rows; the reasoning band is
    /// fixed-height and collapses to zero when idle, pinning it directly
    /// above the input and info bars.
    fn compose_chat(&mut self, scene: &mut Scene, app: &App) -> io::Result<()> {
        let gremlin_count = app.gremlin_count_str();
        let ctx = self.render_context(app, &gremlin_count);
        let width = self.cols;
        let mut invocations = self
            .invocation_states
            .remove(self.active_target.as_ref().expect("bound during compose"))
            .unwrap_or_default();
        let mut widgets: Vec<&mut dyn LiveAreaWidget> =
            vec![&mut scene.transcript, &mut scene.reasoning];
        for (_, state) in &mut invocations {
            widgets.push(&mut state.transcript);
            widgets.push(&mut state.reasoning);
        }
        widgets.push(&mut scene.input_bar);
        widgets.push(&mut scene.info_bar);
        let layout = layout_widgets(widgets.as_mut_slice(), width, self.rows, &ctx);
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
            &ctx,
            true,
        );
        self.invocation_states.insert(
            self.active_target.clone().expect("bound during compose"),
            invocations,
        );
        result
    }

    /// Compose the active full-screen view body. The chat scene is occluded
    /// and no overflow is committed.
    fn compose_screen_view(&mut self, scene: &mut Scene, app: &App) -> io::Result<()> {
        if let Some(ScreenView::Runs(view)) = scene.screen_view.as_mut() {
            view.snapshot_watch_rows(app);
        }
        let gremlin_count = app.gremlin_count_str();
        let ctx = self.render_context(app, &gremlin_count);
        let width = self.cols;
        // The `ScreenView` invariant is maintained by the paired
        // `app.show_*` / `live_area.show_*` calls in `mod.rs`. If those ever
        // desync, fall back to composing chat instead of panicking in raw
        // mode (a missed pairing in a future edit must not take the
        // terminal down).
        let widget: &mut dyn LiveAreaWidget = match scene.screen_view.as_mut() {
            Some(view) => match view {
                ScreenView::Runs(w) => w,
            },
            None => {
                log::warn!("compose_screen_view without an active screen view; composing chat");
                return self.compose_chat(scene, app);
            }
        };
        let mut widgets: [&mut dyn LiveAreaWidget; 2] = [widget, &mut scene.info_bar];
        let layout = layout_widgets(&mut widgets, width, self.rows, &ctx);
        self.reserved_rows = layout.heights.last().copied().unwrap_or(0);
        self.finish_compose(&mut widgets, &layout.heights, layout.overflow, &ctx, false)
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

    /// Park the current composer and widgets together before restoring the destination.
    pub fn select_conversation(&mut self, app: &mut App, target: crate::tui::app::Target) {
        if app.selected_target != target {
            app.clear_completion();
            app.history_cursor = None;
            self.sync_app_state(app);
            self.switch_target(target.clone());
            app.select_composer(target);
            self.copy_app_state_to(app);
            self.reset_input_scroll();
        }
    }

    /// Rename a conversation without selecting it or resetting its live widgets.
    pub fn migrate_target(&mut self, old: &crate::tui::app::Target, new: crate::tui::app::Target) {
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
    /// App-level state via [`sync_app_state`] before calling this method and
    /// for restoring via [`copy_app_state_to`] afterwards.
    pub fn switch_target(&mut self, new_target: crate::tui::app::Target) {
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
    pub fn set_target_active_request(&mut self, target: &crate::tui::app::Target, active: bool) {
        self.target_states
            .entry(target.clone())
            .or_default()
            .active_request = active;
    }

    /// Store a model reply for restoration when `target` is selected.
    pub fn set_target_chat_model(
        &mut self,
        target: &crate::tui::app::Target,
        model: Option<String>,
    ) {
        self.target_states
            .entry(target.clone())
            .or_default()
            .chat_model = model;
    }

    /// Render a receipt without changing composer state or input scroll.
    pub fn show_receipt(&mut self, app: &App, receipt: crate::tui::app::Receipt) {
        self.active_target
            .get_or_insert_with(|| app.selected_target.clone());
        let message = match receipt.result {
            // The session chat's owner stream does not forward operator-message events.
            Ok(()) if app.is_session_chat(&receipt.target) => {
                format!("correction delivered: {}", receipt.text)
            }
            // Bus operator-message events remain authoritative for the message body.
            Ok(()) => "correction delivered".to_owned(),
            Err(reason) => format!("correction: {}\n{reason}", receipt.text),
        };
        self.with_target_transcript(&receipt.target, |transcript, _| {
            transcript.push_transcript_block(message.lines().map(str::to_owned).collect());
        });
    }

    pub fn clear_target_input(&mut self, target: &crate::tui::app::Target, app: &mut App) {
        app.clear_composer(target);
        if self.active_target.as_ref() == Some(target) {
            self.reset_input_scroll();
        }
    }

    /// Sync App-level per-target state into the current target's stored state.
    ///
    /// Called before switching away from a target so the next time it's selected
    /// the displayed turn status is preserved.
    pub fn sync_app_state(&mut self, app: &App) {
        let target = self
            .active_target
            .get_or_insert_with(|| app.selected_target.clone());
        let state = self.target_states.entry(target.clone()).or_default();

        state.active_request = app.active_request;
        state.chat_model = app.chat_model.clone();
    }

    /// Copy the current target's stored state into App-level fields.
    ///
    /// Called after switching to a new target so the event loop and render
    /// context operate on the correct transcript, draft, and status.
    pub fn copy_app_state_to(&self, app: &mut App) {
        if let Some(state) = self
            .active_target
            .as_ref()
            .and_then(|target| self.target_states.get(target))
        {
            app.active_request = state.active_request;
            app.chat_model = state.chat_model.clone();
        }
    }

    /// Run `f` against the transcript and reasoning widgets of `target`.
    ///
    /// When `target` is the active target the scene is used directly.
    /// Otherwise the target's stored widgets are temporarily swapped in,
    /// mutated, and swapped back — the visible scene is never touched.
    pub fn with_target_transcript(
        &mut self,
        target: &crate::tui::app::Target,
        f: impl FnOnce(&mut TranscriptWidget, &mut StreamingWidget),
    ) {
        if self
            .active_target
            .as_ref()
            .is_none_or(|active| active == target)
        {
            f(&mut self.scene.transcript, &mut self.scene.reasoning);
        } else {
            let entry = self.target_states.entry(target.clone()).or_default();
            f(&mut entry.transcript, &mut entry.reasoning);
        }
    }

    /// Aggregate views reconcile each invocation independently, including tool IDs,
    /// response completion, reasoning, and resets.
    pub fn with_invocation_transcript(
        &mut self,
        target: &crate::tui::app::Target,
        invocation: &crate::tui::app::Target,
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
    pub fn target_has_current_turn(&self, target: &crate::tui::app::Target) -> bool {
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

    /// Push live progress from a running Task tool into a transcript slot
    /// keyed by the parent tool-call id.
    #[allow(dead_code)]
    #[allow(clippy::too_many_arguments)]
    pub fn push_task_progress(
        &mut self,
        parent_id: &str,
        kind: &str,
        call: &str,
        reasoning: &str,
        text: &str,
        stats: Option<&serde_json::Value>,
        total: Option<&serde_json::Value>,
    ) {
        self.transcript_mut()
            .push_task_progress(parent_id, kind, call, reasoning, text, stats, total);
    }

    /// Commit the finished tool stream (or a single `◆` event line for a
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

    /// Record a tool call with a bare `◆` name line. Production routing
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

/// Maximum number of raw log lines retained in the inline stream pane. The
/// renderer still tail-slices by wrapped rows, but this bound keeps the
/// per-frame mapping cost independent of how long the pane has been open.
const WATCH_STREAM_MAX_LINES: usize = 2_000;

/// Full-screen gremlins watch table with an optional inline stream pane.
///
/// The table shows all tracked gremlins — running first, then done/failed/
/// stopped — and sorts each group by id so the selection is stable regardless
/// of `HashMap` iteration order. When `watch_following` is set, the view owns
/// an internal vertical split and paints a tail-anchored live-log pane for
/// the followed id.
struct InvocationRow {
    stage: String,
    stage_type: String,
    stage_run_id: String,
}

type StreamInvocation = (String, String, String);

fn stream_invocation(value: &serde_json::Value) -> Option<StreamInvocation> {
    let field = |key: &str| value[key].as_str().filter(|s| !s.is_empty());
    Some((
        field("run_id")
            .or_else(|| field("id"))
            .unwrap_or("")
            .to_owned(),
        field("correlation_stage")
            .or_else(|| field("stage"))
            .unwrap_or("")
            .to_owned(),
        field("stage_run_id")?.to_owned(),
    ))
}

pub struct RunsView {
    pub(crate) watch_pending: bool,
    pub(crate) watch_execution: Option<super::app::LiveExecution>,
    watch_rows: Option<Vec<(String, Option<InvocationRow>)>>,
    watch_run_order: HashMap<String, bool>,
    watch_invocations: HashMap<String, super::app::LiveExecution>,
    stream_lines: VecDeque<String>,
    /// Kind of the most recent logical text/reasoning line, if any.
    stream_tail_kind: Option<String>,
    /// Whether the most recent logical text/reasoning line can still be
    /// appended to (i.e. it has not been terminated by a newline).
    stream_tail_open: bool,
    /// Agent response text accumulated since the last `stream_reset`; used to
    /// avoid re-displaying `Done.text` that was already streamed.
    streamed_agent_text: String,
    stream_invocation: Option<StreamInvocation>,
    invocation_agent_text: HashMap<Option<StreamInvocation>, String>,
}

/// Truncate a string to at most `max_width` terminal columns.
/// Appends `…` (single-width) when truncation occurs.
fn truncate_str(s: &str, max_width: usize) -> String {
    if max_width == 0 {
        return String::new();
    }
    let width = unicode_width::UnicodeWidthStr::width(s);
    if width <= max_width {
        return s.to_string();
    }
    // Walk characters until we exceed max_width columns, then stop one short
    // to leave room for the `…` ellipsis.
    let mut col = 0usize;
    let mut end = 0usize;
    let suffix_width = 1; // `…`
    let limit = max_width.saturating_sub(suffix_width);
    for (i, ch) in s.char_indices() {
        let cw = unicode_width::UnicodeWidthChar::width(ch).unwrap_or(0);
        if col + cw > limit {
            break;
        }
        col += cw;
        end = i + ch.len_utf8();
    }
    if end == 0 {
        // Even the first character doesn't fit; just show the ellipsis.
        "…".to_string()
    } else {
        format!("{}…", &s[..end])
    }
}

use super::format_cache_pct;
use super::format_cost_usd;
use super::format_token_count;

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

/// Classify native replay/live events and transport discontinuity frames.
pub(crate) fn classify_stream_value(value: &serde_json::Value) -> Option<String> {
    match value.get("type").and_then(|v| v.as_str()) {
        Some("stream_chunk") => Some("text".to_string()),
        Some("reasoning_chunk") => Some("reasoning".to_string()),
        Some("tool_output_chunk") => Some("tool_output".to_string()),
        Some("tool_result") => Some("tool_result".to_string()),
        Some("turn_complete") => Some("turn_complete".to_string()),
        Some("done") => Some("done".to_string()),
        Some("stream_reset") => Some("stream_reset".to_string()),
        Some("stage_boundary") => Some("stage_boundary".to_string()),
        Some("exec_output") => {
            if value
                .get("is_stderr")
                .and_then(|v| v.as_bool())
                .unwrap_or(false)
            {
                Some("stderr".to_string())
            } else {
                Some("stdout".to_string())
            }
        }
        Some("log_line") => Some("log".to_string()),
        Some("lagged") => Some("lagged".to_string()),
        _ => None,
    }
}

fn stream_text_value(kind: &str, text: &str) -> serde_json::Value {
    match kind {
        "reasoning" => serde_json::json!({"type": "reasoning_chunk", "text": text}),
        "stdout" | "stderr" => serde_json::json!({
            "type": "exec_output", "id": "", "ts": "",
            "is_stderr": kind == "stderr", "text": text
        }),
        _ => serde_json::json!({"type": "stream_chunk", "text": text}),
    }
}

/// Column widths computed from the visible runs for aligned rendering.
struct ColumnWidths {
    id: usize,
    status: usize,
    stage: usize,
    definition: usize,
    tokens_in: usize,
    tokens_out: usize,
    reasoning: usize,
    cache: usize,
    tokens_new: usize,
    turns: usize,
    cost: usize,
}

impl ColumnWidths {
    fn from_runs(runs: &[(&str, &crate::tui::app::ActiveRun)]) -> Self {
        let mut w = ColumnWidths {
            id: 2,          // "ID" header minimum
            status: 6,      // "STATUS" minimum
            stage: 5,       // "STAGE" minimum
            definition: 4,  // "DEF" minimum
            tokens_in: 9,   // "TOKENS IN" header
            tokens_out: 10, // "TOKENS OUT" header
            reasoning: 9,   // "REASONING" header
            cache: 5,       // "CACHE" header
            tokens_new: 3,  // "NEW" header
            turns: 5,       // "TURNS" header
            cost: 4,        // "COST" header
        };
        for (id, run) in runs {
            let glyph = match run.status.as_str() {
                "running" => motif::glyph::RUNNING,
                "done" => motif::glyph::DONE,
                "failed" => motif::glyph::FAILED,
                "stopped" => motif::glyph::STOPPED,
                _ => motif::glyph::DONE,
            };
            let raw_id = *id;
            let raw_status = format!("{glyph} {}", run.status);
            let raw_stage = run.stage.as_str();
            let raw_def = run.definition.as_str();
            let ti = format_token_count(run.prompt_tokens);
            let to = format_token_count(run.completion_tokens);
            let tr = format_token_count(run.reasoning_tokens);
            let tc = format_cache_pct(run.last_prompt_tokens, run.last_cached_input_tokens);
            let tn = format_token_count(run.cache_creation_input_tokens);
            let tu = run
                .turns
                .map(|t| t.to_string())
                .unwrap_or_else(|| "-".to_string());
            let cd = format_cost_usd(run.cost_usd);

            // For text columns we measure display width, not byte length.
            w.id = w.id.max(unicode_width::UnicodeWidthStr::width(raw_id));
            w.status = w
                .status
                .max(unicode_width::UnicodeWidthStr::width(raw_status.as_str()));
            w.stage = w
                .stage
                .max(unicode_width::UnicodeWidthStr::width(raw_stage));
            w.definition = w
                .definition
                .max(unicode_width::UnicodeWidthStr::width(raw_def));
            w.tokens_in = w.tokens_in.max(ti.len());
            w.tokens_out = w.tokens_out.max(to.len());
            w.reasoning = w.reasoning.max(tr.len());
            w.cache = w.cache.max(tc.len());
            w.tokens_new = w.tokens_new.max(tn.len());
            w.turns = w.turns.max(tu.len());
            w.cost = w.cost.max(cd.len());
        }
        w
    }

    /// Clamp text columns so the total row fits within `max_width`.
    /// Accounting columns (tokens/cost) are never shrunk; text columns
    /// (id, status, stage, definition) give up space proportionally.
    fn clamp(&mut self, max_width: usize) {
        // Fixed overhead per row: "▶ " (2) + "  " separator between each of
        // the 11 columns (10 gaps × 2 spaces = 20).
        const OVERHEAD: usize = 2 + 10 * 2;
        let fixed = OVERHEAD
            + self.tokens_in
            + self.tokens_out
            + self.reasoning
            + self.cache
            + self.tokens_new
            + self.turns
            + self.cost;
        let text_budget = max_width.saturating_sub(fixed);
        let text_desired = self.id + self.status + self.stage + self.definition;
        if text_desired <= text_budget {
            return;
        }
        let mins = [2usize, 6, 5, 4]; // id, status, stage, definition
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
    fn snapshot_watch_rows(&mut self, app: &App) {
        let unchanged = self.watch_rows.is_some()
            && self.watch_run_order.len() == app.active_runs.len()
            && app
                .active_runs
                .iter()
                .all(|(id, run)| self.watch_run_order.get(id) == Some(&(run.status == "running")))
            && self.watch_invocations == app.live_executions;
        if unchanged {
            return;
        }
        self.watch_run_order = app
            .active_runs
            .iter()
            .map(|(id, run)| (id.clone(), run.status == "running"))
            .collect();
        self.watch_invocations.clone_from(&app.live_executions);
        self.watch_rows = Some(
            app.watch_ids()
                .into_iter()
                .map(|key| {
                    let invocation = app
                        .live_executions
                        .get(&key)
                        .map(|execution| InvocationRow {
                            stage: execution.stage.clone(),
                            stage_type: execution.stage_type.clone(),
                            stage_run_id: execution.stage_run_id.clone(),
                        });
                    (key, invocation)
                })
                .collect(),
        );
    }

    pub fn new() -> Self {
        Self {
            watch_pending: false,
            watch_execution: None,
            watch_rows: None,
            watch_run_order: HashMap::new(),
            watch_invocations: HashMap::new(),
            stream_lines: VecDeque::new(),
            stream_tail_kind: None,
            stream_tail_open: false,
            streamed_agent_text: String::new(),
            stream_invocation: None,
            invocation_agent_text: HashMap::new(),
        }
    }

    /// Append a line to the inline stream pane.
    ///
    /// Incremental agent `text`/`reasoning` fragments are folded into styled
    /// logical lines before retention so the 2,000-entry cap counts output
    /// lines rather than individual stream deltas.
    pub fn push_stream_line(&mut self, line: String) {
        if let Ok(obj) = serde_json::from_str::<serde_json::Value>(&line) {
            let kind = classify_stream_value(&obj);
            self.select_stream_invocation(stream_invocation(&obj));

            match kind.as_deref() {
                Some("text") => {
                    let text = obj.get("text").and_then(|v| v.as_str()).unwrap_or("");
                    self.emit_text_lines("text", text, true);
                    self.trim_stream_lines();
                    return;
                }
                Some("reasoning") => {
                    let text = obj.get("text").and_then(|v| v.as_str()).unwrap_or("");
                    self.emit_text_lines("reasoning", text, true);
                    self.trim_stream_lines();
                    return;
                }
                Some("stdout") | Some("stderr") => {
                    let text = obj.get("text").and_then(|v| v.as_str()).unwrap_or("");
                    let k = kind.as_deref().unwrap_or("stdout");
                    self.emit_text_lines(k, text, false);
                    self.trim_stream_lines();
                    return;
                }
                Some("log") => {
                    self.stream_tail_kind = None;
                    self.stream_tail_open = false;
                    self.stream_lines.push_back(line);
                    self.trim_stream_lines();
                    return;
                }
                Some("tool_output")
                | Some("tool_result")
                | Some("lagged")
                | Some("turn_complete")
                | Some("stage_boundary") => {
                    self.stream_tail_kind = None;
                    self.stream_tail_open = false;
                    self.stream_lines.push_back(line);
                    self.trim_stream_lines();
                    return;
                }
                Some("stream_reset") => {
                    self.streamed_agent_text.clear();
                    self.stream_tail_kind = None;
                    self.stream_tail_open = false;
                    self.stream_lines.push_back(line);
                    self.trim_stream_lines();
                    return;
                }
                Some("done") => {
                    self.push_done_line(&obj, line);
                    self.trim_stream_lines();
                    return;
                }
                _ => {}
            }
        }

        self.stream_tail_kind = None;
        self.stream_tail_open = false;
        self.stream_lines.push_back(line);
        self.trim_stream_lines();
    }

    fn select_stream_invocation(&mut self, invocation: Option<StreamInvocation>) {
        if self.stream_invocation == invocation {
            return;
        }
        self.invocation_agent_text.insert(
            self.stream_invocation.take(),
            std::mem::take(&mut self.streamed_agent_text),
        );
        self.streamed_agent_text = self
            .invocation_agent_text
            .remove(&invocation)
            .unwrap_or_default();
        self.stream_invocation = invocation;
        // Only adjacent fragments may coalesce; never append across a sibling.
        self.stream_tail_kind = None;
        self.stream_tail_open = false;
    }

    /// Clear the inline stream pane's log buffer.
    #[cfg(test)]
    pub(crate) fn stream_contains(&self, text: &str) -> bool {
        self.stream_lines.iter().any(|line| line.contains(text))
    }

    pub fn clear_stream(&mut self) {
        self.watch_pending = false;
        self.watch_execution = None;
        self.stream_lines.clear();
        self.stream_tail_kind = None;
        self.stream_tail_open = false;
        self.streamed_agent_text.clear();
        self.stream_invocation = None;
        self.invocation_agent_text.clear();
    }

    /// Emit text lines for a given kind, optionally coalescing adjacent
    /// same-kind fragments.
    ///
    /// When `coalesce` is true (text/reasoning), the first non-empty part
    /// is merged with the most recent stream line when its kind matches and
    /// the line has not been terminated by a newline.  When `coalesce` is
    /// false (stdout/stderr), every non-empty part is pushed as a standalone
    /// line with tail state reset.
    ///
    /// Empty parts produced by consecutive or trailing newlines are always
    /// dropped so the renderer never draws blank rows.
    fn emit_text_lines(&mut self, kind: &str, text: &str, coalesce: bool) {
        if text.is_empty() {
            return;
        }

        // Accumulate the raw fragment so streamed_agent_text matches the
        // agent's true output and dedup against Done.text works correctly.
        if kind == "text" {
            self.streamed_agent_text.push_str(text);
        }

        // A leading newline terminates the prior open line — "a" + "\n\nb"
        // should render as two lines, not "ab".
        if coalesce && text.starts_with('\n') {
            self.stream_tail_open = false;
        } else if !coalesce {
            self.stream_tail_kind = None;
            self.stream_tail_open = false;
        }

        let ends_with_newline = text.ends_with('\n');
        let parts: Vec<&str> = text.split('\n').filter(|p| !p.is_empty()).collect();

        if parts.is_empty() {
            // The payload was only newlines — treat as a line terminator.
            if coalesce && ends_with_newline {
                self.stream_tail_open = false;
            }
            return;
        }

        for (idx, part) in parts.iter().enumerate() {
            let line_terminated = idx + 1 < parts.len() || ends_with_newline;

            if coalesce {
                if idx == 0
                    && self.stream_tail_kind.as_deref() == Some(kind)
                    && self.stream_tail_open
                {
                    self.append_to_last_line(kind, part);
                } else {
                    self.stream_lines
                        .push_back(stream_text_value(kind, part).to_string());
                }

                self.stream_tail_kind = Some(kind.to_string());
                self.stream_tail_open = !line_terminated;
            } else {
                self.stream_tail_kind = None;
                self.stream_tail_open = false;
                self.stream_lines
                    .push_back(stream_text_value(kind, part).to_string());
            }
        }
    }

    /// Append `text` only when the last native event has the matching kind.
    fn append_to_last_line(&mut self, kind: &str, text: &str) {
        if let Some(last) = self.stream_lines.back_mut() {
            if let Ok(mut obj) = serde_json::from_str::<serde_json::Value>(last) {
                if classify_stream_value(&obj).as_deref() == Some(kind) {
                    let combined = format!(
                        "{}{}",
                        obj.get("text").and_then(|v| v.as_str()).unwrap_or(""),
                        text
                    );
                    if let Some(map) = obj.as_object_mut() {
                        map.insert(
                            "text".to_string(),
                            serde_json::Value::String(combined.clone()),
                        );
                    }
                    *last = serde_json::to_string(&obj).unwrap_or(combined);
                    return;
                }
            }
        }
        // Fall through: push a new line.
        self.stream_lines
            .push_back(stream_text_value(kind, text).to_string());
    }

    fn push_done_line(&mut self, obj: &serde_json::Value, raw: String) {
        let done_text = obj.get("text").and_then(|v| v.as_str()).unwrap_or("");
        let summary = obj.get("summary").and_then(|v| v.as_str()).unwrap_or("");
        let fallback = if done_text.is_empty() {
            summary
        } else {
            done_text
        };

        // When the model finished without streaming text, agent_loop places
        // the Done summary in `Done.text`. Surface that final answer instead
        // of discarding it behind the `── done` delimiter.
        if self.streamed_agent_text.is_empty() && !fallback.is_empty() {
            self.emit_text_lines("text", fallback, true);
        }
        if !summary.is_empty() && summary != fallback {
            self.stream_tail_kind = None;
            self.stream_tail_open = false;
            self.stream_lines.push_back(
                serde_json::json!({ "type": "log_line", "id": "", "line": format!("── summary: {summary}") }).to_string(),
            );
        }

        self.stream_tail_kind = None;
        self.stream_tail_open = false;
        self.stream_lines.push_back(raw);
    }

    fn trim_stream_lines(&mut self) {
        while self.stream_lines.len() > WATCH_STREAM_MAX_LINES {
            self.stream_lines.pop_front();
        }
        if self.stream_lines.is_empty() {
            self.stream_tail_kind = None;
            self.stream_tail_open = false;
        }
    }

    fn listed_runs<'a>(
        ctx: &'a RenderContext,
        reserved: &'a crate::tui::app::ActiveRun,
    ) -> Vec<(&'a str, &'a crate::tui::app::ActiveRun)> {
        let mut runs: Vec<_> = ctx
            .active_runs
            .iter()
            .map(|(id, run)| (id.as_str(), run))
            .collect();
        if let Some(id) = ctx
            .chat_run_id
            .filter(|id| !ctx.active_runs.contains_key(*id))
        {
            runs.push((id, reserved));
        }
        runs.sort_by(|a, b| {
            (a.1.status != "running")
                .cmp(&(b.1.status != "running"))
                .then_with(|| a.0.cmp(b.0))
        });
        runs
    }

    fn run_row(
        id: &str,
        run: &crate::tui::app::ActiveRun,
        selected: bool,
        w: &ColumnWidths,
    ) -> Line<'static> {
        let style = if selected {
            Style::default()
                .fg(DEFAULT_THEME.midnight)
                .bg(DEFAULT_THEME.cursor)
                .add_modifier(Modifier::BOLD)
        } else {
            Style::default().fg(DEFAULT_THEME.text)
        };

        let glyph = match run.status.as_str() {
            "running" => motif::glyph::RUNNING,
            "done" => motif::glyph::DONE,
            "failed" => motif::glyph::FAILED,
            "stopped" => motif::glyph::STOPPED,
            _ => motif::glyph::DONE,
        };

        let sel = if selected { "▶" } else { " " };
        let id_str = truncate_str(id, w.id);
        let raw_status = format!("{glyph} {}", run.status);
        let status_str = truncate_str(&raw_status, w.status);
        let stage_str = truncate_str(&run.stage, w.stage);
        let def_str = truncate_str(&run.definition, w.definition);
        let tokens_in = format_token_count(run.prompt_tokens);
        let tokens_out = format_token_count(run.completion_tokens);
        let reasoning = format_token_count(run.reasoning_tokens);
        let cache = format_cache_pct(run.last_prompt_tokens, run.last_cached_input_tokens);
        let tokens_new = format_token_count(run.cache_creation_input_tokens);
        let turns = run
            .turns
            .map(|t| t.to_string())
            .unwrap_or_else(|| "-".to_string());
        let cost = format_cost_usd(run.cost_usd);

        // Build with display-width padding so Unicode stage/definition
        // names don't misalign subsequent columns.
        let parts = vec![
            format!("{sel} "),
            pad_to_display_width(&id_str, w.id),
            "  ".to_string(),
            pad_to_display_width(&status_str, w.status),
            "  ".to_string(),
            pad_to_display_width(&stage_str, w.stage),
            "  ".to_string(),
            pad_to_display_width(&def_str, w.definition),
            "  ".to_string(),
            pad_to_display_width(&tokens_in, w.tokens_in),
            "  ".to_string(),
            pad_to_display_width(&tokens_out, w.tokens_out),
            "  ".to_string(),
            pad_to_display_width(&reasoning, w.reasoning),
            "  ".to_string(),
            pad_to_display_width(&cache, w.cache),
            "  ".to_string(),
            pad_to_display_width(&tokens_new, w.tokens_new),
            "  ".to_string(),
            pad_to_display_width(&turns, w.turns),
            "  ".to_string(),
            cost,
        ];
        let text = parts.concat();
        Line::from(Span::styled(text, style))
    }

    fn invocation_row(invocation: &InvocationRow, selected: bool) -> Line<'static> {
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

    fn render_table(&self, area: Rect, buf: &mut Buffer, ctx: &RenderContext) {
        for y in 0..area.height {
            for x in 0..area.width {
                buf[(area.x + x, area.y + y)].reset();
            }
        }
        if area.width == 0 || area.height == 0 {
            return;
        }

        let mut reserved = crate::tui::app::ActiveRun::new("idle");
        reserved.definition = "session chat".into();
        let runs = Self::listed_runs(ctx, &reserved);
        let mut widths = ColumnWidths::from_runs(&runs);
        widths.clamp(area.width as usize);

        let header_style = Style::default()
            .fg(DEFAULT_THEME.heading_primary)
            .add_modifier(Modifier::BOLD);
        let subhead_style = Style::default()
            .fg(DEFAULT_THEME.accent_secondary)
            .add_modifier(Modifier::BOLD);

        // Column-header row using the same computed widths.
        let col_header = {
            let parts = vec![
                "  ".to_string(),
                pad_to_display_width("ID", widths.id),
                "  ".to_string(),
                pad_to_display_width("STATUS", widths.status),
                "  ".to_string(),
                pad_to_display_width("STAGE", widths.stage),
                "  ".to_string(),
                pad_to_display_width("DEF", widths.definition),
                "  ".to_string(),
                pad_to_display_width("TOKENS IN", widths.tokens_in),
                "  ".to_string(),
                pad_to_display_width("TOKENS OUT", widths.tokens_out),
                "  ".to_string(),
                pad_to_display_width("REASONING", widths.reasoning),
                "  ".to_string(),
                pad_to_display_width("CACHE", widths.cache),
                "  ".to_string(),
                pad_to_display_width("NEW", widths.tokens_new),
                "  ".to_string(),
                pad_to_display_width("TURNS", widths.turns),
                "  ".to_string(),
                "COST".to_string(),
            ];
            parts.concat()
        };

        let header_lines = vec![
            Line::from(Span::styled("  g r e m l i n s", header_style)),
            Line::from(Span::styled(col_header, subhead_style)),
            motif::streamline_rule_brass(area.width),
        ];
        let header_wrapped = wrapped_height(&header_lines, area.width) as u16;
        let running = runs.iter().filter(|(_, r)| r.status == "running").count();
        let total = runs.len();
        let footer_line = Line::from(Span::styled(
            format!("  {running} running · {total} total"),
            Style::default()
                .fg(DEFAULT_THEME.accent_secondary)
                .add_modifier(Modifier::BOLD),
        ));
        let footer_wrapped = line_wrapped_height(&footer_line, area.width) as u16;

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
        let rows: Vec<(&str, Option<&InvocationRow>)> = match &self.watch_rows {
            Some(rows) => rows
                .iter()
                .map(|(key, row)| (key.as_str(), row.as_ref()))
                .collect(),
            None => runs.iter().map(|(id, _)| (*id, None)).collect(),
        };
        if rows.is_empty() {
            Paragraph::new(vec![Line::from(Span::styled(
                "  no gremlins",
                Style::default().fg(DEFAULT_THEME.subtle),
            ))])
            .wrap(Wrap { trim: false })
            .render(body_area, buf);
        } else {
            // Scroll a contiguous window of running rows so the highlighted
            // id stays visible even when the sorted list is taller than the
            // table body.
            let selected_idx = ctx
                .watch_selection
                .and_then(|selected| rows.iter().position(|(id, _)| *id == selected))
                .unwrap_or(0);
            let run_lines: Vec<Line<'static>> = rows
                .iter()
                .map(|(id, invocation)| {
                    let selected = ctx.watch_selection == Some(*id);
                    if let Some(invocation) = invocation {
                        Self::invocation_row(invocation, selected)
                    } else if let Some(run) = ctx
                        .active_runs
                        .get(*id)
                        .or_else(|| (ctx.chat_run_id == Some(*id)).then_some(&reserved))
                    {
                        Self::run_row(id, run, selected, &widths)
                    } else {
                        Line::default()
                    }
                })
                .collect();

            let mut prefix = Vec::with_capacity(run_lines.len() + 1);
            prefix.push(0usize);
            for line in &run_lines {
                let next =
                    prefix.last().copied().unwrap_or(0) + line_wrapped_height(line, area.width);
                prefix.push(next);
            }

            let visible_rows = body_rows as usize;
            let mut start = 0usize;
            while start < selected_idx && prefix[selected_idx + 1] - prefix[start] > visible_rows {
                start += 1;
            }
            let mut end = start;
            while end < run_lines.len() && prefix[end + 1] - prefix[start] <= visible_rows {
                end += 1;
            }
            // Always include at least the selected row, even if it wraps
            // beyond the available body height.
            if end == start && start < run_lines.len() {
                end = start + 1;
            }

            Paragraph::new(run_lines[start..end].to_vec())
                .wrap(Wrap { trim: false })
                .render(body_area, buf);
        }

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

    fn render_stream(&self, area: Rect, buf: &mut Buffer, ctx: &RenderContext, id: &str) {
        for y in 0..area.height {
            for x in 0..area.width {
                buf[(area.x + x, area.y + y)].reset();
            }
        }
        if area.width == 0 || area.height == 0 {
            return;
        }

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
        if let Some(selected) = ctx.watch_selection {
            header_spans.push(Span::styled(
                "  selected: ",
                Style::default().fg(DEFAULT_THEME.subtle),
            ));
            header_spans.push(Span::styled(
                selected.to_string(),
                Style::default().fg(DEFAULT_THEME.chrome),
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
            Span::styled("  stage: ", Style::default().fg(DEFAULT_THEME.subtle)),
            Span::styled(
                status.1.to_string(),
                Style::default().fg(DEFAULT_THEME.subtle),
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

        if header_rows > 0 {
            Paragraph::new(header_lines)
                .wrap(Wrap { trim: false })
                .render(Rect::new(area.x, area.y, area.width, header_rows), buf);
        }

        let body_area = Rect::new(
            area.x,
            area.y.saturating_add(header_rows),
            area.width,
            body_rows,
        );
        let log_lines: Vec<Line<'static>> = self
            .stream_lines
            .iter()
            .map(|line| {
                // Parse native replay/live JSON.
                if let Ok(obj) = serde_json::from_str::<serde_json::Value>(line) {
                    // Normalize: use the shared helper to get a canonical kind.
                    let kind = classify_stream_value(&obj);
                    match kind.as_deref() {
                        Some("reasoning") => {
                            let text = obj.get("text").and_then(|v| v.as_str()).unwrap_or("");
                            Line::from(Span::styled(
                                text.to_string(),
                                Style::default()
                                    .fg(DEFAULT_THEME.accent_secondary)
                                    .add_modifier(Modifier::ITALIC),
                            ))
                        }
                        Some("text") => {
                            let text = obj.get("text").and_then(|v| v.as_str()).unwrap_or("");
                            Line::from(Span::styled(
                                text.to_string(),
                                Style::default().fg(DEFAULT_THEME.text),
                            ))
                        }
                        Some("log") => {
                            let text = obj.get("line").and_then(|v| v.as_str()).unwrap_or("");
                            Line::from(Span::styled(
                                text.to_string(),
                                Style::default().fg(DEFAULT_THEME.text),
                            ))
                        }
                        Some("lagged") => {
                            let skipped = obj.get("skipped").and_then(|v| v.as_u64()).unwrap_or(0);
                            Line::from(Span::styled(
                                format!("[stream discontinuity: skipped {skipped} events]"),
                                Style::default()
                                    .fg(DEFAULT_THEME.subtle)
                                    .add_modifier(Modifier::DIM),
                            ))
                        }
                        Some("tool_output") | Some("tool_result") => {
                            let name = obj.get("name").and_then(|v| v.as_str()).unwrap_or("");
                            let text = obj
                                .get("text")
                                .or(obj.get("output"))
                                .and_then(|v| v.as_str())
                                .unwrap_or("");
                            // Truncate to first line to avoid multi-line
                            // output breaking the pane layout.
                            let first_line = text.lines().next().unwrap_or("");
                            Line::from(Span::styled(
                                format!("◆ {} {}", name, first_line),
                                Style::default().fg(DEFAULT_THEME.subtle),
                            ))
                        }
                        Some("turn_complete") => {
                            let stats = obj.get("stats");
                            let totals = obj.get("totals");
                            let mut summary = crate::tui::usage_title_part(stats, totals);
                            if let Some(new) = stats
                                .and_then(|s| s.get("cache_creation_input_tokens"))
                                .and_then(|v| v.as_u64())
                            {
                                summary.push_str(&format!(
                                    " · new {}",
                                    crate::tui::compact_tokens(Some(new))
                                ));
                            }
                            Line::from(Span::styled(
                                format!("── turn_complete · {summary}"),
                                Style::default()
                                    .fg(DEFAULT_THEME.chrome)
                                    .add_modifier(Modifier::BOLD),
                            ))
                        }
                        Some("done") | Some("stream_reset") => Line::from(Span::styled(
                            format!("── {}", kind.as_deref().unwrap_or("")),
                            Style::default()
                                .fg(DEFAULT_THEME.chrome)
                                .add_modifier(Modifier::BOLD),
                        )),
                        Some("stage_boundary") => {
                            let stage = obj.get("stage").and_then(|v| v.as_str()).unwrap_or("");
                            let stage_type =
                                obj.get("stage_type").and_then(|v| v.as_str()).unwrap_or("");
                            let label = if stage.is_empty() {
                                "── idle".to_string()
                            } else {
                                format!("── {stage} ({stage_type})")
                            };
                            Line::from(Span::styled(
                                label,
                                Style::default()
                                    .fg(DEFAULT_THEME.chrome)
                                    .add_modifier(Modifier::BOLD),
                            ))
                        }
                        Some("stdout") => {
                            let text = obj.get("text").and_then(|v| v.as_str()).unwrap_or("");
                            Line::from(Span::styled(
                                text.to_string(),
                                Style::default().fg(DEFAULT_THEME.text),
                            ))
                        }
                        Some("stderr") => {
                            let text = obj.get("text").and_then(|v| v.as_str()).unwrap_or("");
                            Line::from(Span::styled(
                                text.to_string(),
                                Style::default()
                                    .fg(DEFAULT_THEME.subtle)
                                    .add_modifier(Modifier::DIM),
                            ))
                        }
                        _ => {
                            // Unknown kind: prefer the `text` field, fall back
                            // to the raw JSON.
                            let display = obj.get("text").and_then(|v| v.as_str()).unwrap_or(line);
                            Line::from(Span::styled(
                                display.to_string(),
                                Style::default().fg(DEFAULT_THEME.text),
                            ))
                        }
                    }
                } else {
                    // Not JSON — operational log fallback, render as plain text
                    Line::from(Span::styled(
                        line.clone(),
                        Style::default().fg(DEFAULT_THEME.text),
                    ))
                }
            })
            .filter(|line| {
                // Suppress blank entries: a line whose visible text is
                // empty or all whitespace must consume no viewport rows.
                // Structural events (done, stage_boundary, etc.) always
                // carry a visible label so they are never filtered here.
                line.spans
                    .iter()
                    .any(|s| !s.content.as_ref().trim().is_empty())
            })
            .collect();

        // Tail-anchored by wrapped terminal rows, so a long wrapping entry
        // never pushes the newest output below the visible body.
        render_wrapped_tail(&log_lines, body_area, buf, body_rows as usize);

        if footer_rows > 0 {
            let footer_area = Rect::new(
                area.x,
                area.y.saturating_add(header_rows).saturating_add(body_rows),
                area.width,
                footer_rows,
            );
            Paragraph::new(footer_lines)
                .wrap(Wrap { trim: false })
                .render(footer_area, buf);
        }
    }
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
            return;
        }

        match ctx.watch_following {
            Some(following) if area.width >= 2 => {
                let left_width = area.width / 2;
                let right_width = area.width - left_width;
                let left_area = Rect::new(area.x, area.y, left_width, area.height);
                let right_area = Rect::new(area.x + left_width, area.y, right_width, area.height);
                self.render_table(left_area, buf, ctx);
                self.render_stream(right_area, buf, ctx, following);
            }
            _ => self.render_table(area, buf, ctx),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tui::app::{ActiveRun, App, Screen};
    use crate::tui::theme::DEFAULT_THEME;
    use ratatui::{backend::TestBackend, buffer::Buffer, style::Style, text::Line as TuiLine};

    /// Helper: write a single text line at a given row.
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
    fn selected_identity_survives_missing_metadata_and_follow_failure() {
        use crate::tui::app::Target;
        let mut app = App::new();
        app.migrate_chat_run_id("reserved-chat".into());
        let mut live = new_live(160, 20);
        live.compose(&app).unwrap();
        assert!(bottom_row(&live).starts_with("Gremlin: chat · reserved-chat"));
        for id in ["headless-a", "headless-b"] {
            let mut run = ActiveRun::new("running");
            run.definition = "same-definition".into();
            app.active_runs.insert(id.into(), run);
            live.select_conversation(&mut app, Target::Run { run_id: id.into() });
            live.compose(&app).unwrap();
            assert!(bottom_row(&live).starts_with(&format!("Gremlin: same-definition · {id}")));
        }
        for id in ["invocation-a", "invocation-b"] {
            live.select_conversation(
                &mut app,
                Target::Invocation {
                    run_id: "reserved-chat".into(),
                    stage: "agent".into(),
                    stage_run_id: id.into(),
                },
            );
            live.compose(&app).unwrap();
            assert!(bottom_row(&live)
                .starts_with(&format!("Gremlin: chat · reserved-chat / agent · {id}")));
        }
        live.select_conversation(
            &mut app,
            Target::Invocation {
                run_id: "headless-b".into(),
                stage: String::new(),
                stage_run_id: "exact-b".into(),
            },
        );
        app.active_runs.clear();
        app.watch_follow_error = Some("failed follow".into());
        live.compose(&app).unwrap();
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
        live.compose(&app).unwrap();
        for commit in [false, true] {
            app.show_runs();
            live.show_runs();
            app.watch_selection = Some("run-b".into());
            app.watch_following = Some("run-b".into());
            for _ in 0..100 {
                live.push_watch_line("B_ONLY_PREVIEW".into());
            }
            live.compose(&app).unwrap();
            assert!(bottom_row(&live).starts_with("Gremlin: chat · chat-a"));
            assert!(dump_buffer(live.backend().buffer()).contains("B_ONLY_PREVIEW"));
            assert!(!bottom_row(&live).contains("B_ONLY_PREVIEW"));
            assert!(backend_scrollback(live.backend()).is_empty());
            if commit {
                let target = app.watch_target().unwrap();
                live.select_conversation(&mut app, target);
            }
            app.exit_screen();
            live.exit_screen_view();
            live.compose(&app).unwrap();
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
        live.compose(&app).unwrap();
        assert!(bottom_row(&live).starts_with("Gremlin: pipeline · run-b"));
        app.migrate_chat_run_id("chat-new".into());
        live.compose(&app).unwrap();
        assert!(bottom_row(&live).starts_with("Gremlin: pipeline · run-b"));
        live.select_conversation(
            &mut app,
            Target::Run {
                run_id: "chat-new".into(),
            },
        );
        live.compose(&app).unwrap();
        assert!(bottom_row(&live).starts_with("Gremlin: chat · chat-new"));
        app.migrate_chat_run_id("chat-newer".into());
        live.compose(&app).unwrap();
        assert!(bottom_row(&live).starts_with("Gremlin: chat · chat-newer"));
        app.exit_screen();
        live.exit_screen_view();
        live.compose(&app).unwrap();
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
            let new = Target::Run {
                run_id: "identified".into(),
            };
            let other = Target::Run {
                run_id: "other".into(),
            };
            live.sync_app_state(&app);
            live.submit_prompt("prompt".into());
            live.push_response("partial response");
            live.set_reasoning_title("thinking");
            live.push_reasoning_text("live reasoning");
            app.replace_input("next draft");
            app.input_cursor = 4;
            app.active_request = true;
            app.chat_model = Some("model".into());
            app.set_conversation_status(old.clone(), ConversationStatus::Running);
            if background {
                live.select_conversation(&mut app, other.clone());
                app.replace_input("other draft");
                app.input_cursor = 2;
            }

            live.sync_app_state(&app);
            live.migrate_target(&old, new.clone());
            app.migrate_chat_run_id("identified".into());
            assert!(!live.target_states.contains_key(&old));
            assert_eq!(app.conversation_status(&new), ConversationStatus::Running);
            if background {
                assert_eq!(app.selected_target, other);
                assert_eq!(app.input.text(), "other draft");
                assert_eq!(app.input_cursor, 2);
                assert!(!app.active_request);
                live.select_conversation(&mut app, new.clone());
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

    #[test]
    fn visible_non_session_chat_receipt_confirms_delivery_without_repeating_the_body() {
        use crate::tui::app::{Receipt, Target};

        for target in [
            Target::Run {
                run_id: "run".into(),
            },
            Target::Invocation {
                run_id: "run".into(),
                stage: "review".into(),
                stage_run_id: "original".into(),
            },
        ] {
            for bus_first in [true, false] {
                let mut live = new_live(100, 24);
                let mut app = App::new();
                live.select_conversation(&mut app, target.clone());
                app.replace_input("visible draft");
                app.input_cursor = 4;
                let bus_output = |live: &mut LiveArea<TestBackend>| {
                    live.with_target_transcript(&target, |transcript, _| {
                        transcript.push_transcript_block(vec!["unique operator message".into()]);
                        transcript.push_response("unique model response");
                        transcript.finish_turn();
                    });
                };
                if bus_first {
                    bus_output(&mut live);
                }
                live.show_receipt(
                    &app,
                    Receipt {
                        target: target.clone(),
                        text: "unique operator message [execution run/original]".into(),
                        result: Ok(()),
                    },
                );
                assert_eq!(app.input.text(), "visible draft");
                assert_eq!(app.input_cursor, 4);
                live.compose(&app).unwrap();
                let rendered = dump_buffer(live.backend().buffer());
                assert_eq!(
                    rendered.matches("correction delivered").count(),
                    1,
                    "{rendered}"
                );
                assert!(!rendered.contains("correction delivered:"), "{rendered}");
                assert!(!rendered.contains("[execution"), "{rendered}");
                if !bus_first {
                    assert!(!rendered.contains("unique operator message"), "{rendered}");
                    bus_output(&mut live);
                }
                live.compose(&app).unwrap();
                let rendered = dump_buffer(live.backend().buffer());
                for text in [
                    "correction delivered",
                    "unique operator message",
                    "unique model response",
                ] {
                    assert_eq!(rendered.matches(text).count(), 1, "{rendered}");
                }
                let target = app.session_chat_target();
                live.select_conversation(&mut app, target);
                live.compose(&app).unwrap();
                assert!(!dump_buffer(live.backend().buffer()).contains("correction delivered"));
            }
        }
    }

    #[test]
    fn background_receipt_confirms_only_origin_without_repeating_bus_or_model_text() {
        use crate::tui::app::{Receipt, Target};

        for bus_first in [true, false] {
            let mut live = new_live(100, 24);
            let mut app = App::new();
            let origin = Target::Invocation {
                run_id: "run".into(),
                stage: "review".into(),
                stage_run_id: "original".into(),
            };
            let successor = Target::Invocation {
                run_id: "run".into(),
                stage: "review".into(),
                stage_run_id: "successor".into(),
            };
            live.select_conversation(&mut app, origin.clone());
            app.replace_input("new originating draft");
            app.reset_cursor_to_end();
            live.select_conversation(&mut app, successor.clone());
            app.replace_input("successor draft");
            app.reset_cursor_to_end();
            let bus_output = |live: &mut LiveArea<TestBackend>| {
                live.with_target_transcript(&origin, |transcript, _| {
                    transcript.push_transcript_block(vec!["unique operator message".into()]);
                    transcript.push_response("unique model response");
                    transcript.finish_turn();
                });
            };
            if bus_first {
                bus_output(&mut live);
            }
            live.show_receipt(
                &app,
                Receipt {
                    target: origin.clone(),
                    text: "unique operator message [execution run/original]".into(),
                    result: Ok(()),
                },
            );
            if !bus_first {
                bus_output(&mut live);
            }
            live.compose(&app).unwrap();
            let visible = dump_buffer(live.backend().buffer());
            assert!(!visible.contains("correction delivered"));
            assert!(!visible.contains("unique operator message"));
            assert_eq!(app.input.text(), "successor draft");

            let target = app.session_chat_target();
            live.select_conversation(&mut app, target);
            live.compose(&app).unwrap();
            assert!(!dump_buffer(live.backend().buffer()).contains("correction delivered"));
            live.select_conversation(&mut app, origin);
            assert_eq!(app.input.text(), "new originating draft");
            live.compose(&app).unwrap();
            let rendered = dump_buffer(live.backend().buffer());
            for text in [
                "correction delivered",
                "unique operator message",
                "unique model response",
            ] {
                assert_eq!(rendered.matches(text).count(), 1, "{rendered}");
            }
            assert!(!rendered.contains("[execution"));
            live.select_conversation(&mut app, successor);
            assert_eq!(app.input.text(), "successor draft");
        }
    }

    #[test]
    fn aggregate_retention_keeps_live_turns_and_exact_target_history() {
        use crate::tui::app::{LiveExecution, Target};

        let mut live = new_live(90, 20);
        let mut app = App::new();
        let selector = Target::Run {
            run_id: "run".into(),
        };
        let invocation = |index: usize| Target::Invocation {
            run_id: "run".into(),
            stage: "review".into(),
            stage_run_id: index.to_string(),
        };
        let execution = LiveExecution {
            run_id: "run".into(),
            stage: "review".into(),
            stage_type: "exec".into(),
            stage_run_id: "0".into(),
        };
        app.live_executions.insert(execution.key(), execution);
        live.sync_app_state(&app);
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
        live.compose(&app).unwrap();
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
        live.compose(&app).unwrap();
        let states = &live.invocation_states[&selector];
        assert_eq!(states.len(), ENDED_INVOCATIONS_PER_SELECTOR);
        assert_eq!(states[0].0, invocation(5));
    }

    #[test]
    fn watch_rows_reuse_snapshot_and_invalidate_order_and_invocation_changes() {
        use crate::tui::app::{ActiveRun, LiveExecution};

        let mut app = App::new();
        app.chat_run_id = None;
        app.active_runs
            .insert("a".into(), ActiveRun::new("running"));
        app.active_runs.insert("b".into(), ActiveRun::new("done"));
        let mut view = RunsView::new();
        view.snapshot_watch_rows(&app);
        let rows = view.watch_rows.as_ref().unwrap().as_ptr();
        view.snapshot_watch_rows(&app);
        assert_eq!(view.watch_rows.as_ref().unwrap().as_ptr(), rows);
        app.active_runs.get_mut("a").unwrap().prompt_tokens = Some(100);
        view.snapshot_watch_rows(&app);
        assert_eq!(view.watch_rows.as_ref().unwrap().as_ptr(), rows);

        app.active_runs.get_mut("a").unwrap().status = "done".into();
        app.active_runs.get_mut("b").unwrap().status = "running".into();
        view.snapshot_watch_rows(&app);
        assert_eq!(view.watch_rows.as_ref().unwrap()[0].0, "b");

        let execution = LiveExecution {
            run_id: "a".into(),
            stage: "review".into(),
            stage_type: "agent".into(),
            stage_run_id: "first".into(),
        };
        let key = execution.key();
        app.live_executions.insert(key.clone(), execution);
        view.snapshot_watch_rows(&app);
        assert_eq!(view.watch_rows.as_ref().unwrap().len(), 3);
        app.live_executions.get_mut(&key).unwrap().stage_type = "exec".into();
        view.snapshot_watch_rows(&app);
        let invocation = view.watch_rows.as_ref().unwrap()[2].1.as_ref().unwrap();
        assert_eq!(invocation.stage_type, "exec");
        app.live_executions.remove(&key);
        app.active_runs.remove("b");
        app.active_runs
            .insert("c".into(), ActiveRun::new("running"));
        view.snapshot_watch_rows(&app);
        let ids: Vec<_> = view
            .watch_rows
            .as_ref()
            .unwrap()
            .iter()
            .map(|row| row.0.as_str())
            .collect();
        assert_eq!(ids, ["c", "a"]);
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
            live.show_receipt(&app, receipt);

            assert!(app.history_search.is_some());
            assert_eq!(app.input.text(), "é");
            assert_eq!(app.input_cursor, "é".len());
            app.cancel_search();
            assert_eq!(app.input.text(), "session_chat correction");
            assert_eq!(app.input_cursor, 4);
            live.compose(&app).unwrap();
            let visible = dump_buffer(live.backend().buffer());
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
            let stage = Target::Invocation {
                run_id: "pipeline".into(),
                stage: "review".into(),
                stage_run_id: "original".into(),
            };
            live.select_conversation(&mut app, stage);
            app.replace_input("stage draft");
            let receipt = app.finish_delivery(
                id,
                if success {
                    Ok(())
                } else {
                    Err("delivery uncertain".into())
                },
            );
            live.show_receipt(&app, receipt.unwrap());
            assert_eq!(app.input.text(), "stage draft");
            assert!(!app.active_request);
            live.compose(&app).unwrap();
            assert!(!dump_buffer(live.backend().buffer()).contains("session_chat correction"));
            let target = app.session_chat_target();
            live.select_conversation(&mut app, target);
            assert!(app.active_request);
            assert_eq!(app.input.text(), "session_chat correction");
            assert!(app.finish_delivery(id, Ok(())).is_none()); // duplicate receipt is inert
            live.compose(&app).unwrap();
            let visible = dump_buffer(live.backend().buffer());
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
        let stage = Target::Invocation {
            run_id: "pipeline".into(),
            stage: "review".into(),
            stage_run_id: "original".into(),
        };
        live.submit_prompt("session_chat prompt".into());
        live.replace_response("session_chat response");
        live.select_conversation(&mut app, stage.clone());
        live.submit_prompt("stage prompt".into());
        live.replace_response("stage response");

        live.with_target_transcript(&app.session_chat_target(), |transcript, _| {
            transcript.push_transcript_block(vec!["session_chat background update".into()]);
        });
        live.compose(&app).unwrap();
        let visible = dump_buffer(live.backend().buffer());
        assert!(visible.contains("stage response"));
        assert!(!visible.contains("session_chat response"));
        assert!(!visible.contains("session_chat background update"));

        let target = app.session_chat_target();
        live.select_conversation(&mut app, target);
        live.compose(&app).unwrap();
        let visible = dump_buffer(live.backend().buffer());
        assert!(visible.contains("session_chat response"));
        assert!(visible.contains("session_chat background update"));
        assert!(!visible.contains("stage response"));

        live.select_conversation(&mut app, stage);
        live.compose(&app).unwrap();
        let visible = dump_buffer(live.backend().buffer());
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

        live.compose(&app).unwrap();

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
        let cols: u16 = 40;
        let rows: u16 = 8;
        let mut live_area = new_live(cols, rows);

        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        // Completed content before the turn.
        live_area.push_transcript_line("banner".to_string());
        live_area.submit_prompt("hi".to_string());

        // A response far taller than the viewport, still in-progress (no
        // `finish_turn`).
        let body: String = (0..40)
            .map(|i| format!("response line {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        live_area.replace_response(&body);

        live_area.compose(&app).unwrap();

        // In-progress overflow now commits to terminal scrollback.
        assert!(
            !live_area.scrollback().is_empty(),
            "in-progress response taller than viewport must overflow"
        );

        // The tail (most recent content) is visible in the rendered frame;
        // the oldest content has overflowed into scrollback. The response is
        // a single wrapped line, so its head is above the visible window
        // rather than in scrollback.
        let visible = dump_buffer(live_area.backend().buffer());
        assert!(
            visible.contains("response line 39"),
            "the most recent response line must be visible: {visible}"
        );
        assert!(
            !visible.contains("response line 0"),
            "the oldest response line must not be visible: {visible}"
        );
        assert!(
            live_area.scrollback().iter().any(|l| l.contains("▍» hi")),
            "the prompt must overflow into scrollback: {:?}",
            live_area.scrollback()
        );
    }

    #[test]
    fn compose_short_viewport_shows_fresh_prompt_not_oldest_line() {
        let cols: u16 = 40;
        let rows: u16 = 6;
        let mut live_area = new_live(cols, rows);

        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        // A completed turn that pushes content beyond the viewport.
        for i in 0..12 {
            live_area.push_transcript_line(format!("completed line {i}"));
        }
        // Fresh prompt: the tail the user just submitted.
        live_area.submit_prompt("brand new prompt".to_string());

        live_area.compose(&app).unwrap();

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
        let mut live_area = new_live(cols, rows);

        let mut app = App::new();
        app.project_name = "gremlins".to_string();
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

        live_area.compose(&app).unwrap();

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
        let mut live_area = new_live(cols, rows);

        let mut app = App::new();
        app.project_name = "gremlins".to_string();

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

        live_area.compose(&app).unwrap();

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
        let mut live_area = new_live(cols, rows);

        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        live_area.push_transcript_line(
            "gremlins tui — type /help for commands — Ctrl+C clears/cancels (repeat within 1s to exit)"
                .to_string(),
        );

        live_area.submit_prompt("hi".to_string());
        live_area.push_reasoning_text("thinking...");
        live_area.flush_reasoning();
        live_area.compose(&app).unwrap();

        live_area.push_reasoning_text("The user just said hi.");
        live_area.flush_reasoning();
        live_area.compose(&app).unwrap();

        live_area.push_reasoning_text("I should respond briefly.");
        live_area.flush_reasoning();
        live_area.push_tool("Done");
        live_area.compose(&app).unwrap();

        live_area.replace_response("Greeted the user; no task was requested yet.");
        live_area.compose(&app).unwrap();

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
        let cols: u16 = 80;
        let rows: u16 = 12;
        let mut live_area = new_live(cols, rows);

        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        live_area.submit_prompt("hi".to_string());
        live_area.push_reasoning_text("thinking\n");
        live_area.flush_reasoning();
        live_area.push_tool_output_chunk("t1", "Bash(command=\"run\")", "running a tool\n");
        live_area.replace_response("answer");

        live_area.compose(&app).unwrap();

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
        let cols: u16 = 80;
        let rows: u16 = 12;
        let mut live_area = new_live(cols, rows);

        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        live_area.submit_prompt("hi".to_string());
        live_area.push_reasoning_text("thinking\n");
        live_area.flush_reasoning();
        live_area.replace_response("answer");

        live_area.compose(&app).unwrap();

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
    fn finish_turn_commits_reasoning_title_only() {
        let cols: u16 = 80;
        let rows: u16 = 12;
        let mut live_area = new_live(cols, rows);

        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        live_area.submit_prompt("hi".to_string());
        live_area.push_reasoning_text("thinking\n");
        live_area.flush_reasoning();
        live_area.replace_response("answer");
        live_area.finish_turn();

        live_area.compose(&app).unwrap();

        let visible = dump_buffer(live_area.backend().buffer());
        assert!(
            visible.contains("answer"),
            "finished response should remain in the FIFO.\nBuffer:\n{visible}"
        );
        assert!(
            visible.contains("◈ clanking"),
            "finished reasoning title should be committed to the transcript.\nBuffer:\n{visible}"
        );
        assert!(
            !visible.contains("    thinking"),
            "finished reasoning body must be cleared, not committed.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn done_relabels_finished_reasoning_title_to_clawnked() {
        let cols: u16 = 80;
        let rows: u16 = 12;
        let mut live_area = new_live(cols, rows);

        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        live_area.submit_prompt("hi".to_string());
        live_area.push_reasoning_text("thinking\n");
        live_area.flush_reasoning();
        live_area.set_reasoning_title("clanking · turn 2 · ↑100 · ↓50 · ∴30 · cache 40%");
        live_area.replace_response("answer");

        live_area.relabel_reasoning_title();
        live_area.finish_turn();
        live_area.compose(&app).unwrap();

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
            visible.matches('◈').count(),
            1,
            "the clawnked header should render the reasoning glyph exactly once.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn reasoning_placeholder_title_gives_way_to_turn_complete_stats() {
        let cols: u16 = 80;
        let rows: u16 = 12;
        let mut live_area = new_live(cols, rows);

        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        live_area.submit_prompt("hi".to_string());
        live_area.push_reasoning_text("thinking\n");
        live_area.flush_reasoning();

        live_area.compose(&app).unwrap();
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
        live_area.compose(&app).unwrap();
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
        let cols: u16 = 80;
        let rows: u16 = 12;
        let mut live_area = new_live(cols, rows);

        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        live_area.submit_prompt("hi".to_string());
        live_area.push_reasoning_text("first turn thinking\n");
        live_area.flush_reasoning();
        live_area.set_reasoning_title("clanking · turn 1 · ↑100 · ↓50 · ∴30 · cache 40%");
        live_area.compose(&app).unwrap();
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
        live_area.compose(&app).unwrap();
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
    fn finish_turn_commits_clanking_header_after_response() {
        let cols: u16 = 80;
        let rows: u16 = 12;
        let mut live_area = new_live(cols, rows);

        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        live_area.submit_prompt("hi".to_string());
        live_area.push_reasoning_text("thinking\n");
        live_area.flush_reasoning();
        live_area.replace_response("answer");
        live_area.finish_turn();

        live_area.compose(&app).unwrap();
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
    fn turn_without_reasoning_commits_clanking_stats_header_once() {
        let cols: u16 = 80;
        let rows: u16 = 12;
        let mut live_area = new_live(cols, rows);

        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        live_area.submit_prompt("hi".to_string());
        live_area.set_reasoning_title("clanking · turn 1 · ↑10 · ↓5 · ∴3 · cache 40%");
        live_area.replace_response("answer");
        live_area.finish_turn();

        live_area.compose(&app).unwrap();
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
        let cols: u16 = 80;
        let rows: u16 = 12;
        let mut live_area = new_live(cols, rows);

        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        live_area.submit_prompt("hi".to_string());
        live_area.push_reasoning_text("thinking\n");
        live_area.flush_reasoning();
        live_area.clear_transcript();

        live_area.compose(&app).unwrap();

        let visible = dump_buffer(live_area.backend().buffer());
        assert!(
            !visible.contains("thinking"),
            "reasoning must vanish when the transcript is cleared.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn clear_current_turn_clears_embedded_reasoning_and_truncates_fifo() {
        let cols: u16 = 80;
        let rows: u16 = 12;
        let mut live_area = new_live(cols, rows);

        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        live_area.submit_prompt("hi".to_string());
        live_area.push_reasoning_text("thinking\n");
        live_area.flush_reasoning();
        live_area.replace_response("partial answer");
        live_area.clear_current_turn();

        live_area.compose(&app).unwrap();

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
        let mut live_area = new_live(cols, rows);

        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        // Enough FIFO content to force overflow while reasoning streams.
        for i in 0..6 {
            live_area.push_transcript_line(format!("completed line {i}"));
        }
        live_area.submit_prompt("hi".to_string());
        for i in 0..6 {
            live_area.push_reasoning_text(&format!("reasoning line {i}\n"));
        }
        live_area.replace_response("answer");

        live_area.compose(&app).unwrap();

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
        let mut live_area = new_live(cols, rows);

        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        live_area.submit_prompt("hi".to_string());
        // A title header plus more reasoning than the short band can show.
        // The stats title is sticky: streaming the next agent-loop turn's
        // reasoning leaves it in place, so the short-band layout math still
        // has a header row.
        live_area.set_reasoning_title("turn 1 stats");
        for i in 0..6 {
            live_area.push_reasoning_text(&format!("reasoning line {i}\n"));
        }

        live_area.compose(&app).unwrap();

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
        let mut live_area = new_live(cols, rows);

        let mut app = App::new();
        app.project_name = "gremlins".to_string();
        live_area.push_transcript_line("some transcript line".to_string());
        live_area.submit_prompt("hi".to_string());
        live_area.replace_response("a response");

        live_area.compose(&app).unwrap();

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
        live_area.compose(&app).unwrap();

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
        live_area.compose(&app).unwrap();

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
                prompt_tokens: None,
                completion_tokens: None,
                reasoning_tokens: None,
                cached_input_tokens: None,
                cache_creation_input_tokens: None,
                turns: None,
                cost_usd: None,
                last_prompt_tokens: None,
                last_cached_input_tokens: None,
            },
        );

        live.push_transcript_line("some transcript line".to_string());
        live.submit_prompt("hi".to_string());
        live.replace_response("a response");

        app.screen = Screen::Runs;
        live.show_runs();
        live.compose(&app).unwrap();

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
        live.compose(&app).unwrap();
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
        let mut live = new_live(80, 20);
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
                prompt_tokens: None,
                completion_tokens: None,
                reasoning_tokens: None,
                cached_input_tokens: None,
                cache_creation_input_tokens: None,
                turns: None,
                cost_usd: None,
                last_prompt_tokens: None,
                last_cached_input_tokens: None,
            },
        );

        live.push_transcript_line("chat seed line".to_string());

        app.screen = Screen::Runs;
        app.watch_selection = Some("g1".to_string());
        app.watch_following = Some("g1".to_string());
        live.show_runs();
        live.push_watch_line("log one".to_string());
        live.push_watch_line("log two".to_string());

        live.compose(&app).unwrap();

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
        live.compose(&app).unwrap();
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
    fn watch_pane_keeps_tail_and_marks_finished_run() {
        let mut live = new_live(80, 20);
        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        app.active_runs.insert(
            "g1".to_string(),
            ActiveRun {
                status: "failed".to_string(),
                stage: "build".to_string(),
                sub_stage: String::new(),
                definition: "def".to_string(),
                project: "gremlins".to_string(),
                prompt_tokens: None,
                completion_tokens: None,
                reasoning_tokens: None,
                cached_input_tokens: None,
                cache_creation_input_tokens: None,
                turns: None,
                cost_usd: None,
                last_prompt_tokens: None,
                last_cached_input_tokens: None,
            },
        );

        app.screen = Screen::Runs;
        app.watch_selection = Some("g1".to_string());
        app.watch_following = Some("g1".to_string());
        live.show_runs();
        live.push_watch_line("final terminal line".to_string());

        live.compose(&app).unwrap();

        let visible = dump_buffer(live.backend().buffer());
        assert!(
            visible.contains("final terminal line"),
            "A non-running followed id must keep its rendered log tail.\nBuffer:\n{visible}"
        );
        assert!(
            visible.contains("stream finished"),
            "A non-running followed id must be marked finished.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn watch_pane_tail_accounts_for_wrapped_lines() {
        let mut live = new_live(40, 10);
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
                prompt_tokens: None,
                completion_tokens: None,
                reasoning_tokens: None,
                cached_input_tokens: None,
                cache_creation_input_tokens: None,
                turns: None,
                cost_usd: None,
                last_prompt_tokens: None,
                last_cached_input_tokens: None,
            },
        );

        app.screen = Screen::Runs;
        app.watch_selection = Some("g1".to_string());
        app.watch_following = Some("g1".to_string());
        live.show_runs();

        for i in 0..4 {
            live.push_watch_line(format!("prior {i} long line wraps!"));
        }
        live.push_watch_line("NEWEST_TAIL_END".to_string());

        live.compose(&app).unwrap();

        let visible = dump_buffer(live.backend().buffer());
        assert!(
            visible.contains("NEWEST"),
            "The newest log line should remain visible after wrapping.\nBuffer:\n{visible}"
        );
    }

    // ── Blank-entry suppression ────────────────────────────────────

    /// Shared setup for watch-pane tests: creates a live area, an app with
    /// one running gremlin, and activates the watch stream pane.
    fn setup_watch_test(cols: u16, rows: u16) -> (LiveArea<TestBackend>, App) {
        let live = new_live(cols, rows);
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
                prompt_tokens: None,
                completion_tokens: None,
                reasoning_tokens: None,
                cached_input_tokens: None,
                cache_creation_input_tokens: None,
                turns: None,
                cost_usd: None,
                last_prompt_tokens: None,
                last_cached_input_tokens: None,
            },
        );
        app.screen = Screen::Runs;
        app.watch_selection = Some("g1".to_string());
        app.watch_following = Some("g1".to_string());
        (live, app)
    }

    #[test]
    fn watch_pane_lagged_frame_marks_discontinuity_and_breaks_coalescing() {
        let (mut live, app) = setup_watch_test(90, 16);
        live.show_runs();
        live.push_watch_line(
            serde_json::json!({"type":"stream_chunk","text":"before"}).to_string(),
        );
        live.push_watch_line(serde_json::json!({"type":"lagged","skipped":7}).to_string());
        live.push_watch_line(serde_json::json!({"type":"stream_chunk","text":"after"}).to_string());
        assert_eq!(
            stream_texts(live.runs_view_mut().unwrap()),
            vec!["before", "after"]
        );
        live.compose(&app).unwrap();
        let rendered = dump_buffer(live.backend().buffer());
        assert!(
            rendered.contains("stream discontinuity: skipped 7 events"),
            "{rendered}"
        );
    }

    #[test]
    fn watch_pane_replays_native_tool_events() {
        use gremlins_magic_bus::EventKind;
        let (mut live, app) = setup_watch_test(90, 16);
        live.show_runs();
        for event in [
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
        ] {
            live.push_watch_line(serde_json::to_string(&event).unwrap());
        }
        live.compose(&app).unwrap();
        let rendered = dump_buffer(live.backend().buffer());
        assert!(rendered.contains("◆ Bash partial output"), "{rendered}");
        assert!(rendered.contains("◆ Bash final output"), "{rendered}");
        assert!(!rendered.contains("second line"), "{rendered}");
        assert!(!rendered.contains("tool_output_chunk"), "{rendered}");
    }

    #[test]
    fn watch_pane_suppresses_whitespace_only_entries() {
        let (mut live, app) = setup_watch_test(50, 12);
        live.show_runs();

        // Push two visible messages separated by blank entries.
        live.push_watch_line(
            serde_json::json!({"type":"stream_chunk","text":"first visible\n"}).to_string(),
        );
        // Whitespace-only text line (spaces).
        live.push_watch_line(serde_json::json!({"type":"stream_chunk","text":"   \n"}).to_string());
        // Whitespace-only text line (tabs).
        live.push_watch_line(
            serde_json::json!({"type":"stream_chunk","text":"\t\t\n"}).to_string(),
        );
        // Blank operational log entry.
        live.push_watch_line(
            serde_json::json!({"type":"log_line","id":"g1","line":"  "}).to_string(),
        );
        // A done event — must still be visible.
        live.push_watch_line(serde_json::json!({"type":"done","text":"","summary":""}).to_string());
        // Second message.
        live.push_watch_line(
            serde_json::json!({"type":"stream_chunk","text":"last visible"}).to_string(),
        );

        live.compose(&app).unwrap();

        let visible = dump_buffer(live.backend().buffer());
        assert!(
            visible.contains("first visible"),
            "First message should be visible.\nBuffer:\n{visible}"
        );
        assert!(
            visible.contains("last visible"),
            "Last message should be visible.\nBuffer:\n{visible}"
        );
        assert!(
            visible.contains("── done"),
            "Done event should remain visible.\nBuffer:\n{visible}"
        );
        // The blank entries must not add gap rows between messages.
        // The two text messages should occupy adjacent terminal rows.
        let lines: Vec<&str> = visible.lines().collect();
        let first_idx = lines
            .iter()
            .position(|l| l.contains("first visible"))
            .unwrap();
        let last_idx = lines
            .iter()
            .position(|l| l.contains("last visible"))
            .unwrap();
        // The done row may sit between them, so last should be at most
        // one row away if done is in between, otherwise adjacent.
        let gap = last_idx.saturating_sub(first_idx);
        assert!(
            gap <= 2,
            "first and last visible should be at most 2 rows apart (with done between), got {gap}.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn watch_pane_coalesces_space_fragment_with_adjacent_text() {
        // "hello", " ", "world" as separate fragments simulate
        // streaming word-by-word via push_watch_line -> push_stream_line.
        // Since the space fragment has no newline, the tail stays open
        // and the three fragments coalesce into one stream line.
        let (mut live, app) = setup_watch_test(50, 12);
        live.show_runs();

        live.push_watch_line(serde_json::json!({"type":"stream_chunk","text":"hello"}).to_string());
        live.push_watch_line(serde_json::json!({"type":"stream_chunk","text":" "}).to_string());
        live.push_watch_line(serde_json::json!({"type":"stream_chunk","text":"world"}).to_string());

        live.compose(&app).unwrap();

        let visible = dump_buffer(live.backend().buffer());
        // The filter suppresses blank-only entries. Coalescing merges
        // "hello" + " " + "world" into one line, so "hello world" appears.
        // Assert both words are present with no blank row between them.
        assert!(
            visible.contains("hello world"),
            "Coalesced text should show 'hello world'.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn watch_pane_trailing_whitespace_only_does_not_scroll_visible_out() {
        let (mut live, app) = setup_watch_test(40, 10);
        live.show_runs();

        // The stream pane body has 8 rows (10 - 2 header - 0 footer).
        // Push body_rows visible lines so the anchor sits at the edge
        // of the viewport, then trailing blanks would scroll it out
        // without the filter but leave it visible with the filter.
        for i in 0..8 {
            live.push_watch_line(
                serde_json::json!({"type":"stream_chunk","text":format!("line {i}\n")}).to_string(),
            );
        }
        let anchor = "ANCHOR_TAIL_LINE";
        live.push_watch_line(serde_json::json!({"type":"stream_chunk","text":anchor}).to_string());
        // Push enough trailing whitespace-only entries that, without
        // the filter, the combined row count exceeds body_rows and the
        // anchor scrolls out of the rendered tail.
        for _ in 0..12 {
            live.push_watch_line(
                serde_json::json!({"type":"log_line","id":"g1","line":"   "}).to_string(),
            );
        }

        live.compose(&app).unwrap();

        let visible = dump_buffer(live.backend().buffer());
        assert!(
            visible.contains(anchor),
            "Anchor line should remain visible — trailing blanks must not scroll it out.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn empty_watch_table_renders_empty_state() {
        let mut live = new_live(40, 8);
        let mut app = App::new();
        app.chat_run_id = None;

        app.screen = Screen::Runs;
        live.show_runs();
        live.compose(&app).unwrap();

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
        live.compose(&app).unwrap();
        let visible = dump_buffer(live.backend().buffer());
        assert!(visible.contains(id), "{visible}");
        assert!(visible.contains("session chat"), "{visible}");
        assert!(visible.contains("0 running · 1 total"), "{visible}");
        assert!(!visible.contains("no gremlins"), "{visible}");

        app.active_runs.insert(id.into(), ActiveRun::new("running"));
        live.compose(&app).unwrap();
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
        app.screen = Screen::Runs;
        live.show_runs();
        live.compose(&app).unwrap();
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

        app.watch_selection = Some("inv-b".into());
        let mut live = new_live(160, 6);
        live.show_runs();
        live.compose(&app).unwrap();
        let visible = dump_buffer(live.backend().buffer());
        assert!(
            visible.contains("▶   ↳ build [agent] full-invocation-shared-prefix-0002"),
            "{visible}"
        );

        app.live_executions.remove("inv-b");
        app.ensure_watch_selection();
        live.compose(&app).unwrap();
        let visible = dump_buffer(live.backend().buffer());
        assert!(!visible.contains("full-invocation-shared-prefix-0002"));
    }

    #[test]
    fn watch_table_shows_finished_runs() {
        let mut live = new_live(40, 8);
        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        app.active_runs.insert(
            "g1".to_string(),
            ActiveRun {
                status: "done".to_string(),
                stage: "done".to_string(),
                sub_stage: String::new(),
                definition: "def".to_string(),
                project: "gremlins".to_string(),
                prompt_tokens: None,
                completion_tokens: None,
                reasoning_tokens: None,
                cached_input_tokens: None,
                cache_creation_input_tokens: None,
                turns: None,
                cost_usd: None,
                last_prompt_tokens: None,
                last_cached_input_tokens: None,
            },
        );

        app.screen = Screen::Runs;
        live.show_runs();
        live.compose(&app).unwrap();

        let visible = dump_buffer(live.backend().buffer());
        assert!(
            visible.contains("g1"),
            "Finished runs must stay in the watch table.\nBuffer:\n{visible}"
        );
        assert!(
            visible.contains(motif::glyph::DONE),
            "A finished run should render its own status glyph.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn watch_table_cache_column_uses_last_turn_values_not_cumulative() {
        // Give the run cumulative totals that would compute a different
        // cache percentage than the per-turn values.  If the CACHE column
        // renders the per-turn percentage (75%), the fix is working.
        let mut live = new_live(120, 8);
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
                // Cumulative: 10k prompt, 2k cached → would give 20%
                prompt_tokens: Some(10_000),
                completion_tokens: Some(5_000),
                reasoning_tokens: Some(500),
                cached_input_tokens: Some(2_000),
                cache_creation_input_tokens: Some(100),
                turns: Some(3),
                cost_usd: Some(0.42),
                // Last-turn: 1k prompt, 750 cached → 75%
                last_prompt_tokens: Some(1_000),
                last_cached_input_tokens: Some(750),
            },
        );

        app.screen = Screen::Runs;
        live.show_runs();
        live.compose(&app).unwrap();

        let visible = dump_buffer(live.backend().buffer());
        assert!(
            visible.contains("75%"),
            "CACHE column must show last-turn 75%, not cumulative 20%.
Buffer:
{visible}"
        );
    }

    #[test]
    fn screen_mutation_methods_feed_views() {
        let mut live = new_live(80, 24);

        // Inline watch stream pane.
        live.show_runs();
        live.push_watch_line("watch line one".to_string());
        live.push_watch_line("watch line two".to_string());
        live.clear_watch_stream();

        assert!(live.runs_view_mut().unwrap().stream_lines.is_empty());
    }

    #[test]
    fn short_viewport_with_screen_does_not_panic() {
        let mut live = new_live(80, 2);
        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        app.screen = Screen::Runs;
        live.show_runs();

        live.compose(&app).unwrap();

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
        live.compose(&app).unwrap();

        assert!(
            live.scrollback().is_empty(),
            "Full-screen views must never commit chat scrollback.\nScrollback:\n{:?}",
            live.scrollback()
        );
    }

    #[test]
    fn finish_response_appends_distinct_summary_once() {
        let mut live = new_live(80, 24);
        live.push_response("streamed response");

        live.finish_response("streamed response", "answered the question");

        assert_eq!(
            live.response_text(),
            "streamed response\n\nanswered the question"
        );
    }

    #[test]
    fn finish_response_fallback_does_not_duplicate_summary() {
        let mut live = new_live(80, 24);

        // No streamed text: the summary becomes the response body, and must
        // not be appended a second time.
        live.finish_response("did the thing", "did the thing");

        assert_eq!(live.response_text(), "did the thing");
    }

    #[test]
    fn finish_response_ignores_empty_summary() {
        let mut live = new_live(80, 24);
        live.push_response("streamed response");

        live.finish_response("streamed response", "");

        assert_eq!(live.response_text(), "streamed response");
    }

    #[test]
    fn reasoning_band_trims_to_five_rows() {
        let cols: u16 = 80;
        let rows: u16 = 24;
        let mut live_area = new_live(cols, rows);

        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        live_area.submit_prompt("hi".to_string());
        // The bottom reasoning band caps at 5 rows; only the newest 5
        // lines stay visible even when no other widget contests the space.
        for i in 0..8 {
            live_area.push_reasoning_text(&format!("reasoning line {i}\n"));
        }

        live_area.compose(&app).unwrap();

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
        let cols: u16 = 80;
        let rows: u16 = 12;
        let mut live_area = new_live(cols, rows);

        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        live_area.submit_prompt("hi".to_string());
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

        live_area.compose(&app).unwrap();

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
        let mut live_area = new_live(cols, rows);

        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        live_area.submit_prompt("hi".to_string());
        for i in 0..12 {
            live_area.push_tool(&format!("tool-{i}"));
        }
        live_area.replace_response("answer");
        live_area.finish_turn();

        live_area.compose(&app).unwrap();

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
        let mut live_area = new_live(cols, rows);

        let mut app = App::new();
        app.project_name = "gremlins".to_string();

        live_area.submit_prompt("hi".to_string());
        live_area.replace_response("answer");

        live_area.compose(&app).unwrap();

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
            lines[prompt_idx + 1].contains("answer"),
            "answer should sit directly below the prompt.\nBuffer:\n{visible}"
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
        let mut live_area = new_live(cols, rows);

        let mut app = App::new();
        app.project_name = "gremlins".to_string();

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

        live_area.compose(&app).unwrap();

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
        let tool = combined.find("◆ Done").expect("tool present");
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

    /// Extract the text field from every stream line that carries a kind of
    /// text, reasoning, stdout, or stderr.
    fn stream_texts(view: &RunsView) -> Vec<String> {
        view.stream_lines
            .iter()
            .filter_map(|line| {
                let obj = serde_json::from_str::<serde_json::Value>(line).ok()?;
                let kind = classify_stream_value(&obj)?;
                match kind.as_str() {
                    "text" | "reasoning" | "stdout" | "stderr" => {
                        Some(obj.get("text")?.as_str()?.to_string())
                    }
                    _ => None,
                }
            })
            .collect()
    }

    #[test]
    fn push_stream_line_exec_consecutive_newlines_drops_empty_parts() {
        let mut v = RunsView::new();
        v.push_stream_line(
            serde_json::json!({"type":"exec_output","is_stderr":false,"text":"a\n\nb"}).to_string(),
        );
        assert_eq!(v.stream_lines.len(), 2);
        assert_eq!(stream_texts(&v), vec!["a", "b"]);
        let obj = serde_json::from_str::<serde_json::Value>(&v.stream_lines[0]).unwrap();
        assert_eq!(classify_stream_value(&obj).as_deref(), Some("stdout"));
    }

    #[test]
    fn push_stream_line_exec_trailing_newline_no_blank_extras() {
        let mut v = RunsView::new();
        v.push_stream_line(
            serde_json::json!({"type":"exec_output","is_stderr":false,"text":"a\n"}).to_string(),
        );
        assert_eq!(v.stream_lines.len(), 1);
        assert_eq!(stream_texts(&v), vec!["a"]);
    }

    #[test]
    fn push_stream_line_exec_newline_only_produces_nothing() {
        let mut v = RunsView::new();
        v.push_stream_line(
            serde_json::json!({"type":"exec_output","is_stderr":false,"text":"\n\n"}).to_string(),
        );
        assert_eq!(v.stream_lines.len(), 0);
    }

    #[test]
    fn push_stream_line_agent_text_newline_only_accumulates_raw_text() {
        let mut v = RunsView::new();
        v.push_stream_line(serde_json::json!({"type":"stream_chunk","text":"\n\n"}).to_string());
        // No stream lines emitted — all parts are empty after splitting.
        assert_eq!(v.stream_lines.len(), 0);
        // Raw text accumulates so Done-dedup still works.
        assert_eq!(v.streamed_agent_text, "\n\n");
    }

    #[test]
    fn push_stream_line_agent_chunks_coalesce_abc() {
        let mut v = RunsView::new();
        v.push_stream_line(serde_json::json!({"type":"stream_chunk","text":"a"}).to_string());
        v.push_stream_line(serde_json::json!({"type":"stream_chunk","text":"\n\n"}).to_string());
        v.push_stream_line(serde_json::json!({"type":"stream_chunk","text":"b"}).to_string());
        v.push_stream_line(serde_json::json!({"type":"stream_chunk","text":"c"}).to_string());

        // Raw accumulated text preserves everything faithfully.
        assert_eq!(v.streamed_agent_text, "a\n\nbc");

        // stream_lines has exactly "a" and "bc" — no empty entries, and
        // "bc" is coalesced from "b" + "c".
        assert_eq!(stream_texts(&v), vec!["a", "bc"]);
        assert_eq!(v.stream_lines.len(), 2);
    }

    #[test]
    fn push_stream_line_reasoning_newline_closes_tail() {
        let mut v = RunsView::new();
        v.push_stream_line(
            serde_json::json!({"type":"reasoning_chunk","text":"think\n"}).to_string(),
        );
        // Tail was closed by the trailing newline — next fragment starts a
        // new line rather than appending.
        v.push_stream_line(serde_json::json!({"type":"reasoning_chunk","text":"more"}).to_string());

        assert_eq!(v.stream_lines.len(), 2);
        assert_eq!(stream_texts(&v), vec!["think", "more"]);
    }

    #[test]
    fn push_stream_line_done_fallback_when_no_agent_text() {
        let mut v = RunsView::new();
        v.push_stream_line(
            serde_json::json!({
                "type": "done",
                "text": "result without streaming",
                "summary": "finished"
            })
            .to_string(),
        );

        // streamed_agent_text empty → fallback emits the done text as a
        // visible text line.  summary differs → done_summary entry pushed.
        // Plus the raw done line.
        assert_eq!(v.stream_lines.len(), 3);
        assert_eq!(stream_texts(&v), vec!["result without streaming"]);
        assert!(
            v.stream_lines[1].contains("── summary:"),
            "expected done_summary: {}",
            v.stream_lines[1]
        );
    }

    fn push_invocation_stream(view: &mut RunsView, invocation: &str, kind: &str, text: &str) {
        view.push_stream_line(
            serde_json::json!({
                "type": kind, "run_id": "run", "correlation_stage": "agent",
                "stage_run_id": invocation, "text": text
            })
            .to_string(),
        );
    }

    #[test]
    fn push_stream_line_sibling_done_only_keeps_its_answer() {
        let mut v = RunsView::new();
        push_invocation_stream(&mut v, "a", "stream_chunk", "A streamed");
        push_invocation_stream(&mut v, "b", "done", "B final");
        push_invocation_stream(&mut v, "a", "done", "A streamed");

        assert_eq!(stream_texts(&v), vec!["A streamed", "B final"]);
    }

    #[test]
    fn push_stream_line_sibling_interleaving_never_joins_lines() {
        let mut v = RunsView::new();
        for kind in ["stream_chunk", "reasoning_chunk"] {
            push_invocation_stream(&mut v, "a", kind, "A1");
            push_invocation_stream(&mut v, "b", kind, "B1");
            push_invocation_stream(&mut v, "a", kind, "A2");
            push_invocation_stream(&mut v, "a", kind, "A3");
            push_invocation_stream(&mut v, "b", kind, "B2");
        }
        push_invocation_stream(&mut v, "a", "done", "A1A2A3");
        push_invocation_stream(&mut v, "b", "done", "B1B2");

        assert_eq!(
            stream_texts(&v),
            vec!["A1", "B1", "A2A3", "B2", "A1", "B1", "A2A3", "B2"]
        );
    }

    #[test]
    fn push_stream_line_sibling_reset_only_clears_its_own_reconciliation() {
        let mut v = RunsView::new();
        push_invocation_stream(&mut v, "a", "stream_chunk", "A");
        push_invocation_stream(&mut v, "b", "stream_chunk", "B");
        push_invocation_stream(&mut v, "a", "stream_reset", "");
        push_invocation_stream(&mut v, "b", "done", "B");
        push_invocation_stream(&mut v, "a", "done", "A final");

        assert_eq!(stream_texts(&v), vec!["A", "B", "A final"]);
        v.clear_stream();
        assert!(v.invocation_agent_text.is_empty());
        assert!(v.stream_invocation.is_none());
        push_invocation_stream(&mut v, "b", "done", "B fresh");
        assert_eq!(stream_texts(&v), vec!["B fresh"]);
    }

    #[test]
    fn push_stream_line_done_no_duplicate_when_already_streamed() {
        let mut v = RunsView::new();
        v.push_stream_line(
            serde_json::json!({"type":"stream_chunk","text":"streamed result"}).to_string(),
        );

        v.push_stream_line(
            serde_json::json!({
                "type": "done",
                "text": "streamed result",
                "summary": "did it"
            })
            .to_string(),
        );

        // streamed_agent_text is non-empty → fallback NOT re-emitted.
        // summary differs → done_summary pushed.
        // Plus the raw done line.
        assert_eq!(v.stream_lines.len(), 3);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&v.stream_lines[0]).unwrap()["text"].as_str(),
            Some("streamed result")
        );
        assert!(
            v.stream_lines[1].contains("── summary:"),
            "expected done_summary: {}",
            v.stream_lines[1]
        );
    }

    #[test]
    fn push_stream_line_stream_reset_clears_accumulated_agent_text() {
        let mut v = RunsView::new();
        v.push_stream_line(
            serde_json::json!({"type":"stream_chunk","text":"some agent text"}).to_string(),
        );
        assert_eq!(v.streamed_agent_text, "some agent text");

        v.push_stream_line(serde_json::json!({"type":"stream_reset"}).to_string());
        assert_eq!(v.streamed_agent_text, "");

        // The stream_reset line itself is retained in the buffer.
        assert!(v.stream_lines.iter().any(|l| l.contains("stream_reset")));
    }

    #[test]
    fn push_stream_line_stderr_filters_empty_like_stdout() {
        let mut v = RunsView::new();
        v.push_stream_line(
            serde_json::json!({"type":"exec_output","is_stderr":true,"text":"err\n\nout"})
                .to_string(),
        );
        assert_eq!(v.stream_lines.len(), 2);
        assert_eq!(stream_texts(&v), vec!["err", "out"]);
    }

    #[test]
    fn push_stream_line_non_json_passthrough() {
        let mut v = RunsView::new();
        v.push_stream_line("not json at all".to_string());
        assert_eq!(v.stream_lines.len(), 1);
        assert_eq!(v.stream_lines[0], "not json at all");
    }

    #[test]
    fn push_stream_line_log_resets_tail_state() {
        let mut v = RunsView::new();
        v.push_stream_line(serde_json::json!({"type":"stream_chunk","text":"hello"}).to_string());
        assert!(v.stream_tail_open);

        v.push_stream_line(
            serde_json::json!({"type":"log_line","line":"system message"}).to_string(),
        );
        assert!(!v.stream_tail_open);
        assert!(v.stream_tail_kind.is_none());
    }

    #[test]
    fn push_stream_line_clear_stream_resets_all_state() {
        let mut v = RunsView::new();
        v.push_stream_line(serde_json::json!({"type":"stream_chunk","text":"hello"}).to_string());
        v.push_stream_line(serde_json::json!({"type":"log_line","line":"msg"}).to_string());
        assert!(!v.stream_lines.is_empty());
        assert!(!v.streamed_agent_text.is_empty());

        v.clear_stream();

        assert!(v.stream_lines.is_empty());
        assert!(v.streamed_agent_text.is_empty());
        assert!(v.stream_tail_kind.is_none());
        assert!(!v.stream_tail_open);
    }

    // ── classify_stream_value tests ─────────────────────────────

    #[test]
    fn classify_event_kind_stream_chunk() {
        let v = serde_json::json!({
            "type": "stream_chunk",
            "text": "hello",
        });
        assert_eq!(classify_stream_value(&v).as_deref(), Some("text"));
    }

    #[test]
    fn classify_event_kind_reasoning_chunk() {
        let v = serde_json::json!({
            "type": "reasoning_chunk",
            "text": "thinking",
        });
        assert_eq!(classify_stream_value(&v).as_deref(), Some("reasoning"));
    }

    #[test]
    fn classify_event_kind_exec_output_stdout() {
        let v = serde_json::json!({
            "type": "exec_output",
            "is_stderr": false,
            "text": "out",
        });
        assert_eq!(classify_stream_value(&v).as_deref(), Some("stdout"));
    }

    #[test]
    fn classify_event_kind_exec_output_stderr() {
        let v = serde_json::json!({
            "type": "exec_output",
            "is_stderr": true,
            "text": "err",
        });
        assert_eq!(classify_stream_value(&v).as_deref(), Some("stderr"));
    }

    #[test]
    fn classify_event_kind_log_line() {
        let v = serde_json::json!({
            "type": "log_line",
            "line": "some log",
        });
        assert_eq!(classify_stream_value(&v).as_deref(), Some("log"));
    }

    #[test]
    fn classify_event_kind_tool_output_chunk() {
        let v = serde_json::json!({
            "type": "tool_output_chunk",
            "id": "t1",
            "name": "Bash",
            "text": "output",
        });
        assert_eq!(classify_stream_value(&v).as_deref(), Some("tool_output"));
    }

    #[test]
    fn classify_event_kind_tool_result() {
        let v = serde_json::json!({
            "type": "tool_result",
            "id": "t1",
            "name": "Bash",
            "output": "result",
        });
        assert_eq!(classify_stream_value(&v).as_deref(), Some("tool_result"));
    }

    #[test]
    fn classify_event_kind_turn_complete() {
        let v = serde_json::json!({
            "type": "turn_complete",
            "turn": 1,
        });
        assert_eq!(classify_stream_value(&v).as_deref(), Some("turn_complete"));
    }

    #[test]
    fn classify_event_kind_done() {
        let v = serde_json::json!({
            "type": "done",
            "text": "done",
        });
        assert_eq!(classify_stream_value(&v).as_deref(), Some("done"));
    }

    #[test]
    fn classify_event_kind_stream_reset() {
        let v = serde_json::json!({"type": "stream_reset"});
        assert_eq!(classify_stream_value(&v).as_deref(), Some("stream_reset"));
    }

    #[test]
    fn classify_event_kind_stage_boundary() {
        let v = serde_json::json!({
            "type": "stage_boundary",
            "stage": "implement",
            "stage_type": "agent",
            "active": true,
        });
        assert_eq!(classify_stream_value(&v).as_deref(), Some("stage_boundary"));
    }

    #[test]
    fn classify_unknown_type_ignores_kind_field() {
        let v = serde_json::json!({
            "type": "something_new",
            "kind": "custom",
        });
        assert_eq!(classify_stream_value(&v), None);
    }

    #[test]
    fn classify_unknown_type_no_kind_returns_none() {
        let v = serde_json::json!({
            "type": "something_new",
        });
        assert_eq!(classify_stream_value(&v), None);
    }

    #[test]
    fn classify_non_json_object_returns_none() {
        let v = serde_json::json!("just a string");
        assert_eq!(classify_stream_value(&v), None);
    }
}
