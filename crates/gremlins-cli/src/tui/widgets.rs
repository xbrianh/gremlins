//! LiveArea rendering widgets.
//!
//! The LiveArea screen is composed of a transcript widget (the single
//! styled FIFO with embedded live-tool slots), a top-level reasoning band,
//! an input bar, and an info bar. Each
//! widget is behind the [`LiveAreaWidget`] trait, owns its own rendering
//! buffers, and knows how to lay itself out (via
//! [`LiveAreaWidget::min_height`] and [`LiveAreaWidget::flexible`]) and paint
//! itself (via [`LiveAreaWidget::render`]).
//!
//! [`LiveArea::compose`](crate::tui::screen::LiveArea::compose) iterates the
//! widgets top-to-bottom, splits the screen by their minimum heights and
//! flexibility, and collects any overflow lines returned by the transcript
//! widget. Widgets
//! never commit scrollback themselves — that remains the caller's
//! responsibility.

use std::cell::Cell;
use std::collections::{BTreeMap, HashMap, HashSet};

use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Paragraph, Widget, Wrap},
};

use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

use crate::tui::app::{ActiveRun, ConversationStatus};
use crate::tui::buffer::{line_wrapped_height, tail_window, wrapped_height, LineBuffer};
use crate::tui::markdown;
use crate::tui::motif::{self, glyph};
use crate::tui::theme::DEFAULT_THEME;
/// Stable identifiers and optional human-readable conversation descriptions.
#[derive(Default)]
pub struct ConversationIdentity {
    pub run_id: String,
    pub definition: Option<String>,
    pub stage: Option<String>,
    pub stage_run_id: Option<String>,
}

impl ConversationIdentity {
    fn label_with(&self, fitted_definition: &str, fitted_stage: &str) -> String {
        let mut label = String::from("Gremlin: ");
        if !fitted_definition.is_empty() {
            label.push_str(fitted_definition);
            label.push_str(" · ");
        }
        label.push_str(&self.run_id);
        if !fitted_stage.is_empty() || self.stage_run_id.is_some() {
            label.push_str(" / ");
            label.push_str(fitted_stage);
            if let Some(id) = &self.stage_run_id {
                if !fitted_stage.is_empty() {
                    label.push_str(" · ");
                }
                label.push_str(id);
            }
        }
        label
    }

    /// Sacrifice descriptions before allowing the terminal to clip stable IDs.
    fn fitted_label(&self, width: usize) -> String {
        // Cache grapheme boundaries and cumulative widths in one pass per description.
        // Removing a suffix then costs O(1), without splitting a grapheme or
        // repeatedly rebuilding and measuring the label.
        fn prefixes(text: &str) -> Vec<(usize, usize)> {
            let mut columns = 0;
            text.grapheme_indices(true)
                .map(|(start, grapheme)| {
                    columns += grapheme.width();
                    (start + grapheme.len(), columns)
                })
                .collect()
        }

        fn columns(prefixes: &[(usize, usize)]) -> usize {
            prefixes.last().map_or(0, |&(_, width)| width + 3)
        }

        let definition = self.definition.as_deref().unwrap_or("").trim();
        let stage = self.stage.as_deref().unwrap_or("").trim();
        let mut definition_prefixes = prefixes(definition);
        let mut stage_prefixes = prefixes(stage);
        let fixed_width = self.label_with("", "").width();

        // Shrink the longer description first. Only choose nonempty prefixes:
        // even zero-column graphemes must make progress on a narrow terminal.
        while fixed_width + columns(&definition_prefixes) + columns(&stage_prefixes) > width {
            if definition_prefixes.is_empty() && stage_prefixes.is_empty() {
                break;
            }
            if stage_prefixes.is_empty()
                || (!definition_prefixes.is_empty()
                    && columns(&definition_prefixes) >= columns(&stage_prefixes))
            {
                definition_prefixes.pop();
            } else {
                stage_prefixes.pop();
            }
        }

        let definition_end = definition_prefixes.last().map_or(0, |&(end, _)| end);
        let stage_end = stage_prefixes.last().map_or(0, |&(end, _)| end);
        self.label_with(
            definition[..definition_end].trim_end(),
            stage[..stage_end].trim_end(),
        )
    }
}

/// Shared read-only state handed to each widget's [`LiveAreaWidget::render`]
/// and [`LiveAreaWidget::min_height`].
///
/// Stateless widgets (input bar, info bar) read their content from here
/// rather than owning buffers of their own.
pub struct RenderContext<'a> {
    /// Current input-bar text.
    pub input: &'a str,
    /// Cursor byte index into `input`.
    pub cursor: usize,
    /// Gremlin id currently being followed, if any.
    pub following_log: Option<&'a str>,
    /// Cached active-gremlin count string.
    pub gremlin_count: &'a str,
    /// Cached project name.
    pub project_name: &'a str,
    /// Cached active chat gremlin model, daemon-derived.
    pub chat_model: Option<&'a str>,
    /// Identity of the currently selected conversation.
    pub identity: ConversationIdentity,
    /// Whether the dedicated watch screen is active.
    pub watch_screen: bool,
    /// Whether the selected target is the session chat (also controls input).
    pub target_is_session_chat: bool,
    /// Reserved session-chat run, including before daemon registration.
    pub chat_run_id: Option<&'a str>,
    pub conversation_status: ConversationStatus,
    /// The daemon-derived run table (source of truth for the runs view).
    pub active_runs: &'a HashMap<String, ActiveRun>,
    /// App-owned row order, shared with watch navigation.
    pub watch_ids: Vec<String>,
    pub live_executions: &'a HashMap<String, super::app::LiveExecution>,
    /// Highlighted gremlin id on the `/watch` screen.
    pub watch_selection: Option<&'a str>,
    /// Gremlin whose inline watch stream pane is open, if any.
    pub watch_following: Option<&'a str>,
    /// Error from the current watch follow, if the dedicated socket died.
    pub watch_follow_error: Option<&'a str>,
    /// Inline completion preview suffix (paint-only, never submitted).
    pub completion_preview: Option<&'a str>,
    /// Active reverse history search state, if any.
    pub history_search: Option<HistorySearchRender<'a>>,
}

/// Pre-computed reverse history search render state.
///
/// Decouples the input bar widget from the `HistorySearch` state machine
/// in `app` — the widget only needs to know whether the search failed and
/// what match text (if any) to display.
pub struct HistorySearchRender<'a> {
    /// Whether no history entries matched the query.
    pub failed: bool,
    /// The current match text, or `None` when no matches exist.
    pub match_text: Option<&'a str>,
}

/// A single LiveArea rendering region.
///
/// Widgets may be nested. A container's
/// [`min_height`](Self::min_height), [`desired_height`](Self::desired_height),
/// and [`max_height`](Self::max_height) are the sums of its children's
/// answers; width travels down as the already-reduced inner width, while
/// height travels up. Layout is driven by a shared recursive engine over a
/// slice of `&mut dyn LiveAreaWidget`.
pub trait LiveAreaWidget {
    /// The fewest rows this widget can tolerate at the given width and render
    /// context. This is the floor the priority system shrinks down to.
    fn min_height(&self, width: u16, ctx: &RenderContext) -> u16;

    /// Whether this widget may absorb leftover rows in the expand pass.
    /// Defaults to `false`.
    fn flexible(&self, _ctx: &RenderContext) -> bool {
        false
    }

    /// Bring this widget's buffer into its final state for the frame. This
    /// is the single place content is mutated before measurement: the
    /// transcript rebuilds a dirty response region into its FIFO and
    /// finalizes its embedded streaming children. Defaults to a no-op.
    fn finalize(&mut self, _width: u16) {}

    /// Render this widget into `area`. This is paint-only: overflow is
    /// reported separately via [`take_overflow`](Self::take_overflow).
    fn render(&mut self, area: Rect, buf: &mut Buffer, ctx: &RenderContext);

    /// Drain and return any lines that do not fit in `available_rows` at
    /// the given width. The widget decides what happens to its head.
    fn take_overflow(
        &mut self,
        _available_rows: u16,
        _width: u16,
        _ctx: &RenderContext,
    ) -> Vec<Line<'static>> {
        Vec::new()
    }

    /// Short, stable label for telemetry. Concrete widgets that benefit
    /// from a stable name override this; the fallback is the full type
    /// path, which is unique but verbose.
    #[cfg(feature = "telemetry")]
    fn name(&self) -> &'static str {
        std::any::type_name::<Self>()
    }

    /// Layout priority when the viewport is too short for every widget's
    /// requested height. **Lower value is downsized first.** The input bar
    /// returns the highest value so it is the last widget to lose rows.
    fn size_priority(&self) -> i32 {
        0
    }

    /// The height this widget *wants* at the given width, given the current
    /// render context. Flexible widgets distinguish "how much I want" from
    /// "how little I can tolerate" (their minimum height): the desired
    /// height is what they report when space is plentiful, while the
    /// minimum is what they shrink down to when space is contested. Defaults
    /// to the widget's minimum height.
    fn desired_height(&self, width: u16, ctx: &RenderContext) -> u16 {
        self.min_height(width, ctx)
    }

    /// Ordering for committing overflow to scrollback. **Lower value is
    /// committed first.** Only the transcript produces overflow today, but
    /// the integer gives the shared engine a deterministic ordering if more
    /// than one widget ever does.
    fn overflow_priority(&self) -> i32 {
        0
    }

    /// The maximum height this widget may be allocated, as a first-class
    /// layout constraint. Defaults to `u16::MAX` (uncapped). The input bar
    /// caps at 5 rows, and a streaming widget caps at its title rows plus
    /// the stream row cap.
    fn max_height(&self, _width: u16, _ctx: &RenderContext) -> u16 {
        u16::MAX
    }
}

/// The transcript: a single styled FIFO plus the current turn's draft state.
///
/// The FIFO is the only overflow producer in the widget model. The live
/// tool-output bands are nested [`StreamingWidget`] children laid out inside
/// the height the outer engine allocates to the transcript; the transcript
/// paints top-to-bottom the pre-tool FIFO head, FIFO tool-call events, live
/// tool output, then the streaming-response tail. The FIFO head drains into
/// terminal scrollback when the combined content exceeds the region's height.
/// The live reasoning stream is owned by the typed scene as a top-level
/// bottom band. At turn finish only its title line is committed through
/// [`Self::commit_reasoning_title`]; the reasoning body is display-only and
/// cleared with the live band.
pub struct TranscriptWidget {
    /// The single styled FIFO — the only transcript content that overflows.
    scrollable: LineBuffer,
    /// The current turn's ephemeral live tool-output streams, keyed by
    /// tool-call id. A stream is created lazily on its first output chunk and
    /// removed when its tool commits.
    tools: BTreeMap<String, StreamingWidget>,
    /// Formatted tool call (`format_tool_call` output) for each live stream.
    tool_calls_by_id: HashMap<String, String>,
    /// Tool-call ids already committed to the FIFO, guaranteeing exactly-once
    /// representation even if a duplicate completion event arrives.
    committed_tool_ids: HashSet<String>,
    /// Formatted tool calls from `TurnComplete` still awaiting their result.
    /// ToolResult events remove entries as they commit; anything left when
    /// the turn finishes is reconciled so a dropped completion event cannot
    /// silently lose a tool's permanent entry.
    pending_tool_calls: Vec<String>,
    /// Committed formatted tool calls that have not yet been matched against
    /// a `TurnComplete` entry. Counts make duplicate identical calls safe:
    /// when a later `TurnComplete` arrives it consumes these before adding a
    /// new pending entry.
    committed_unmatched: HashMap<String, usize>,
    /// Raw response accumulator (for reconciliation).
    response_accumulator: String,
    /// Render execution output as literal line records rather than Markdown.
    response_is_literal: bool,
    /// FIFO index where the current turn starts (the pinned boundary).
    turn_start: Option<usize>,
    /// FIFO index where the response region starts.
    response_start: Option<usize>,
    /// FIFO index where the rendered prompt ends (one past the last prompt
    /// line). When the response boundary has been clamped by overflow this
    /// stays behind as a lower bound so tool lines can never be inserted
    /// into the prompt region.
    prompt_end: usize,
    /// FIFO index of the turn separator rule (regenerated at `finalize`
    /// width so the glint rule spans the full content width).
    separator_index: Option<usize>,
    /// Last-known content width (from `finalize`), used to size rules when
    /// the response region is rebuilt outside a finalize pass.
    last_width: u16,
    /// Whether the response region needs re-rendering into the FIFO.
    response_dirty: bool,
    /// Number of rendered response lines already committed to terminal
    /// scrollback. When the response region is rebuilt, these leading lines
    /// are skipped so drained content is never emitted twice.
    response_drained_lines: usize,
    /// Number of response-accumulator chars already sealed into the FIFO
    /// (at tool boundaries). [`reconcile_response`] skips this prefix so the
    /// sealed text is never duplicated.
    sealed_response_len: usize,
    /// Cached wrapped desired height `(width, height)` for the FIFO,
    /// invalidated whenever the FIFO, accumulator, or width changes.
    desired_cache: Cell<Option<(u16, u16)>>,
}

impl TranscriptWidget {
    /// Shared row cap for the live streaming bands and their committed
    /// tails: reasoning band height, live tool slot height, and committed
    /// reasoning/tool tail length.
    pub(crate) const STREAM_MAX_ROWS: u16 = 5;

    pub fn new() -> Self {
        Self {
            scrollable: LineBuffer::new(),
            tools: BTreeMap::new(),
            tool_calls_by_id: HashMap::new(),
            committed_tool_ids: HashSet::new(),
            pending_tool_calls: Vec::new(),
            committed_unmatched: HashMap::new(),
            response_accumulator: String::new(),
            response_is_literal: false,
            turn_start: None,
            response_start: None,
            prompt_end: 0,
            separator_index: None,
            last_width: 40,
            response_dirty: false,
            response_drained_lines: 0,
            sealed_response_len: 0,
            desired_cache: Cell::new(None),
        }
    }

    /// Invalidate the cached desired height after any content mutation.
    fn invalidate_desired_cache(&self) {
        self.desired_cache.set(None);
    }

    /// Append live tool output (may be a partial chunk) to the stream for
    /// the given tool-call id, creating the stream lazily on first use.
    ///
    /// On first chunk for a new tool, the response accumulator is sealed
    /// into the FIFO so model text that arrived before this tool call
    /// appears before the tool's `◆` line in the final transcript.
    pub fn push_tool_output_chunk(&mut self, id: &str, call: &str, text: &str) {
        if (id.is_empty() && call.is_empty()) || self.committed_tool_ids.contains(id) {
            return;
        }
        // Seal the response accumulator on first chunk so text that
        // arrived before this tool call appears before the tool's ◆ line.
        if !self.tools.contains_key(id) {
            self.seal_response();
        }
        let stream = self
            .tools
            .entry(id.to_string())
            .or_insert_with(|| StreamingWidget::tool(Self::STREAM_MAX_ROWS));
        if !call.is_empty() {
            stream.set_title(call);
        }
        stream.push_text(text);
        self.tool_calls_by_id
            .insert(id.to_string(), call.to_string());
    }

    /// Push live progress from a running Task tool (Scout/Implement/Fork)
    /// into a transcript slot keyed by the parent tool-call id. Creates or
    /// updates a [`StreamingWidget`] that renders its title even when the
    /// body is empty (like the reasoning band) and retains its tail for the
    /// eventual [`commit_tool_result`](Self::commit_tool_result) commit.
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
        if parent_id.is_empty() || self.committed_tool_ids.contains(parent_id) {
            return;
        }
        // Seal the response accumulator on first push so response text that
        // arrived before this task slot appears before it in the transcript.
        if !self.tools.contains_key(parent_id) {
            self.seal_response();
        }
        let stream = self.tools.entry(parent_id.to_string()).or_insert_with(|| {
            // Same configuration as a tool stream but renders its title
            // live so the task kind + token stats are always visible.
            StreamingWidget::tool(Self::STREAM_MAX_ROWS).render_title_when_empty()
        });
        // Title: kind prefix + formatted call, plus compact token stats when present.
        let stats_title = crate::tui::usage_title_part(stats, total);
        let base = if kind.is_empty() {
            call.to_string()
        } else if call.is_empty() {
            kind.to_string()
        } else {
            format!("{kind}: {call}")
        };
        let title = if stats.is_none() {
            base
        } else {
            format!("{base}  {stats_title}")
        };
        stream.set_title(&title);
        if !reasoning.is_empty() {
            stream.push_text(reasoning);
        }
        if !text.is_empty() {
            stream.push_text(text);
        }
        self.tool_calls_by_id
            .insert(parent_id.to_string(), call.to_string());
    }

    /// Reconcile an authoritative result with potentially incomplete live output.
    /// Nonempty output replaces chunk history; an empty result preserves it.
    /// Keep the live title (including Task progress stats) when available.
    pub fn reconcile_tool_result(&mut self, id: &str, call: &str, output: &str) {
        if (id.is_empty() && call.is_empty()) || self.committed_tool_ids.contains(id) {
            return;
        }
        if !output.is_empty() {
            if !self.tools.contains_key(id) {
                self.seal_response();
            }
            let title = self
                .tools
                .get(id)
                .and_then(StreamingWidget::title)
                .filter(|title| !title.is_empty())
                .unwrap_or(call)
                .to_string();
            let mut stream = StreamingWidget::tool(Self::STREAM_MAX_ROWS);
            stream.set_title(&title);
            stream.push_text(output);
            self.tools.insert(id.to_string(), stream);
        }
        self.commit_tool_result(id, call);
    }

    /// Commit a finished tool call into the transcript's permanent tool
    /// segment. Every tool — streaming or not — creates (or reuses) a
    /// [`StreamingWidget`] and commits via [`commit_tool_stream_block`]
    /// so the `◆` title-plus-tail block is uniform. Non-streaming tools
    /// with an empty body commit a title-only block. Each tool commits at
    /// most once, even if a completion event is repeated.
    pub fn commit_tool_result(&mut self, id: &str, call: &str) {
        if id.is_empty() && call.is_empty() {
            return;
        }
        if self.committed_tool_ids.contains(id) {
            return;
        }
        if !id.is_empty() {
            self.committed_tool_ids.insert(id.to_string());
        }
        self.note_committed_call(call);

        let stream = if let Some(stream) = self.tools.remove(id) {
            self.tool_calls_by_id.remove(id);
            stream
        } else if !call.is_empty() {
            // Non-streaming tool: seal the accumulator so text that
            // arrived before this tool call appears before the ◆ block.
            self.seal_response();
            Self::title_only_tool(call)
        } else {
            return;
        };
        self.commit_tool_stream_block(stream);
    }

    /// Seed the current turn's tool-call list for end-of-turn reconciliation.
    /// Every tool participates uniformly. Later `TurnComplete` events merge
    /// into the existing list, consuming any already-committed result first
    /// so exactly-once holds regardless of whether the result or the
    /// completion event arrived first.
    pub fn reconcile_tool_calls(&mut self, calls: &[String]) {
        for call in calls {
            if let Some(count) = self.committed_unmatched.get_mut(call) {
                if *count > 0 {
                    *count -= 1;
                    continue;
                }
            }
            self.pending_tool_calls.push(call.clone());
        }
        self.committed_unmatched.retain(|_, count| *count > 0);
    }

    /// Clear every live tool stream at a turn boundary.
    pub fn clear_tool_output(&mut self) {
        self.clear_live_tools();
    }

    fn clear_live_tools(&mut self) {
        for stream in self.tools.values_mut() {
            stream.clear();
        }
        self.tools.clear();
        self.tool_calls_by_id.clear();
    }

    fn clear_tool_state(&mut self) {
        self.clear_live_tools();
        self.committed_tool_ids.clear();
        self.pending_tool_calls.clear();
        self.committed_unmatched.clear();
    }

    /// Account for a committed tool result in the reconciliation multiset.
    ///
    /// If a `TurnComplete` already seeded this formatted call, consume that
    /// pending entry. Otherwise remember it so a later `TurnComplete` does
    /// not re-add an already-committed tool as pending.
    fn note_committed_call(&mut self, call: &str) {
        if let Some(pos) = self.pending_tool_calls.iter().position(|c| c == call) {
            self.pending_tool_calls.remove(pos);
        } else if !call.is_empty() {
            *self
                .committed_unmatched
                .entry(call.to_string())
                .or_insert(0) += 1;
        }
    }

    /// Commit any tool calls still pending when the turn finishes. ToolResult
    /// events normally commit each call as it completes; this safety net keeps
    /// a bounded-event-channel drop from silently losing a permanent entry.
    fn reconcile_pending_tools(&mut self) {
        let pending = std::mem::take(&mut self.pending_tool_calls);
        for call in pending {
            let stream_id = self.tools.iter().find_map(|(stream_id, _)| {
                self.tool_calls_by_id
                    .get(stream_id)
                    .is_some_and(|stream_call| stream_call == &call)
                    .then_some(stream_id.clone())
            });
            if let Some(stream_id) = stream_id {
                let stream = self.tools.remove(&stream_id).unwrap();
                self.committed_tool_ids.insert(stream_id.clone());
                self.tool_calls_by_id.remove(&stream_id);
                self.commit_tool_stream_block(stream);
            } else if !call.is_empty() {
                self.seal_response();
                self.commit_tool_stream_block(Self::title_only_tool(&call));
            }
        }
    }

    /// Build a committed tool-stream block: flush the trailing partial,
    /// prepend the stream's own title row (matching the live header exactly),
    /// then append the retained tail capped at the shared stream row count.
    /// Tool streams commit their title even when the body is empty; every
    /// other stream collapses entirely when empty so it never emits a stray
    /// header. Retained logical lines are expanded into pre-wrapped physical
    /// rows at the FIFO's inner body width before insertion.
    fn commit_stream_block(&mut self, mut stream: StreamingWidget) -> Vec<Line<'static>> {
        stream.flush();
        let rendered = stream.commit_lines();
        let title = stream.title_line();
        if rendered.is_empty() && (title.is_none() || !stream.retain_title_when_empty) {
            return Vec::new();
        }

        let mut block: Vec<Line<'static>> = Vec::new();
        if let Some(title) = title {
            block.push(title);
        }
        let width = self.last_width.saturating_sub(1);
        let body_width = width.saturating_sub(stream.body_indent);
        if body_width > 0 {
            let window = tail_window(&rendered, body_width, Self::STREAM_MAX_ROWS as usize);
            block.extend(Self::expand_stream_tail(
                &rendered[window.start..],
                width,
                stream.body_indent,
            ));
        }
        block
    }

    /// Expand retained logical stream lines into pre-wrapped physical rows.
    ///
    /// Each logical line is wrapped at the FIFO's inner body width by
    /// ratatui's `Paragraph::wrap(Wrap { trim: false })` path, then every
    /// physical row is prefixed with the same body gutter the live renderer
    /// reserves. All physical rows of the selected logical lines are kept;
    /// `tail_window` alone enforces the `STREAM_MAX_ROWS` budget when it
    /// chooses the logical tail.
    fn expand_stream_tail(
        lines: &[Line<'static>],
        fifo_width: u16,
        body_indent: u16,
    ) -> Vec<Line<'static>> {
        let body_width = fifo_width.saturating_sub(body_indent);
        if body_width == 0 || lines.is_empty() {
            return Vec::new();
        }

        let mut rows = Vec::new();
        for line in lines {
            let line_rows = line_wrapped_height(line, body_width);
            if line_rows == 0 {
                continue;
            }
            let render_area = Rect::new(0, 0, body_width, line_rows as u16);
            let mut render_buf = Buffer::empty(render_area);
            Paragraph::new(vec![line.clone()])
                .wrap(Wrap { trim: false })
                .render(render_area, &mut render_buf);
            for y in 0..line_rows {
                rows.push(Self::indent_rendered_row(
                    &render_buf,
                    y as u16,
                    body_width,
                    body_indent,
                ));
            }
        }

        rows
    }

    /// Rebuild one physical row rendered into `render_buf`, reserving the
    /// left body gutter and keeping the row's ratatui-wrapped styling.
    fn indent_rendered_row(
        render_buf: &Buffer,
        y: u16,
        body_width: u16,
        body_indent: u16,
    ) -> Line<'static> {
        let mut spans = Vec::new();
        if body_indent > 0 {
            spans.push(Span::raw(" ".repeat(body_indent as usize)));
        }

        // Drop trailing cells that `Buffer::empty` left untouched (empty
        // cells carry `Color::Reset` and no modifiers) so short committed
        // lines do not carry a full-width pad of blank cells. The stream
        // stylers always set a non-reset foreground, so reset foreground is
        // unambiguously an unpainted cell for this path.
        let mut end = body_width;
        while end > 0 {
            let cell = &render_buf[(end - 1, y)];
            if cell.symbol() == " "
                && cell.fg == Color::Reset
                && cell.bg == Color::Reset
                && cell.modifier.is_empty()
            {
                end -= 1;
            } else {
                break;
            }
        }

        for x in 0..end {
            let cell = &render_buf[(x, y)];
            if cell.symbol().is_empty() {
                continue;
            }
            spans.push(Span::styled(cell.symbol().to_string(), cell.style()));
        }
        Line::from(spans)
    }

    /// Commit a finished tool stream as title + retained tail above the
    /// streaming response region.
    fn commit_tool_stream_block(&mut self, stream: StreamingWidget) {
        let block = self.commit_stream_block(stream);
        self.insert_tool_lines(block);
    }

    /// Create a title-only [`StreamingWidget`] for a tool that produced no
    /// body output (e.g. Read, Edit, Write, Glob, Grep).
    fn title_only_tool(call: &str) -> StreamingWidget {
        let mut stream = StreamingWidget::tool(Self::STREAM_MAX_ROWS);
        stream.set_title(call);
        stream.flush();
        stream
    }

    /// Seal the response accumulator: rebuild any accumulated model text
    /// into the FIFO, clear the accumulator, and advance `response_start`
    /// past the committed lines so subsequent tool blocks appear below the
    /// text that arrived before them and the sealed prefix is never
    /// duplicated by a later [`reconcile_response`].
    fn seal_response(&mut self) {
        if self.response_accumulator.is_empty() {
            return;
        }
        self.sealed_response_len = self
            .sealed_response_len
            .saturating_add(self.response_accumulator.len());
        self.response_dirty = true;
        self.rebuild_response();
        self.response_accumulator.clear();
        self.response_start = Some(self.scrollable.len());
        self.response_drained_lines = 0;
    }

    /// Commit the reasoning stream's title line as the final FIFO line of
    /// the finished turn.
    ///
    /// The stream's body is intentionally discarded: live reasoning is
    /// display-only and never enters the transcript FIFO or terminal
    /// scrollback. Call this only after [`Self::finish_turn`] has rebuilt
    /// the response and reconciled pending tool results, so no later
    /// pipeline step can truncate or reorder the title.
    pub fn commit_reasoning_title(&mut self, stream: StreamingWidget) {
        let Some(title) = stream.title_line() else {
            return;
        };
        self.invalidate_desired_cache();
        self.scrollable.push(title);
    }

    /// Insert tool lines above the streaming response region, even when an
    /// observed execution has no operator prompt or pinned turn boundary.
    fn insert_tool_lines(&mut self, lines: Vec<Line<'static>>) {
        if lines.is_empty() {
            return;
        }
        self.invalidate_desired_cache();
        let idx = self
            .response_start
            .unwrap_or(self.scrollable.len())
            .max(self.prompt_end);
        let mut inserted = 0usize;
        for line in lines {
            self.scrollable.insert(idx + inserted, line);
            inserted += 1;
        }
        self.response_start = Some(idx + inserted);
    }

    /// Append a system message. When a turn is active, the message is
    /// inserted before the pinned turn; otherwise it is appended with
    /// blank-line padding from the previous entry.
    pub fn push_transcript_line(&mut self, line: String) {
        self.invalidate_desired_cache();
        let styled = Line::from(Span::styled(line, Style::default().fg(DEFAULT_THEME.text)));
        self.push_styled_line(styled);
    }

    /// Push a pre-styled line into the FIFO with the same insertion logic
    /// as `push_transcript_line`.
    pub fn push_styled_line(&mut self, styled: Line<'static>) {
        self.push_styled_block(vec![styled]);
    }

    /// Append a block of pre-styled lines with the same insertion logic as
    /// `push_styled_line`, but applying the blank-line padding exactly once
    /// before the first line of the block. Lines within the block are
    /// appended contiguously (no blank lines between them), and the blank
    /// separator inserted during an active turn is placed after the block.
    pub fn push_styled_block(&mut self, block: Vec<Line<'static>>) {
        self.invalidate_desired_cache();
        if block.is_empty() {
            return;
        }
        match self.turn_start {
            Some(t) => {
                let mut inserted = 0usize;
                for styled in block {
                    self.scrollable.insert(t + inserted, styled);
                    inserted += 1;
                }
                if t > 0 {
                    self.scrollable.insert(t + inserted, Line::from(""));
                    inserted += 1;
                }
                self.turn_start = Some(t + inserted);
                self.prompt_end += inserted;
                if let Some(r) = &mut self.response_start {
                    *r += inserted;
                }
            }
            // Observed streams can have a response without an operator prompt.
            // Keep system notices outside the region replaced by response rebuilds.
            None if self.response_start.is_some() => self.insert_tool_lines(block),
            None => {
                if !self.scrollable.is_empty() {
                    self.scrollable.push(Line::from(""));
                    self.scrollable.push(Line::from(""));
                }
                for styled in block {
                    self.scrollable.push(styled);
                }
            }
        }
    }

    /// Insert a tool-call line into the active turn, directly above the
    /// streaming response region. Tool lines stack contiguously (no blank-line
    /// padding) and must survive response rebuilds and reconciliations, so
    /// they are inserted at the response-boundary marker, clamped to be no
    /// earlier than the end of the rendered prompt, and that marker is
    /// advanced past the inserted line.
    ///
    /// Outside a turn (degenerate — tool calls only arrive during a turn) the
    /// line is appended as ordinary styled scrollback content.
    /// Insert a single bare tool-call line into the active turn.
    #[cfg(test)]
    pub fn push_tool_line(&mut self, name: &str) {
        let line = tool_chrome_line(&format!("{} ", glyph::DIAMOND), name);
        self.invalidate_desired_cache();
        match self.turn_start {
            Some(_) => self.insert_tool_lines(vec![line]),
            None => {
                self.push_styled_line(line);
            }
        }
    }

    /// Append a block of system messages with the default body text style,
    /// forwarding to [`push_styled_block`](Self::push_styled_block).
    pub fn push_transcript_block(&mut self, block: Vec<String>) {
        let styled = block
            .into_iter()
            .map(|line| Line::from(Span::styled(line, Style::default().fg(DEFAULT_THEME.text))))
            .collect();
        self.push_styled_block(styled);
    }

    /// Start a new turn with the given prompt: push a separator rule and the
    /// markdown-rendered prompt, then pin the turn start. Any reasoning from
    /// the previous turn is cleared before the new turn begins.
    pub fn submit_prompt(&mut self, prompt: String) {
        self.invalidate_desired_cache();
        self.clear_tool_state();
        let mut sep_index = None;
        if !self.scrollable.is_empty() {
            // Placeholder width; regenerated at `finalize` with the real
            // content width.
            self.scrollable.push(Line::from(Span::styled(
                "─".repeat(40),
                Style::default().fg(DEFAULT_THEME.separator),
            )));
            sep_index = Some(self.scrollable.len() - 1);
        }
        // Pin the turn at the first prompt line, so the leading separator
        // (which belongs to the *previous* turn) may still overflow.
        let start = self.scrollable.len();
        // The prompt prefix (▍ + » ) adds 3 cells; subtract those plus
        // the transcript's 1-cell outer margin so thematic breaks and
        // fenced-code borders never exceed the inner content width.
        for line in render_prompt(&prompt, self.last_width.saturating_sub(4)) {
            self.scrollable.push(line);
        }
        self.turn_start = Some(start);
        self.prompt_end = self.scrollable.len();
        self.separator_index = sep_index;
        self.response_start = None;
        self.response_accumulator.clear();
        self.response_is_literal = false;
        self.response_dirty = false;
        self.response_drained_lines = 0;
    }

    /// Append streaming response text.
    pub fn push_response(&mut self, text: &str) {
        self.invalidate_desired_cache();
        if self.response_start.is_none() {
            self.response_start = Some(self.scrollable.len());
        }
        self.response_accumulator.push_str(text);
        // Keep the drained-line watermark: appended text re-renders the full
        // accumulator, but the lines already committed to scrollback stay
        // committed and must not be emitted again.
        self.response_dirty = true;
    }

    /// Append one execution-output line record, restoring its newline.
    /// Empty records remain visible blank rows; stderr retains its buffer prefix.
    pub fn push_exec_output_record(&mut self, text: &str, is_stderr: bool) {
        self.response_is_literal = true;
        let prefix = if is_stderr { "stderr: " } else { "" };
        self.push_response(&format!("{prefix}{text}\n"));
    }

    /// Replace the entire response text.
    pub fn replace_response(&mut self, text: &str) {
        self.invalidate_desired_cache();
        if self.response_start.is_none() {
            self.response_start = Some(self.scrollable.len());
        }
        self.response_accumulator.clear();
        self.response_accumulator.push_str(text);
        self.response_dirty = true;
        self.response_drained_lines = 0;
        self.sealed_response_len = 0;
    }

    /// Whether the streaming response is empty.
    pub fn response_is_empty(&self) -> bool {
        self.response_accumulator.is_empty()
    }

    /// Borrow the raw response accumulator.
    #[cfg(test)]
    pub fn response_accumulator(&self) -> &str {
        &self.response_accumulator
    }

    /// Snap an offset to the nearest valid UTF-8 char boundary at or
    /// after it, never before it. Offsets beyond the string's length are
    /// clamped to the length.
    fn ceil_char_boundary(text: &str, offset: usize) -> usize {
        if offset >= text.len() {
            return text.len();
        }
        let mut boundary = offset;
        while !text.is_char_boundary(boundary) {
            boundary += 1;
        }
        boundary
    }

    /// Reconcile the streamed response against authoritative full text.
    pub fn reconcile_response(&mut self, text: &str) {
        // Snap sealed_response_len to a valid UTF-8 char boundary in
        // `text`, only forward (never backward). The accumulator-length-
        // based offset may not coincide with a char boundary in the
        // authoritative text when their byte layouts diverge.
        let text = if self.sealed_response_len > 0 {
            if self.sealed_response_len >= text.len() {
                return;
            }
            let offset = Self::ceil_char_boundary(text, self.sealed_response_len);
            &text[offset..]
        } else {
            text
        };
        if text.is_empty() {
            return;
        }
        self.invalidate_desired_cache();

        if self.response_accumulator.ends_with(text) {
            return;
        }

        if self.response_start.is_none() {
            self.response_start = Some(self.scrollable.len());
        }

        if self.response_accumulator.is_empty() {
            self.response_accumulator.push_str(text);
            self.response_dirty = true;
            return;
        }

        // Walk char boundaries only (never slice mid-codepoint), finding the
        // smallest start whose suffix is a prefix of `text` — i.e. the
        // largest overlap.
        let overlap = self
            .response_accumulator
            .char_indices()
            .map(|(i, _)| i)
            .chain(std::iter::once(self.response_accumulator.len()))
            .find(|&start| text.starts_with(&self.response_accumulator[start..]))
            .map(|start| self.response_accumulator.len() - start)
            .unwrap_or(0);
        self.response_accumulator
            .truncate(self.response_accumulator.len() - overlap);
        self.response_accumulator.push_str(text);
        self.response_dirty = true;
        // Reconcile rewrites the accumulated text, so the drained-line
        // watermark no longer maps to the repaired accumulator.
        self.response_drained_lines = 0;
    }

    /// Whether a current turn is active (pinned).
    pub fn has_current_turn(&self) -> bool {
        self.turn_start.is_some()
    }

    /// Unpin the current turn and clear its draft state. Pending tool results
    /// are reconciled and the dirty response region is rebuilt; reasoning is
    /// committed separately by the scene after this call returns so its title
    /// becomes the final FIFO line of the turn.
    pub fn finish_turn(&mut self) {
        self.reconcile_pending_tools();
        self.rebuild_response();
        self.invalidate_desired_cache();
        self.clear_tool_state();
        self.turn_start = None;
        self.response_start = None;
        self.prompt_end = 0;
        self.separator_index = None;
        self.response_dirty = false;
        self.response_accumulator.clear();
        self.response_is_literal = false;
        self.response_drained_lines = 0;
        self.sealed_response_len = 0;
    }

    /// Discard the current turn: truncate the FIFO back to the turn start
    /// and clear the draft state.
    pub fn clear_current_turn(&mut self) {
        self.invalidate_desired_cache();
        self.clear_tool_state();
        if let Some(t) = self.turn_start {
            self.scrollable.truncate(t);
            // The separator rule before the turn (pushed by `submit_prompt`)
            // is left behind by the truncation; drop it so Esc leaves no
            // stray rule.
            if t > 0 && self.scrollable.len() == t {
                if let Some(last) = self.scrollable.visible_lines().last() {
                    if is_separator_rule(last) {
                        self.scrollable.truncate(t - 1);
                    }
                }
            }
        }
        self.turn_start = None;
        self.response_start = None;
        self.prompt_end = 0;
        self.separator_index = None;
        self.response_dirty = false;
        self.response_accumulator.clear();
        self.response_is_literal = false;
        self.response_drained_lines = 0;
        self.sealed_response_len = 0;
    }

    /// Clear the scrollable FIFO.
    pub fn clear_scrollable(&mut self) {
        self.invalidate_desired_cache();
        self.clear_tool_state();
        self.scrollable.clear();
        self.turn_start = None;
        self.response_start = None;
        self.prompt_end = 0;
        self.separator_index = None;
        self.response_dirty = false;
        self.response_accumulator.clear();
        self.response_is_literal = false;
        self.response_drained_lines = 0;
    }

    /// Re-render the response region into the FIFO if dirty.
    fn rebuild_response(&mut self) {
        if !self.response_dirty {
            return;
        }
        self.invalidate_desired_cache();
        self.response_dirty = false;
        let start = self.response_start.unwrap_or(self.scrollable.len());
        self.scrollable.truncate(start);
        // Re-render the full accumulator so appended chunks merge into the
        // retained response instead of replacing it, but skip the leading
        // lines already committed to scrollback by overflow.
        let style = Style::default().fg(DEFAULT_THEME.text);
        let lines = if self.response_is_literal {
            // Every restored newline terminates a record, not an extra row.
            // Unlike `lines()`, splitting on '\n' also preserves literal CRs.
            self.response_accumulator
                .split_terminator('\n')
                .map(|record| Line::from(Span::styled(record.to_owned(), style)))
                .collect()
        } else {
            markdown::render(
                &self.response_accumulator,
                style,
                self.last_width.saturating_sub(1),
            )
        };
        for line in lines.into_iter().skip(self.response_drained_lines) {
            self.scrollable.push(line);
        }
    }

    /// Regenerate the turn separator at the current content width.
    fn rebuild_separator(&mut self, width: u16) {
        let Some(idx) = self.separator_index else {
            return;
        };
        let rule = motif::glint_rule(width.saturating_sub(1));
        if idx < self.scrollable.len() {
            self.scrollable.remove(idx);
            self.scrollable.insert(idx, rule);
        }
    }

    /// Wrapped height of the full FIFO at the given width. Measurement
    /// happens on finalized content, so no prediction of a dirty response
    /// region is needed. The transcript paints with a one-cell left margin,
    /// so measurement uses `width - 1`.
    fn fifo_desired_height(&self, width: u16) -> u16 {
        if let Some((w, h)) = self.desired_cache.get() {
            if w == width {
                return h;
            }
        }
        let h = (self.scrollable.wrapped_height(width).min(u16::MAX as usize)) as u16;
        self.desired_cache.set(Some((width, h)));
        h
    }

    /// Wrapped height of the composite transcript: the FIFO plus every live
    /// tool stream's desired height (each child caps itself at its row cap).
    fn desired_height(&self, width: u16, ctx: &RenderContext) -> u16 {
        let inner = width.saturating_sub(1);
        let fifo = self.fifo_desired_height(inner);
        fifo.saturating_add(self.tools_desired_height(inner, ctx))
    }

    fn tools_desired_height(&self, width: u16, ctx: &RenderContext) -> u16 {
        self.tools.values().fold(0u16, |acc, stream| {
            acc.saturating_add(stream.desired_height(width, ctx))
        })
    }

    fn tools_min_height(&self, width: u16, ctx: &RenderContext) -> u16 {
        self.tools.values().fold(0u16, |acc, stream| {
            acc.saturating_add(stream.min_height(width, ctx))
        })
    }

    /// Drain the head of the transcript FIFO that does not fit in
    /// `available_rows`. Live tool streams are allocated first with a flat
    /// sum of their desired heights, then the FIFO is drained
    /// unconditionally: an in-progress turn overflows into terminal
    /// scrollback exactly like completed history. Tool output is never
    /// returned as overflow. The tool budget is capped at one row below
    /// `available_rows` to guarantee at least one FIFO row survives.
    pub fn take_overflow(
        &mut self,
        available_rows: u16,
        width: u16,
        ctx: &RenderContext,
    ) -> Vec<Line<'static>> {
        self.invalidate_desired_cache();
        let inner = width.saturating_sub(1);
        let tool_budget = available_rows.saturating_sub(1);
        let tool_rows = self
            .tools
            .values()
            .fold(0u16, |acc, stream| {
                acc.saturating_add(stream.desired_height(inner, ctx))
            })
            .min(tool_budget);
        let fifo_rows = available_rows.saturating_sub(tool_rows);
        let (_overflow_rows, overflow_lines): (_, Vec<_>) =
            split_overflow(&self.scrollable, fifo_rows, inner);
        if overflow_lines.is_empty() {
            return Vec::new();
        }

        let drained = overflow_lines.len();
        // Count the drained lines that belonged to the response region so a
        // later rebuild skips them instead of emitting them to scrollback a
        // second time.
        let response_start_old = self.response_start.unwrap_or(self.scrollable.len());
        self.response_drained_lines += drained.saturating_sub(response_start_old);
        self.scrollable.drain_head(drained);
        if let Some(t) = &mut self.turn_start {
            *t = t.saturating_sub(drained);
        }
        if let Some(r) = &mut self.response_start {
            *r = r.saturating_sub(drained);
        }
        self.prompt_end = self.prompt_end.saturating_sub(drained);
        if let Some(s) = &mut self.separator_index {
            if *s < drained {
                // The separator was drained; drop the index so a later
                // `finalize` cannot overwrite a real transcript line.
                self.separator_index = None;
            } else {
                *s -= drained;
            }
        }
        overflow_lines
    }
}

impl Default for TranscriptWidget {
    fn default() -> Self {
        Self::new()
    }
}

/// Whether a line is the turn separator rule (a single span of rule glyphs).
fn is_separator_rule(line: &Line<'static>) -> bool {
    line.spans.len() == 1
        && !line.spans[0].content.is_empty()
        && line.spans[0]
            .content
            .chars()
            .all(|c| c == '─' || c == '═' || c == '◆')
}

/// Render a prompt as markdown with a two-tone `» ` chevron on the first
/// line and continuation lines indented. `rule_width` is the content width
/// used to size any thematic breaks or fenced-code borders in the prompt.
fn render_prompt(prompt: &str, rule_width: u16) -> Vec<Line<'static>> {
    let marker_style = Style::default()
        .fg(DEFAULT_THEME.prompt_marker)
        .bg(DEFAULT_THEME.prompt_bg);
    let text_style = Style::default()
        .fg(DEFAULT_THEME.prompt_text)
        .bg(DEFAULT_THEME.prompt_bg)
        .add_modifier(Modifier::BOLD);
    let margin_style = Style::default()
        .fg(DEFAULT_THEME.prompt_margin)
        .bg(DEFAULT_THEME.prompt_bg);

    // Render the prompt once, as a single markdown document. A bare newline
    // is preserved as a hard line break (the prompt is what the user typed),
    // blank lines remain paragraph separators, and multi-line constructs such
    // as fenced code blocks still parse as one unit.
    let rendered = markdown::render_preserving_breaks(prompt, text_style, rule_width);
    if rendered.is_empty() {
        // Empty and whitespace-only prompts still show the first-line marker.
        return vec![Line::from(vec![
            Span::styled("▍", margin_style),
            Span::styled("» ", marker_style),
        ])];
    }

    let mut out = Vec::with_capacity(rendered.len());
    for (index, line) in rendered.into_iter().enumerate() {
        let mut spans = Vec::with_capacity(line.spans.len() + 2);
        if index == 0 {
            spans.push(Span::styled("▍", margin_style));
            spans.push(Span::styled("» ", marker_style));
        } else {
            spans.push(Span::styled(" ", margin_style));
            spans.push(Span::styled("  ", marker_style));
        }
        spans.extend(line.spans);
        out.push(Line::from(spans));
    }
    out
}

/// A single reasoning line: nickel italic text. The four-space body indent
/// is reserved by [`StreamingWidget`] as a layout gutter, not baked into the
/// line text.
fn reasoning_line(text: &str) -> Line<'static> {
    Line::from(vec![Span::styled(
        text.to_string(),
        Style::default()
            .fg(DEFAULT_THEME.subtle)
            .add_modifier(Modifier::ITALIC),
    )])
}

/// Chrome-prefixed live header/body line matching the transcript's tool-event
/// styling: colored prefix + nickel italic text.
fn tool_chrome_line(prefix: &str, text: &str) -> Line<'static> {
    Line::from(vec![
        Span::styled(
            prefix.to_string(),
            Style::default().fg(DEFAULT_THEME.chrome),
        ),
        Span::styled(
            text.to_string(),
            Style::default()
                .fg(DEFAULT_THEME.subtle)
                .add_modifier(Modifier::ITALIC),
        ),
    ])
}

/// Chrome/gold reasoning header, kept separate from the shared tool-header
/// styling. The `◈` glyph prefix stays in its own span and the title label
/// is rendered in gold bold so it reads as a prominent art-deco header above
/// the dim italic reasoning body.
fn reasoning_chrome_line(prefix: &str, text: &str) -> Line<'static> {
    Line::from(vec![
        Span::styled(
            prefix.to_string(),
            Style::default().fg(DEFAULT_THEME.chrome),
        ),
        Span::styled(
            text.to_string(),
            Style::default()
                .fg(DEFAULT_THEME.heading_primary)
                .add_modifier(Modifier::BOLD),
        ),
    ])
}

/// Streaming styler: reasoning lines are plain nickel-italic text. The
/// body indent is applied by [`StreamingWidget`] as a layout gutter.
fn reasoning_stream_line(text: &str, _index: usize) -> Line<'static> {
    reasoning_line(text)
}

/// Streaming styler: live tool output is ANSI-stripped before it is painted.
///
/// The tool slot's body indent is applied by [`StreamingWidget`] itself (via
/// its configured `body_indent` gutter); this styler only styles the raw
/// text.
fn tool_stream_line(text: &str, _index: usize) -> Line<'static> {
    Line::from(vec![Span::styled(
        strip_ansi(text),
        Style::default()
            .fg(DEFAULT_THEME.subtle)
            .add_modifier(Modifier::ITALIC),
    )])
}

/// Strip common ANSI control sequences from live tool output.
///
/// This is display-only tidying: the tool result returned to the model is
/// never passed through here. The stripper is deliberately simple — CSI,
/// OSC, and single-character escapes — and drops any trailing escape prefix
/// so an interrupted sequence cannot leak escape garbage into a rendered
/// line.
fn strip_ansi(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] != 0x1b {
            let ch = text[i..].chars().next().expect("valid utf-8 boundary");
            // Keep printable characters and tab; drop carriage returns and
            // other C0/C1 control characters so progress-style output cannot
            // become a single control-laden line or skew wrap math.
            if ch == '\t' || !ch.is_control() {
                out.push(ch);
            }
            i += ch.len_utf8();
            continue;
        }
        if i + 1 >= bytes.len() {
            // Trailing escape prefix; drop it.
            break;
        }
        match bytes[i + 1] {
            b'[' => {
                i += 2;
                while i < bytes.len() && !(0x40..=0x7e).contains(&bytes[i]) {
                    i += 1;
                }
                if i < bytes.len() {
                    i += 1;
                }
            }
            b']' => {
                i += 2;
                while i < bytes.len() {
                    if bytes[i] == 0x07 {
                        i += 1;
                        break;
                    }
                    if bytes[i] == 0x1b && i + 1 < bytes.len() && bytes[i + 1] == b'\\' {
                        i += 2;
                        break;
                    }
                    i += 1;
                }
            }
            _ => {
                // A bare ESC plus the following character (for example ESC )
                // or ESC c); neither carries printable payload. Advance by the
                // following character's UTF-8 width so a raw ESC before a
                // multibyte character cannot split inside that character.
                i += 1;
                if i < bytes.len() {
                    let next = text[i..].chars().next().expect("valid utf-8 boundary");
                    i += next.len_utf8();
                }
            }
        }
    }
    out
}

/// Find a prefix of `buffer` that does not fit within `available_rows`.
///
/// The head is drained unconditionally; an in-progress turn is treated like
/// any other FIFO content. Returns the number of overflowing wrapped rows
/// and the actual head lines (in render order).
fn split_overflow(
    buffer: &LineBuffer,
    available_rows: u16,
    width: u16,
) -> (usize, Vec<Line<'static>>) {
    // Zero-area regions have no place to put overflow, and the transcript
    // may be collapsed by a very short viewport. Keep the FIFO intact in
    // those cases.
    if width == 0 || available_rows == 0 {
        return (0, Vec::new());
    }

    let available = available_rows as usize;
    let total = buffer.wrapped_height(width);
    if total <= available {
        return (0, Vec::new());
    }

    let lines = buffer.visible_lines();
    let mut dropped = 0usize;
    let mut drop_count = 0usize;
    // Drain the head until the remaining content fits, but never drain the
    // final line: a single line that wraps taller than the viewport must
    // stay in the FIFO so the tail-anchored renderer can show its wrapped
    // tail. Overflowing preceding lines is enough to make room.
    while total - dropped > available && drop_count + 1 < lines.len() {
        dropped += line_wrapped_height(&lines[drop_count], width);
        drop_count += 1;
    }

    if drop_count == 0 {
        return (0, Vec::new());
    }

    let overflow_lines = lines[..drop_count].to_vec();
    (dropped, overflow_lines)
}

/// Paint only the maintained wrapped tail of `lines` into `area` using
/// ratatui's own `Paragraph::scroll` vertical offset.
///
/// `visible_rows` is the tail window maintained by the widget, recomputed for
/// `width` by the caller. If the allocated area is taller than the maintained
/// window, `Paragraph::scroll` still starts at the requested offset and the
/// already-scrolled rows stay hidden; the extra area simply paints blank cells
/// below the tail.
fn render_scrolled_tail(
    lines: &[Line<'static>],
    area: Rect,
    buf: &mut Buffer,
    width: u16,
    visible_rows: usize,
) {
    let height = (visible_rows.min(area.height as usize)) as u16;
    if lines.is_empty() || width == 0 || height == 0 {
        return;
    }

    let total = wrapped_height(lines, width);
    let scroll = total.saturating_sub(height as usize).min(u16::MAX as usize) as u16;
    Paragraph::new(lines.to_vec())
        .wrap(Wrap { trim: false })
        .scroll((scroll, 0))
        .render(area, buf);
}

/// Paint only the maintained wrapped tail of `lines` into `area`.
///
/// `visible_rows` is the tail window maintained by the widget, recomputed for
/// `area.width` by the caller. Rendering exactly that window — rather than the
/// last `area.height` rows of the full content — keeps rows that were already
/// scrolled off hidden even when the allocated area is temporarily taller than
/// the requested height.
pub(crate) fn render_wrapped_tail(
    lines: &[Line<'static>],
    area: Rect,
    buf: &mut Buffer,
    visible_rows: usize,
) {
    // Clear the region first so a shorter frame cannot leave stale cells from
    // a previous, taller live tail.
    for y in 0..area.height {
        for x in 0..area.width {
            buf[(area.x + x, area.y + y)].reset();
        }
    }

    let height = (visible_rows.min(area.height as usize)) as u16;
    if lines.is_empty() || area.width == 0 || height == 0 {
        return;
    }

    let window = tail_window(lines, area.width, height as usize);
    if window.skip == 0 {
        Paragraph::new(lines.to_vec())
            .wrap(Wrap { trim: false })
            .render(area, buf);
        return;
    }

    // Render the tail slice into a scratch buffer tall enough to hold the
    // partial head plus the visible window, then copy the visible rows. The
    // scratch height is capped at `u16::MAX`; pathological single lines that
    // wrap past that many rows cannot be addressed by a `u16`-tall buffer,
    // and the copy loop below simply stops before the unavailable rows.
    let render_rows = (window.partial + height as usize).min(u16::MAX as usize) as u16;
    let render_area = Rect::new(0, 0, area.width, render_rows);
    let mut render_buf = Buffer::empty(render_area);
    Paragraph::new(lines[window.start..].to_vec())
        .wrap(Wrap { trim: false })
        .render(render_area, &mut render_buf);

    for y in 0..height {
        let Some(src_y) = window.partial.checked_add(y as usize) else {
            break;
        };
        if src_y > u16::MAX as usize || src_y >= render_rows as usize {
            break;
        }
        let src_y = src_y as u16;
        for x in 0..area.width {
            buf[(area.x + x, area.y + y)] = render_buf[(x, src_y)].clone();
        }
    }
}
/// Result of a recursive layout pass: allocated heights (in child order) and
/// priority-ordered overflow lines.
pub(crate) struct WidgetLayout {
    pub(crate) heights: Vec<u16>,
    pub(crate) overflow: Vec<(i32, Line<'static>)>,
}

/// The shared recursive layout engine.
///
/// This performs the measurement/allocate/drain portion of the frame over an
/// ordered slice of `&mut dyn LiveAreaWidget`:
///
/// 1. finalize every child at `width`,
/// 2. measure min/desired/max from finalized content,
/// 3. allocate viewport rows with priority-aware shrink/expand,
/// 4. drain each child's overflow, ordered by `overflow_priority`.
///
/// Painting is deliberately left to the caller only because containers such
/// as [`TranscriptWidget`] paint their children between bands that are not
/// themselves widgets. The returned `overflow` is sorted low-priority first.
pub(crate) fn layout_widgets(
    widgets: &mut [&mut dyn LiveAreaWidget],
    width: u16,
    viewport_rows: u16,
    ctx: &RenderContext,
) -> WidgetLayout {
    for w in widgets.iter_mut() {
        w.finalize(width);
    }

    let n = widgets.len();
    let mut min_heights = vec![0u16; n];
    let mut desired_heights = vec![0u16; n];
    let mut max_heights = vec![0u16; n];

    for (i, w) in widgets.iter().enumerate() {
        let h = w.min_height(width, ctx);
        let max = w.max_height(width, ctx);
        // Force the minimum into [0, max] so a widget whose minimum exceeds
        // its cap cannot drive below-minimum shrinking.
        min_heights[i] = h.min(max);
        max_heights[i] = max;
        // Clamp desired height to [min, max] so allocation honors both
        // bounds uniformly.
        desired_heights[i] = w.desired_height(width, ctx).max(h).min(max);
    }

    // Shrink pass: when the sum of desired heights exceeds the viewport,
    // shrink in ascending size_priority order (lowest first) from desired
    // down to minimum, then below minimum if still over budget. The total is
    // tracked in `u32` so uncapped desired heights cannot overflow a `u16`
    // sum before being clamped to the viewport.
    let mut heights = desired_heights.clone();
    let mut total: u32 = heights.iter().map(|&h| h as u32).sum();
    let rows = viewport_rows as u32;
    if total > rows {
        let mut order: Vec<usize> = (0..n).collect();
        order.sort_by_key(|&i| widgets[i].size_priority());
        for &i in &order {
            if total <= rows {
                break;
            }
            let excess = total - rows;
            let shrinkable = heights[i].saturating_sub(min_heights[i]) as u32;
            let shrink = shrinkable.min(excess);
            heights[i] -= shrink as u16;
            total -= shrink;
        }
        for &i in &order {
            if total <= rows {
                break;
            }
            let excess = total - rows;
            let shrink = (heights[i] as u32).min(excess);
            heights[i] -= shrink as u16;
            total -= shrink;
        }
    }

    // Expand pass: give remaining rows to the highest-priority flexible
    // widget.
    if total < rows {
        let remaining = (rows - total) as u16;
        let mut best: Option<usize> = None;
        let mut best_prio = i32::MIN;
        for (i, widget) in widgets.iter().enumerate() {
            if widget.flexible(ctx) && widget.size_priority() > best_prio {
                best_prio = widget.size_priority();
                best = Some(i);
            }
        }
        if let Some(i) = best {
            heights[i] += remaining;
        }
    }

    // Cap every allocated height at its widget's max so the expand pass
    // cannot exceed a first-class cap (e.g. the input bar's 5-row limit or a
    // streaming widget's row cap).
    for (i, height) in heights.iter_mut().enumerate() {
        *height = (*height).min(max_heights[i]);
    }

    #[cfg(feature = "telemetry")]
    {
        let segments: Vec<String> = widgets
            .iter()
            .enumerate()
            .map(|(i, w)| {
                format!(
                    "{} min={} desired={} max={} allocated={} flexible={} priority={}",
                    w.name(),
                    min_heights[i],
                    desired_heights[i],
                    max_heights[i],
                    heights[i],
                    w.flexible(ctx),
                    w.size_priority()
                )
            })
            .collect();
        log::info!("WIDGET_LAYOUT {}", segments.join("; "));
    }

    let mut overflow: Vec<(i32, Line<'static>)> = Vec::new();
    for (i, w) in widgets.iter_mut().enumerate() {
        let h = heights[i];
        let prio = w.overflow_priority();
        for line in w.take_overflow(h, width, ctx) {
            overflow.push((prio, line));
        }
    }
    overflow.sort_by_key(|(prio, _)| *prio);

    WidgetLayout { heights, overflow }
}

/// The shared streaming primitive for live tails.
///
/// A `StreamingWidget` owns a [`LineBuffer`] of completed styled lines plus a
/// trailing partial string, tail-anchors the visible portion with a
/// `scrolled` offset measured against `last_width`, and styles each logical
/// line with a caller-supplied styler (raw text + running line index →
/// styled [`Line`]). An optional owned title row may be set with
/// [`set_title`](Self::set_title); a title-row prefix and a left body gutter
/// are carried as configuration so callers can match the transcript's tool
/// chrome without hardcoding it in the styler. The stream trims its own head
/// to the configured row cap (lossy tail), collapses to zero when no stream
/// content is present, and never reports overflow.
pub struct StreamingWidget {
    lines: LineBuffer,
    partial: String,
    /// Number of completed lines pushed; passed to the styler as the running
    /// line index so a styler can alternate glyphs for free streaming motion.
    line_count: usize,
    /// Wrapped rows scrolled off the top of the current remaining live tail.
    /// This is measured against `last_width`, and only ever moves forward
    /// within a turn (allocation or width changes never reduce the hidden
    /// head window).
    scrolled: Cell<usize>,
    /// Width `scrolled` is expressed in. A width change re-anchors the
    /// visible tail at the same number of visible rows before updating this.
    last_width: Cell<u16>,
    styler: fn(&str, usize) -> Line<'static>,
    /// Optional title row text. `None` (or an empty title) renders no row.
    title: Option<String>,
    /// Prefix rendered before the title row (e.g. the `◆ ` tool chrome).
    title_prefix: String,
    /// Whether the title row is committed even when the body is empty. Tool
    /// streams keep their `◆` call title at commit time; the reasoning
    /// stream keeps the live stats title so no-body turns persist a line to
    /// scrollback.
    retain_title_when_empty: bool,
    /// Whether the title row is rendered live while the body is empty. Only
    /// the reasoning stats title opts into this; tool streams still collapse
    /// until commit so an idle tool call never allocates screen space.
    render_title_when_empty: bool,
    /// Left margin, in cells, reserved before both the title row and the
    /// body gutter (e.g. the one-cell chat inset so a top-level stream aligns
    /// with the transcript's own left margin).
    left_margin: u16,
    /// Left gutter, in cells, reserved before every streamed body line (e.g.
    /// a four-space indent for reasoning and tool output).
    body_indent: u16,
    /// Styler mapping (title prefix, title text) to the styled title
    /// [`Line`]. Defaults to the shared tool chrome `◆` header; the
    /// reasoning stream swaps in the gold/chrome `◈` header.
    title_styler: fn(&str, &str) -> Line<'static>,
    row_cap: u16,
    size_priority: i32,
    /// When true, the widget keeps a sliding tail of completed lines (capped
    /// at `row_cap` logical lines) for a later permanent commit. The live
    /// viewport may still trim its own head independently, so a transiently
    /// short allocation never shrinks the commit tail.
    retain_tail: bool,
    /// Completed lines reserved for a later commit, independent of the live
    /// viewport's head drain.
    retained_tail: LineBuffer,
}

impl StreamingWidget {
    pub fn new(styler: fn(&str, usize) -> Line<'static>, row_cap: u16, size_priority: i32) -> Self {
        Self {
            lines: LineBuffer::new(),
            partial: String::new(),
            line_count: 0,
            scrolled: Cell::new(0),
            last_width: Cell::new(0),
            styler,
            title: None,
            title_prefix: String::new(),
            retain_title_when_empty: false,
            render_title_when_empty: false,
            left_margin: 0,
            body_indent: 0,
            title_styler: tool_chrome_line,
            row_cap,
            size_priority,
            retain_tail: false,
            retained_tail: LineBuffer::new(),
        }
    }

    /// Configure this stream to retain a sliding commit tail, independent of
    /// the live viewport allocation.
    pub fn retain_tail(mut self) -> Self {
        self.retain_tail = true;
        self
    }

    /// Configure the prefix rendered before the title row.
    pub fn with_title_prefix(mut self, prefix: &str) -> Self {
        self.title_prefix = prefix.to_string();
        self
    }

    /// Commit the title row even when the stream body is empty.
    ///
    /// By default a stream with no body collapses entirely at commit time so
    /// no stray header line is emitted; flagged streams (tools and the
    /// reasoning stats title) keep their title instead.
    pub fn retain_title_when_empty(mut self) -> Self {
        self.retain_title_when_empty = true;
        self
    }

    /// Render the title row live even when the stream body is empty.
    ///
    /// This is separate from [`retain_title_when_empty`](Self::retain_title_when_empty):
    /// a stream may commit an empty-body title (e.g. a tool call's `◆` line)
    /// without allocating live rows while it is idle.
    pub fn render_title_when_empty(mut self) -> Self {
        self.render_title_when_empty = true;
        self
    }

    /// Configure the title row at construction time. An empty title renders
    /// no row. Set the prefix with [`with_title_prefix`](Self::with_title_prefix)
    /// before or after this; ordering between the two is irrelevant.
    #[allow(dead_code)]
    pub fn with_title(mut self, title: &str) -> Self {
        self.set_title(title);
        self
    }

    /// Configure the left margin reserved before the title row and every
    /// streamed body line.
    pub fn with_left_margin(mut self, margin: u16) -> Self {
        self.left_margin = margin;
        self
    }

    /// Configure the left gutter reserved before every streamed body line.
    pub fn with_body_indent(mut self, indent: u16) -> Self {
        self.body_indent = indent;
        self
    }

    /// Configure the styler used for the title row. It receives the title
    /// prefix and the title text and returns the styled [`Line`]. The
    /// default is the shared tool chrome `◆` header; the reasoning stream
    /// installs the gold/chrome `◈` header via [`reasoning_chrome_line`].
    pub fn with_title_styler(mut self, styler: fn(&str, &str) -> Line<'static>) -> Self {
        self.title_styler = styler;
        self
    }

    /// Set or clear the title row. An empty title clears the row.
    ///
    /// The setter is idempotent: setting the same title is a no-op, so the
    /// TUI can set it on every output chunk without invalidating layout or
    /// repaint work.
    pub fn set_title(&mut self, title: &str) {
        let next = if title.is_empty() {
            None
        } else {
            Some(title.to_string())
        };
        if self.title != next {
            self.title = next;
        }
    }

    /// Whether no title row is currently configured.
    pub fn title_is_empty(&self) -> bool {
        self.title.as_deref().is_none_or(str::is_empty)
    }

    /// The currently configured title text, if any.
    pub(crate) fn title(&self) -> Option<&str> {
        self.title.as_deref()
    }

    /// The configured reasoning stream: four-cell body gutter, `◈ `-prefixed
    /// chrome title, nickel italic text. The title renders and commits even
    /// when the stream has no reasoning body, so the chat TUI's live token
    /// stats line is visible (and its title persists to scrollback) on turns
    /// that produced no reasoning text. The body is display-only and cleared
    /// at turn finish, so the stream keeps no retained commit tail.
    pub fn reasoning(row_cap: u16) -> Self {
        Self::new(reasoning_stream_line, row_cap, 20)
            .with_title_prefix(&format!("{} ", glyph::REASONING))
            .with_body_indent(4)
            .with_title_styler(reasoning_chrome_line)
            .retain_title_when_empty()
            .render_title_when_empty()
    }

    /// The configured live tool-output stream: four-cell body gutter, no
    /// bullet glyph, a `◆ `-prefixed title row, and a retained commit tail.
    /// The `◆` title commits even when the body is empty. Text is
    /// ANSI-stripped.
    pub fn tool(row_cap: u16) -> Self {
        Self::new(tool_stream_line, row_cap, 10)
            .with_title_prefix(&format!("{} ", glyph::DIAMOND))
            .with_body_indent(4)
            .retain_tail()
            .retain_title_when_empty()
    }

    /// Width available to the title row: the outer width minus the left
    /// margin.
    fn title_width(&self, width: u16) -> u16 {
        width.saturating_sub(self.left_margin)
    }

    /// The body text width: the outer width minus the left margin and the
    /// reserved left gutter.
    fn body_width(&self, width: u16) -> u16 {
        self.title_width(width).saturating_sub(self.body_indent)
    }

    /// Style one logical line. The body gutter is reserved by the renderer,
    /// not encoded in the line text.
    fn style_line(&self, text: &str, index: usize) -> Line<'static> {
        (self.styler)(text, index)
    }

    /// Append text (may be a partial chunk). Completed lines are pushed into
    /// the buffer; the trailing partial is kept as a live line.
    pub fn push_text(&mut self, text: &str) {
        self.partial.push_str(text);
        while let Some(newline_pos) = self.partial.find('\n') {
            // `drain` moves the remainder once per completed line and yields
            // the line (including the newline) in a single allocation, rather
            // than reallocating the trailing partial on every line.
            let mut line: String = self.partial.drain(..=newline_pos).collect();
            line.pop(); // drop the newline `drain` included
            let idx = self.line_count;
            let styled = self.style_line(&line, idx);
            if self.retain_tail {
                self.retained_tail.push(styled.clone());
                self.trim_retained_tail();
            }
            self.lines.push(styled);
            self.line_count += 1;
        }
    }

    /// Flush the trailing partial (if any) into a completed line.
    pub fn flush(&mut self) {
        if !self.partial.is_empty() {
            let line = std::mem::take(&mut self.partial);
            let idx = self.line_count;
            let styled = self.style_line(&line, idx);
            if self.retain_tail {
                self.retained_tail.push(styled.clone());
                self.trim_retained_tail();
            }
            self.lines.push(styled);
            self.line_count += 1;
        }
    }

    /// Keep only the most recent `row_cap` logical lines in the commit tail.
    /// A line wraps to at least one row, so the last `row_cap` logical lines
    /// always contain the last `row_cap` wrapped rows.
    fn trim_retained_tail(&mut self) {
        let cap = self.row_cap as usize;
        if self.retained_tail.len() > cap {
            self.retained_tail
                .drain_head(self.retained_tail.len() - cap);
        }
    }

    /// Reset the live region for a new turn. The configured title row is
    /// preserved so a construction-time title (such as the reasoning
    /// stream's) survives the clear/reset cycle.
    pub fn clear(&mut self) {
        self.lines.clear();
        self.partial.clear();
        self.retained_tail.clear();
        self.line_count = 0;
        self.scrolled.set(0);
        self.last_width.set(0);
    }

    pub fn is_empty(&self) -> bool {
        self.lines.is_empty() && self.partial.is_empty()
    }

    /// Re-anchor `scrolled` when the wrap width changes. `width` is the
    /// body-text width (the outer width minus the configured body gutter).
    fn normalize_scroll(&self, width: u16) {
        if width == 0 {
            return;
        }
        let last = self.last_width.get();
        if last == 0 {
            self.last_width.set(width);
            return;
        }
        if last == width {
            return;
        }

        let scrolled = self.scrolled.get();
        if scrolled == 0 {
            self.last_width.set(width);
            return;
        }

        // Re-anchor the already-hidden prefix of the head line at the new
        // width. `scrolled` is a partial wrapped-row offset into the head
        // line at `last_width`; converting that offset back into a character
        // prefix and re-wrapping it preserves monotonicity.
        let rendered = self.rendered_lines();
        let Some(head) = rendered.first() else {
            self.scrolled.set(0);
            self.last_width.set(width);
            return;
        };
        self.scrolled
            .set(Self::reanchor_scrolled(head, scrolled, last, width));
        self.last_width.set(width);
    }

    /// Re-anchor a partial wrapped-row offset across a width change.
    fn reanchor_scrolled(
        line: &Line<'static>,
        scrolled: usize,
        old_width: u16,
        new_width: u16,
    ) -> usize {
        if scrolled == 0 || old_width == 0 || new_width == 0 {
            return 0;
        }
        let content = line.to_string();
        if content.is_empty() {
            return 0;
        }

        let mut boundary = 0usize;
        for (idx, _) in content.char_indices() {
            if idx == 0 {
                continue;
            }
            let prefix = &content[..idx];
            let prefix_rows =
                line_wrapped_height(&Line::from(Span::raw(prefix.to_string())), old_width);
            if prefix_rows == scrolled {
                boundary = idx;
            } else if prefix_rows > scrolled {
                break;
            }
        }

        if boundary == 0 {
            return 0;
        }
        let prefix = &content[..boundary];
        line_wrapped_height(&Line::from(Span::raw(prefix.to_string())), new_width)
    }

    /// Advance the scrolled offset and drop leading logical lines that have
    /// been completely consumed. Returns the scrolled offset remaining on the
    /// new head line.
    fn consume_head(&mut self, rendered: &[Line<'static>], mut hidden: usize, width: u16) -> usize {
        if rendered.is_empty() {
            return 0;
        }

        let mut drop_count = 0usize;
        while drop_count + 1 < rendered.len() {
            let line_rows = line_wrapped_height(&rendered[drop_count], width);
            if hidden < line_rows {
                break;
            }
            hidden -= line_rows;
            drop_count += 1;
        }

        // Never consume the final line entirely: at least its last wrapped
        // row must stay visible.
        if drop_count + 1 >= rendered.len() {
            if let Some(last) = rendered.last() {
                let rows = line_wrapped_height(last, width);
                hidden = hidden.min(rows.saturating_sub(1));
            }
        }

        let drop_from_buffer = drop_count.min(self.lines.len());
        self.lines.drain_head(drop_from_buffer);
        if drop_count > drop_from_buffer {
            self.partial.clear();
        }
        hidden
    }

    /// Desired stream height, uncapped: the full wrapped height of the
    /// remaining live tail minus the wrapped rows already scrolled off.
    /// Logical lines are measured at the body width (outer width minus the
    /// reserved body gutter).
    pub fn desired_rows(&self, width: u16) -> u16 {
        let body_width = self.body_width(width);
        if self.is_empty() || body_width == 0 {
            return 0;
        }
        self.normalize_scroll(body_width);
        let rendered = self.rendered_lines();
        let total = wrapped_height(&rendered, body_width);
        total
            .saturating_sub(self.scrolled.get())
            .min(u16::MAX as usize) as u16
    }

    /// Completed lines plus the trailing partial, in render order.
    pub fn rendered_lines(&self) -> Vec<Line<'static>> {
        let mut out = self.lines.visible_lines().to_vec();
        if !self.partial.is_empty() {
            out.push(self.style_line(&self.partial, self.line_count));
        }
        out
    }

    /// Lines available for a permanent commit tail. Tool streams return the
    /// sliding retained tail; other streams fall back to the live viewport.
    pub fn commit_lines(&self) -> Vec<Line<'static>> {
        if self.retain_tail {
            self.retained_tail.visible_lines().to_vec()
        } else {
            self.rendered_lines()
        }
    }

    /// Keep only the visible tail of the live stream; the head is discarded,
    /// never committed to terminal scrollback. Zero-area viewports are
    /// transient, so defer trimming rather than dropping content that had no
    /// chance to paint. Trim math measures logical lines at the body width.
    pub fn trim_to(&mut self, available_rows: u16, width: u16) {
        let body_width = self.body_width(width);
        if body_width == 0 || available_rows == 0 {
            return;
        }

        self.normalize_scroll(body_width);
        let rendered = self.rendered_lines();
        let total = wrapped_height(&rendered, body_width);
        let visible = total.saturating_sub(self.scrolled.get());
        let excess = visible.saturating_sub(available_rows as usize);
        if excess == 0 {
            return;
        }

        let next_scrolled = self.consume_head(&rendered, self.scrolled.get() + excess, body_width);
        self.scrolled.set(next_scrolled);
        self.last_width.set(body_width);
    }

    pub(crate) fn title_line(&self) -> Option<Line<'static>> {
        let title = self.title.as_deref()?;
        if title.is_empty() {
            return None;
        }
        let line = (self.title_styler)(&self.title_prefix, title);
        Some(line)
    }

    /// Wrapped title rows. Streams that opt into `render_title_when_empty`
    /// (the reasoning stats title) render their title even when the body is
    /// empty; other streams still collapse to zero so a commit-only title
    /// never allocates live screen space on its own.
    fn title_rows(&self, width: u16, _ctx: &RenderContext) -> u16 {
        let width = self.title_width(width);
        if width == 0 || (self.is_empty() && !self.render_title_when_empty) {
            return 0;
        }
        match self.title_line() {
            None => 0,
            Some(line) => (wrapped_height(&[line], width).min(u16::MAX as usize)) as u16,
        }
    }
}

impl Default for StreamingWidget {
    fn default() -> Self {
        Self::new(
            |text, _| Line::from(Span::raw(text.to_string())),
            u16::MAX,
            10,
        )
    }
}

impl LiveAreaWidget for StreamingWidget {
    #[cfg(feature = "telemetry")]
    fn name(&self) -> &'static str {
        "streaming"
    }

    fn size_priority(&self) -> i32 {
        self.size_priority
    }

    fn flexible(&self, _ctx: &RenderContext) -> bool {
        false
    }

    fn min_height(&self, width: u16, ctx: &RenderContext) -> u16 {
        self.title_rows(width, ctx)
    }

    fn desired_height(&self, width: u16, ctx: &RenderContext) -> u16 {
        let title_rows = self.title_rows(width, ctx);
        let stream_rows = if self.is_empty() || self.body_width(width) == 0 {
            0
        } else {
            self.desired_rows(width).min(self.row_cap)
        };
        title_rows.saturating_add(stream_rows)
    }

    fn max_height(&self, width: u16, ctx: &RenderContext) -> u16 {
        let title_rows = self.title_rows(width, ctx);
        if self.is_empty() || self.body_width(width) == 0 {
            title_rows
        } else {
            title_rows.saturating_add(self.row_cap)
        }
    }

    fn finalize(&mut self, width: u16) {
        if self.row_cap < u16::MAX {
            self.trim_to(self.row_cap, width);
        }
    }

    fn render(&mut self, area: Rect, buf: &mut Buffer, ctx: &RenderContext) {
        // Clear the region first so a shorter frame cannot leave stale cells
        // from a previous, taller live tail.
        for y in 0..area.height {
            for x in 0..area.width {
                buf[(area.x + x, area.y + y)].reset();
            }
        }
        if area.width == 0 || area.height == 0 {
            return;
        }

        let mut y = area.y;
        let title_width = self.title_width(area.width);
        if title_width > 0 {
            if let Some(line) = self.title_line() {
                let title_rows = self.title_rows(area.width, ctx).min(area.height);
                if title_rows > 0 {
                    let title_area =
                        Rect::new(area.x + self.left_margin, y, title_width, title_rows);
                    render_scrolled_tail(
                        &[line],
                        title_area,
                        buf,
                        title_width,
                        title_rows as usize,
                    );
                    y += title_rows;
                }
            }
        }

        let stream_height = area.height.saturating_sub(y.saturating_sub(area.y));
        if stream_height == 0 || self.is_empty() {
            return;
        }
        let body_width = self.body_width(area.width);
        if body_width == 0 {
            return;
        }
        self.trim_to(stream_height, area.width);
        let lines = self.rendered_lines();
        let total = wrapped_height(&lines, body_width);
        let visible_rows = total.saturating_sub(self.scrolled.get());
        let body_area = Rect::new(
            area.x + self.left_margin + self.body_indent,
            y,
            body_width,
            stream_height,
        );
        render_scrolled_tail(&lines, body_area, buf, body_width, visible_rows);
    }

    fn take_overflow(
        &mut self,
        _available_rows: u16,
        _width: u16,
        _ctx: &RenderContext,
    ) -> Vec<Line<'static>> {
        Vec::new()
    }
}

impl LiveAreaWidget for TranscriptWidget {
    #[cfg(feature = "telemetry")]
    fn name(&self) -> &'static str {
        "transcript"
    }

    fn size_priority(&self) -> i32 {
        self.tools
            .values()
            .map(|stream| stream.size_priority())
            .fold(10, |acc, p| acc.min(p))
    }

    fn overflow_priority(&self) -> i32 {
        self.tools
            .values()
            .map(|stream| stream.overflow_priority())
            .fold(0, |acc, p| acc.min(p))
    }

    fn min_height(&self, width: u16, ctx: &RenderContext) -> u16 {
        let inner = width.saturating_sub(1);
        1u16.saturating_add(self.tools_min_height(inner, ctx))
    }

    fn flexible(&self, _ctx: &RenderContext) -> bool {
        true
    }

    fn desired_height(&self, width: u16, ctx: &RenderContext) -> u16 {
        self.desired_height(width, ctx)
    }

    fn max_height(&self, _width: u16, _ctx: &RenderContext) -> u16 {
        u16::MAX
    }

    fn finalize(&mut self, width: u16) {
        self.last_width = width;
        self.rebuild_separator(width);
        self.rebuild_response();
        let inner = width.saturating_sub(1);
        for stream in self.tools.values_mut() {
            stream.finalize(inner);
        }
    }

    fn take_overflow(
        &mut self,
        available_rows: u16,
        width: u16,
        ctx: &RenderContext,
    ) -> Vec<Line<'static>> {
        self.take_overflow(available_rows, width, ctx)
    }

    fn render(&mut self, area: Rect, buf: &mut Buffer, ctx: &RenderContext) {
        // Clear the region first so a shorter frame cannot leave stale cells
        // from a previous, taller transcript.
        for y in 0..area.height {
            for x in 0..area.width {
                buf[(area.x + x, area.y + y)].reset();
            }
        }
        if area.width == 0 || area.height == 0 {
            return;
        }

        // One-cell left margin: all bands paint inside the same inner rect so
        // live tool output aligns with prompt and response.
        let inner = Rect::new(
            area.x + 1,
            area.y,
            area.width.saturating_sub(1),
            area.height,
        );
        let width = inner.width;
        if width == 0 {
            return;
        }

        // Keep at least one FIFO row so the prompt is never hidden mid-turn.
        let tool_budget = area.height.saturating_sub(1);
        let tool_rows = self.tools_desired_height(width, ctx).min(tool_budget);
        let fifo_budget = area.height.saturating_sub(tool_rows);

        let lines = self.scrollable.visible_lines();
        let fifo_h = if lines.is_empty() || fifo_budget == 0 {
            0
        } else {
            (wrapped_height(lines, width).min(fifo_budget as usize)) as u16
        };
        if fifo_h > 0 {
            let fifo_area = Rect::new(inner.x, inner.y, width, fifo_h);
            render_wrapped_tail(lines, fifo_area, buf, fifo_h as usize);
        }

        let mut y = inner.y + fifo_h;
        for stream in self.tools.values_mut() {
            if y >= inner.y + area.height {
                break;
            }
            let stream_rows = stream.desired_height(width, ctx);
            if stream_rows == 0 {
                continue;
            }
            let remaining = area.height.saturating_sub(y.saturating_sub(inner.y));
            let stream_rows = stream_rows.min(remaining);
            let tool_area = Rect::new(inner.x, y, width, stream_rows);
            LiveAreaWidget::render(stream, tool_area, buf, ctx);
            y += stream_rows;
        }
    }
}
/// The input bar. Wraps its text at the current width and grows up to 5
/// rows. Owns the vertical scroll offset so the cursor stays visible within
/// the wrapped view. Text is wrapped at the terminal width (the only mode
/// `Paragraph` supports with `Wrap { trim: false }`), so there is no
/// horizontal scroll: a row is never wider than the viewport.
pub struct InputBarWidget {
    /// Vertical scroll offset (in wrapped rows) across the wrapped view.
    v_scroll: u16,
}

impl InputBarWidget {
    pub fn new() -> Self {
        Self { v_scroll: 0 }
    }

    /// The wrapped rows of the input text (prompt + text + optional preview)
    /// at `width`, uncapped.
    pub fn wrapped_rows(&self, width: u16, input: &str, preview: Option<&str>) -> u16 {
        let lines = Self::preview_lines(Self::full_lines(input), preview);
        (wrapped_height(&lines, width).max(1).min(u16::MAX as usize)) as u16
    }

    /// Wrapped rows of the current render context, using the search prompt
    /// when history search is active so the layout reserves enough height.
    fn wrapped_rows_for_ctx(&self, width: u16, ctx: &RenderContext) -> u16 {
        if let Some(search) = &ctx.history_search {
            let line = Self::search_line(ctx.input, search);
            (line_wrapped_height(&line, width)
                .max(1)
                .min(u16::MAX as usize)) as u16
        } else {
            wrapped_height(&Self::context_lines(ctx), width)
                .max(1)
                .min(u16::MAX as usize) as u16
        }
    }

    /// Build the single logical line for the reverse history search prompt.
    fn search_line(query: &str, search: &HistorySearchRender) -> Line<'static> {
        let prefix = if search.failed {
            "(failed reverse-i-search)"
        } else {
            "(reverse-i-search)"
        };
        let match_text = search.match_text.unwrap_or("_");
        let prefix_style = if search.failed {
            Style::default().fg(DEFAULT_THEME.danger)
        } else {
            Style::default().fg(DEFAULT_THEME.accent_primary)
        };
        Line::from(vec![
            Span::styled(format!("{prefix}'"), prefix_style),
            Span::raw(query.to_string()),
            Span::styled(
                format!("': {match_text}"),
                Style::default().fg(DEFAULT_THEME.subtle),
            ),
        ])
    }

    /// Build the styled logical lines: the prompt chevron on the first line,
    /// with each `'\n'` in the input producing a hard line break and
    /// continuation lines indented two cells to align past the chevron.
    fn full_lines(input: &str) -> Vec<Line<'static>> {
        if input.is_empty() {
            return vec![Line::from(vec![Span::styled(
                format!("{} ", glyph::CHEVRON),
                Style::default().fg(DEFAULT_THEME.accent_primary),
            )])];
        }
        input
            .split('\n')
            .enumerate()
            .map(|(i, part)| {
                if i == 0 {
                    Line::from(vec![
                        Span::styled(
                            format!("{} ", glyph::CHEVRON),
                            Style::default().fg(DEFAULT_THEME.accent_primary),
                        ),
                        Span::raw(part.to_string()),
                    ])
                } else {
                    Line::from(vec![Span::raw("  "), Span::raw(part.to_string())])
                }
            })
            .collect()
    }

    fn context_lines(ctx: &RenderContext) -> Vec<Line<'static>> {
        let mut lines = Self::full_lines(ctx.input);
        let command_only = !ctx.target_is_session_chat
            && matches!(
                ctx.conversation_status,
                ConversationStatus::ReadOnly | ConversationStatus::Ended | ConversationStatus::Idle
            );
        if command_only {
            // Keep the prompt two cells wide so cursor and scroll geometry stay unchanged.
            lines[0].spans[0].content = ": ".into();
            if ctx.input.is_empty() {
                lines[0].spans.push(Span::styled(
                    "local commands only (/help)",
                    Style::default()
                        .fg(DEFAULT_THEME.subtle)
                        .add_modifier(Modifier::DIM),
                ));
                return lines;
            }
        }
        Self::preview_lines(lines, ctx.completion_preview)
    }

    /// Extend the final logical line with a dimmed inline preview suffix.
    ///
    /// The preview is paint-only: it never changes the buffer, cursor, or
    /// wrapping measurements beyond what the full candidate path would
    /// occupy. It stays on the last logical line and is never split or
    /// duplicated across lines.
    fn preview_lines(mut lines: Vec<Line<'static>>, preview: Option<&str>) -> Vec<Line<'static>> {
        let Some(preview) = preview.filter(|p| !p.is_empty()) else {
            return lines;
        };
        let last = lines
            .last_mut()
            .expect("full_lines always yields at least one line");
        last.spans.push(Span::styled(
            preview.to_string(),
            Style::default()
                .fg(DEFAULT_THEME.subtle)
                .add_modifier(Modifier::DIM),
        ));
        lines
    }

    /// Compute the cursor's (row, column) within the wrapped view.
    ///
    /// The cursor cell is located by rendering the input through the same
    /// `Paragraph::wrap(Wrap { trim: false })` path the input bar paints with,
    /// with the grapheme at the cursor's byte offset styled with a marker
    /// style that cannot occur in the input. Because the text is unchanged,
    /// the wrapping — including word breaks at spaces — is identical to the
    /// real line, and the styled grapheme lands exactly on the cell where the
    /// next keystroke inserts. At end of input a single-cell sentinel is
    /// appended and parked on the last cell of the final row so the cursor
    /// never addresses a row past the wrapped content. When the grapheme at
    /// the cursor is dropped by the wrapper (a space at a wrap boundary, or a
    /// zero-width character), the cursor falls back to the end of the
    /// preceding text.
    fn cursor_position(cursor: usize, input: &str, width: u16) -> (u16, u16) {
        if width == 0 {
            return (0, 0);
        }

        if cursor == input.len() {
            return Self::end_of_text_position(input, width);
        }

        let ch = input[cursor..]
            .chars()
            .next()
            .expect("cursor < input.len()");
        // A cursor parked on a `'\n'` has no visible cell of its own: it sits
        // at the end of the logical line that the newline terminates.
        if ch == '\n' {
            return Self::end_of_text_position(&input[..cursor], width);
        }

        let lines = Self::lines_with_marker(input, cursor);
        if let Some(pos) = Self::locate_marker(&lines, width) {
            return pos;
        }

        // The styled grapheme was dropped by the wrapper. The cursor sits just
        // before it, i.e. at the end of the preceding text.
        Self::end_of_text_position(&input[..cursor], width)
    }

    /// Build the logical lines of `input`, styling the grapheme at byte offset
    /// `marker_at` with the marker style. The offset must lie strictly inside
    /// a logical line (never on a `'\n'` or past the end).
    fn lines_with_marker(input: &str, marker_at: usize) -> Vec<Line<'static>> {
        let mut lines = Vec::new();
        let mut offset = 0usize;
        for (i, part) in input.split('\n').enumerate() {
            let line_start = offset;
            let line_end = offset + part.len();
            let mut spans = Vec::new();
            if i == 0 {
                spans.push(Self::prompt_span());
            } else {
                spans.push(Span::raw("  "));
            }
            if marker_at >= line_start && marker_at < line_end {
                let local = marker_at - line_start;
                let ch = part[local..].chars().next().expect("marker within line");
                let len = ch.len_utf8();
                if local > 0 {
                    spans.push(Span::raw(part[..local].to_string()));
                }
                spans.push(Span::styled(ch.to_string(), Self::marker_style()));
                spans.push(Span::raw(part[local + len..].to_string()));
            } else {
                spans.push(Span::raw(part.to_string()));
            }
            lines.push(Line::from(spans));
            offset = line_end + 1;
        }
        lines
    }

    /// Cursor position at the very end of `input` (just past the last char).
    fn end_of_text_position(input: &str, width: u16) -> (u16, u16) {
        let mut lines = Self::full_lines(input);
        let full_rows = wrapped_height(&lines, width).max(1) as u16;

        lines
            .last_mut()
            .expect("full_lines always yields at least one line")
            .spans
            .push(Span::styled("\u{E000}", Self::marker_style()));

        let marker = Self::locate_marker(&lines, width).unwrap_or((full_rows - 1, width - 1));

        // Park at the end of the last row if the sentinel wrapped past the
        // wrapped content (the cursor would otherwise address a row that does
        // not exist in the input bar).
        if marker.0 >= full_rows {
            (full_rows - 1, width - 1)
        } else {
            marker
        }
    }

    /// The prompt span shared by the input bar's real rendering.
    fn prompt_span() -> Span<'static> {
        Span::styled(
            format!("{} ", glyph::CHEVRON),
            Style::default().fg(DEFAULT_THEME.accent_primary),
        )
    }

    /// A style that cannot occur in the input (raw/default) or the prompt.
    fn marker_style() -> Style {
        Style::default().fg(DEFAULT_THEME.prompt_marker)
    }

    /// Render `lines` at `width` and return the (row, col) of the marker-style
    /// cell, if present.
    fn locate_marker(lines: &[Line<'static>], width: u16) -> Option<(u16, u16)> {
        let rows = wrapped_height(lines, width).max(1) as u16;
        let area = Rect::new(0, 0, width, rows);
        let mut buf = Buffer::empty(area);
        Paragraph::new(lines.to_vec())
            .wrap(Wrap { trim: false })
            .render(area, &mut buf);

        // Compare on the foreground color rather than full `Style` equality:
        // ratatui patches the cell style with `bg(Color::Reset)` and
        // `underline_color(Color::Reset)` defaults, so the rendered style never
        // equals the marker style verbatim. The prompt-marker color is unique
        // to the marker within the input bar.
        for y in 0..rows {
            for x in 0..width {
                if buf[(x, y)].style().fg == Some(DEFAULT_THEME.prompt_marker) {
                    return Some((y, x));
                }
            }
        }
        None
    }

    /// Reconcile the vertical scroll offset so the cursor (at byte index
    /// `cursor` into `input`) is visible within a `rows`-tall window.
    pub fn ensure_cursor_visible(&mut self, cursor: usize, input: &str, width: u16, rows: u16) {
        if width == 0 || rows == 0 {
            return;
        }
        let (row, _) = Self::cursor_position(cursor, input, width);

        // Keep the cursor's row within [v_scroll, v_scroll + rows).
        if row < self.v_scroll {
            self.v_scroll = row;
        } else if row >= self.v_scroll + rows {
            self.v_scroll = row.saturating_sub(rows - 1);
        }
    }

    /// Reset the vertical scroll offset (e.g. after history recall or resize).
    pub fn reset_scroll(&mut self) {
        self.v_scroll = 0;
    }
}

impl Default for InputBarWidget {
    fn default() -> Self {
        Self::new()
    }
}

impl LiveAreaWidget for InputBarWidget {
    #[cfg(feature = "telemetry")]
    fn name(&self) -> &'static str {
        "input"
    }

    fn size_priority(&self) -> i32 {
        100
    }

    fn min_height(&self, width: u16, ctx: &RenderContext) -> u16 {
        // Minimum: the wrapped content, capped at 5 rows. The bar is not
        // shrunk below its visible text unless the viewport cannot fit it.
        self.wrapped_rows_for_ctx(width, ctx).min(5)
    }

    fn desired_height(&self, width: u16, ctx: &RenderContext) -> u16 {
        self.wrapped_rows_for_ctx(width, ctx)
    }

    fn max_height(&self, _width: u16, _ctx: &RenderContext) -> u16 {
        5
    }

    fn render(&mut self, area: Rect, buf: &mut Buffer, ctx: &RenderContext) {
        let width = area.width;
        if width == 0 {
            return;
        }

        // ── Reverse history search mode ───────────────────────
        if let Some(search) = &ctx.history_search {
            self.render_search(area, buf, ctx, search);
            return;
        }

        // Build the styled logical lines, adding the paint-only preview suffix
        // immediately after the real input on the final line. Measurement now
        // includes the preview so the extended line is allocated enough rows;
        // cursor position is still computed from `ctx.input` alone.
        let lines = Self::context_lines(ctx);
        let full_rows = wrapped_height(&lines, width).max(1).min(u16::MAX as usize) as u16;
        let paragraph = Paragraph::new(lines).wrap(Wrap { trim: false });

        // Render into a full-width buffer at the paragraph's natural height,
        // then copy the visible window into `area`.
        let full_area = Rect::new(0, 0, width, full_rows);
        let mut full_buf = Buffer::empty(full_area);
        paragraph.render(full_area, &mut full_buf);

        let cursor = ctx.cursor.min(ctx.input.len());
        self.ensure_cursor_visible(cursor, ctx.input, width, area.height);

        // Copy the visible vertical window. Unwritten cells stay `Reset` so
        // the input bar keeps the surrounding screen background.
        for y in 0..area.height {
            let src_y = self.v_scroll + y;
            if src_y >= full_rows {
                break;
            }
            for x in 0..width {
                let cell = full_buf[(x, src_y)].clone();
                buf[(area.x + x, area.y + y)] = cell;
            }
        }

        // Draw the cursor cell at the current cursor position, only when it
        // falls inside the visible window.
        let (row, col_in_row) = Self::cursor_position(cursor, ctx.input, width);
        let vis_row = row.checked_sub(self.v_scroll);
        if let Some(vis_row) = vis_row {
            if vis_row < area.height && col_in_row < width {
                let cell = &mut buf[(area.x + col_in_row, area.y + vis_row)];
                cell.set_style(Style::default().bg(DEFAULT_THEME.cursor));
            }
        }
    }
}

impl InputBarWidget {
    /// Render the reverse history search prompt instead of the normal
    /// chevron + input.
    fn render_search(
        &self,
        area: Rect,
        buf: &mut Buffer,
        ctx: &RenderContext,
        search_render: &HistorySearchRender,
    ) {
        use ratatui::text::Text;

        let width = area.width;
        if width == 0 {
            return;
        }

        // Build the render line (no marker) and the cursor-finding line
        // (with a styled marker at the cursor position). Because both
        // lines differ only in that single style, they wrap identically.
        let cursor_byte = ctx.cursor.min(ctx.input.len());
        let render_line = Self::search_line(ctx.input, search_render);
        let marker_line = Self::search_line_with_marker(ctx.input, search_render, cursor_byte);

        let full_rows = wrapped_height(std::slice::from_ref(&render_line), width).max(1) as u16;
        let full_area = Rect::new(0, 0, width, full_rows);
        let mut full_buf = Buffer::empty(full_area);
        Paragraph::new(Text::from(render_line))
            .wrap(Wrap { trim: false })
            .render(full_area, &mut full_buf);

        // Locate the cursor through the marker line, which wraps exactly
        // like the render line because the text content is identical.
        let cursor_pos = Self::locate_marker(std::slice::from_ref(&marker_line), width);
        let (cursor_row, cursor_col) = cursor_pos.unwrap_or((full_rows - 1, width - 1));

        // Scroll the visible window so the cursor row stays inside `area`,
        // mirroring how the normal input bar uses `v_scroll`.
        let scroll = if cursor_row < area.height {
            0
        } else {
            cursor_row - area.height + 1
        };

        // Copy the visible vertical window.
        for y in 0..area.height {
            let src_y = scroll + y;
            if src_y >= full_rows {
                break;
            }
            for x in 0..width {
                let cell = full_buf[(x, src_y)].clone();
                buf[(area.x + x, area.y + y)] = cell;
            }
        }

        // Paint the cursor, adjusting for the scroll offset.
        let vis_row = cursor_row.checked_sub(scroll);
        if let Some(vis_row) = vis_row {
            if vis_row < area.height && cursor_col < width {
                let cell = &mut buf[(area.x + cursor_col, area.y + vis_row)];
                cell.set_style(Style::default().bg(DEFAULT_THEME.cursor));
            }
        }
    }

    /// Build the search line with a marker-styled span at `marker_at` bytes
    /// into the query. The marker uses [`Self::marker_style`] so
    /// [`Self::locate_marker`] can find it after word wrapping.
    fn search_line_with_marker(
        query: &str,
        search: &HistorySearchRender,
        marker_at: usize,
    ) -> Line<'static> {
        let prefix = if search.failed {
            "(failed reverse-i-search)"
        } else {
            "(reverse-i-search)"
        };
        let match_text = search.match_text.unwrap_or("_");
        let prefix_style = if search.failed {
            Style::default().fg(DEFAULT_THEME.danger)
        } else {
            Style::default().fg(DEFAULT_THEME.accent_primary)
        };

        // Build query spans, splitting at the marker byte.
        let marker_at = marker_at.min(query.len());
        let mut spans: Vec<Span<'static>> = vec![Span::styled(format!("{prefix}'"), prefix_style)];
        if marker_at > 0 {
            spans.push(Span::raw(query[..marker_at].to_string()));
        }
        if marker_at < query.len() {
            let ch = query[marker_at..]
                .chars()
                .next()
                .expect("marker within query");
            spans.push(Span::styled(ch.to_string(), Self::marker_style()));
            let rest = &query[marker_at + ch.len_utf8()..];
            if !rest.is_empty() {
                spans.push(Span::raw(rest.to_string()));
            }
        }
        spans.push(Span::styled(
            format!("': {match_text}"),
            Style::default().fg(DEFAULT_THEME.subtle),
        ));
        Line::from(spans)
    }
}

/// The info bar. Stateless — reads display state from the render context.
pub struct InfoBarWidget;

impl LiveAreaWidget for InfoBarWidget {
    #[cfg(feature = "telemetry")]
    fn name(&self) -> &'static str {
        "info"
    }

    fn size_priority(&self) -> i32 {
        90
    }

    fn min_height(&self, _width: u16, _ctx: &RenderContext) -> u16 {
        1
    }

    fn max_height(&self, _width: u16, _ctx: &RenderContext) -> u16 {
        1
    }

    fn render(&mut self, area: Rect, buf: &mut Buffer, ctx: &RenderContext) {
        // Clear the region first so a shorter frame cannot leave stale cells
        // (mirrors the transcript's clear loop; the info bar paints a
        // background band).
        for y in 0..area.height {
            for x in 0..area.width {
                buf[(area.x + x, area.y + y)].reset();
            }
        }
        if area.width == 0 || area.height == 0 {
            return;
        }

        let band = Style::default().bg(DEFAULT_THEME.midnight);
        let gold = band
            .fg(DEFAULT_THEME.heading_primary)
            .add_modifier(Modifier::BOLD);
        let nickel = band.fg(DEFAULT_THEME.subtle);
        let chrome = band.fg(DEFAULT_THEME.chrome);
        let ivory = band.fg(DEFAULT_THEME.ivory);
        let malachite = band.fg(DEFAULT_THEME.success);
        let brass = band.fg(DEFAULT_THEME.code_border);

        let running = ctx
            .active_runs
            .values()
            .filter(|r| r.status == "running")
            .count();
        let count_style = if running > 0 { malachite } else { brass };

        // Keep optional information in whole segments, in priority order.
        let mut segments = Vec::new();
        let mut spans = vec![Span::styled("  status: ", nickel)];
        let status_style = match ctx.conversation_status {
            ConversationStatus::Running => malachite,
            ConversationStatus::Paused => gold,
            ConversationStatus::Ended | ConversationStatus::ReadOnly | ConversationStatus::Idle => {
                nickel
            }
        };
        spans.push(Span::styled(ctx.conversation_status.label(), status_style));

        segments.push(spans);

        if !ctx.watch_screen && ctx.target_is_session_chat {
            if let Some(model) = ctx.chat_model {
                segments.push(vec![
                    Span::styled("  model: ", nickel),
                    Span::styled(model.to_string(), chrome),
                ]);
            }
        }
        segments.push(vec![
            Span::styled("  project: ", nickel),
            Span::styled(ctx.project_name.to_string(), chrome),
        ]);
        segments.push(vec![Span::styled(
            format!("  {} running", ctx.gremlin_count),
            count_style,
        )]);

        if !ctx.watch_screen {
            if let Some(id) = ctx.following_log {
                let mut spans = Vec::new();
                spans.push(Span::styled("  ", band));
                spans.push(Span::styled(
                    format!("following: {id}"),
                    Style::default()
                        .fg(DEFAULT_THEME.ivory)
                        .bg(DEFAULT_THEME.danger)
                        .add_modifier(Modifier::BOLD),
                ));
                segments.push(spans);
            }

            segments.push(vec![
                Span::styled("  ", band),
                Span::styled(glyph::COLUMN, gold),
                Span::styled("  ", band),
                Span::styled("Ctrl+G", malachite),
                Span::styled(" editor  ", ivory),
                Span::styled("Tab", malachite),
                Span::styled(" filepath  ", ivory),
                Span::styled("/help", malachite),
            ]);
        }

        // Trailing info never takes space away from a complete identity.
        let identity = ctx.identity.fitted_label(area.width as usize);
        let mut used = Line::from(identity.as_str()).width();
        let mut spans = vec![Span::styled(identity, gold)];
        for segment in segments {
            let width = Line::from(segment.clone()).width();
            if used + width > area.width as usize {
                break;
            }
            used += width;
            spans.extend(segment);
        }
        let paragraph = Paragraph::new(Line::from(spans)).style(band);
        paragraph.render(Rect::new(area.x, area.y, area.width, 1), buf);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exec_output_records_render_literal_rows_including_empty_records() {
        let mut transcript = TranscriptWidget::new();
        for (text, stderr) in [
            ("", false),
            ("# heading", false),
            ("**literal**", false),
            ("", false),
            ("", false),
            ("failure", true),
            ("", true),
            ("", false),
        ] {
            transcript.push_exec_output_record(text, stderr);
            transcript.rebuild_response();
        }
        assert_eq!(
            transcript.response_accumulator(),
            "\n# heading\n**literal**\n\n\nstderr: failure\nstderr: \n\n"
        );
        let rows: Vec<_> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(
            rows,
            [
                "",
                "# heading",
                "**literal**",
                "",
                "",
                "stderr: failure",
                "stderr: ",
                ""
            ]
        );
    }

    #[test]
    fn exec_output_rendering_mode_resets_between_turns() {
        for reset in [
            TranscriptWidget::finish_turn,
            TranscriptWidget::clear_current_turn,
            TranscriptWidget::clear_scrollable,
            |widget: &mut TranscriptWidget| widget.submit_prompt("next".to_owned()),
        ] {
            let mut transcript = TranscriptWidget::new();
            transcript.submit_prompt("exec".to_owned());
            transcript.push_exec_output_record("**literal**", false);
            reset(&mut transcript);
            transcript.push_response("**markdown**");
            transcript.rebuild_response();
            assert_eq!(
                transcript
                    .scrollable
                    .visible_lines()
                    .last()
                    .unwrap()
                    .to_string(),
                "markdown"
            );
        }
    }

    #[test]
    fn reconcile_response_fills_dropped_suffix_without_touching_prior_turns() {
        let mut transcript = TranscriptWidget::new();
        transcript.push_response("first turn\n");
        transcript.push_response("second tur");

        transcript.reconcile_response("second turn complete");

        assert_eq!(
            transcript.response_accumulator,
            "first turn\nsecond turn complete"
        );
    }

    #[test]
    fn reconcile_response_keeps_complete_streamed_text() {
        let mut transcript = TranscriptWidget::new();
        transcript.push_response("first turn\nsecond turn complete");

        transcript.reconcile_response("second turn complete");

        assert_eq!(
            transcript.response_accumulator,
            "first turn\nsecond turn complete"
        );
    }

    #[test]
    fn reconcile_response_appends_when_buffer_is_empty() {
        let mut transcript = TranscriptWidget::new();

        transcript.reconcile_response("complete turn");

        assert_eq!(transcript.response_accumulator, "complete turn");
    }

    #[test]
    fn reconcile_response_ignores_empty_authoritative_text() {
        let mut transcript = TranscriptWidget::new();
        transcript.push_response("streamed");

        transcript.reconcile_response("");

        assert_eq!(transcript.response_accumulator, "streamed");
    }

    #[test]
    fn submit_prompt_pins_turn_and_renders_markdown() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("**bold** prompt".to_string());
        assert!(transcript.has_current_turn());
        let lines = transcript.scrollable.visible_lines();
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0].to_string(), "▍» bold prompt");
    }

    #[test]
    fn submit_prompt_preserves_hard_line_breaks() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("one\ntwo".to_string());
        let lines = transcript.scrollable.visible_lines();
        let text: Vec<String> = lines.iter().map(|l| l.to_string()).collect();
        assert_eq!(text, vec!["▍» one", "   two"]);
    }

    #[test]
    fn submit_prompt_preserves_blank_lines() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("one\n\ntwo".to_string());
        let lines = transcript.scrollable.visible_lines();
        let text: Vec<String> = lines.iter().map(|l| l.to_string()).collect();
        assert_eq!(text, vec!["▍» one", "   ", "   two"]);
    }

    #[test]
    fn submit_prompt_leading_newline_starts_on_first_rendered_line() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("\none".to_string());
        let lines = transcript.scrollable.visible_lines();
        let text: Vec<String> = lines.iter().map(|l| l.to_string()).collect();
        assert_eq!(text, vec!["▍» one"]);
    }

    #[test]
    fn submit_prompt_renders_fenced_code_block_as_one_bordered_block() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("```\nlet x = 1;\n```".to_string());
        let lines = transcript.scrollable.visible_lines();
        let text: Vec<String> = lines.iter().map(|l| l.to_string()).collect();

        let fence_width = 11; // content width of " let x = 1;"
        let top = motif::groove_rule(fence_width, ("◤", "◥")).to_string();
        let bottom = motif::groove_rule_with_fill(fence_width, ("◣", "◢"), "▁").to_string();
        assert_eq!(
            text,
            vec![
                format!("▍» {top}"),
                "    let x = 1;".to_string(),
                format!("   {bottom}"),
            ]
        );
    }

    #[test]
    fn submit_prompt_empty_or_whitespace_only_shows_marker() {
        for prompt in ["", "   "] {
            let mut transcript = TranscriptWidget::new();
            transcript.submit_prompt(prompt.to_string());
            let lines = transcript.scrollable.visible_lines();
            assert_eq!(lines.len(), 1);
            assert_eq!(lines[0].to_string(), "▍» ");
        }
    }

    #[test]
    fn clear_current_turn_truncates_to_turn_start() {
        let mut transcript = TranscriptWidget::new();
        transcript.push_transcript_line("prior".to_string());
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("response");
        transcript.clear_current_turn();
        assert!(!transcript.has_current_turn());
        let lines = transcript.scrollable.visible_lines();
        let text: Vec<String> = lines.iter().map(|l| l.to_string()).collect();
        assert_eq!(text, vec!["prior"]);
    }

    #[test]
    fn clear_current_turn_removes_rule_separator() {
        let mut transcript = TranscriptWidget::new();
        transcript.push_transcript_line("prior".to_string());
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("response");
        transcript.clear_current_turn();
        assert!(!transcript.has_current_turn());
        let lines = transcript.scrollable.visible_lines();
        let text: Vec<String> = lines.iter().map(|l| l.to_string()).collect();
        assert_eq!(text, vec!["prior"]);
        assert!(!text
            .iter()
            .any(|l| l.chars().all(|c| c == '─') && !l.is_empty()));
    }

    #[test]
    fn finish_turn_keeps_tool_lines_in_transcript_between_prompt_and_response() {
        let mut transcript = TranscriptWidget::new();
        let mut reasoning = StreamingWidget::reasoning(5);

        transcript.submit_prompt("hi".to_string());
        reasoning.push_text("thinking\n");
        transcript.push_tool_line("Done");
        transcript.push_response("**answer**");
        transcript.finish_turn();

        assert!(!transcript.has_current_turn());
        let transcript_text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        // Tool line sits between the prompt and the response, in order.
        assert_eq!(transcript_text, vec!["▍» hi", "◆ Done", "answer"]);
        assert!(!transcript_text.contains(&"thinking".to_string()));

        let reasoning_text: Vec<String> = reasoning
            .rendered_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(reasoning_text, vec!["thinking"]);
    }

    #[test]
    fn tool_line_inserted_above_streaming_response_survives_rebuild() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("streamed");
        // Finalize renders the response into the FIFO.
        LiveAreaWidget::finalize(&mut transcript, 80);

        // A tool call arriving after the response was rendered is inserted
        // above the response region and must survive a later rebuild.
        transcript.push_tool_line("grep");
        transcript.reconcile_response("streamed complete");
        transcript.finish_turn();

        let transcript_text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert!(
            transcript_text.contains(&"◆ grep".to_string()),
            "{transcript_text:?}"
        );
        assert!(
            transcript_text
                .iter()
                .any(|l| l.contains("streamed complete")),
            "{transcript_text:?}"
        );
        // Ordering: prompt, tool line, response.
        assert_eq!(transcript_text[0], "▍» hi");
        assert_eq!(transcript_text[1], "◆ grep");
    }

    #[test]
    fn tool_line_never_inserts_before_pinned_prompt_after_overflow() {
        let mut transcript = TranscriptWidget::new();
        // Completed history above the in-progress turn.
        transcript.push_transcript_line("prior".to_string());
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("resp");
        LiveAreaWidget::finalize(&mut transcript, 80);

        // A one-row viewport forces the history and the pinned prompt into
        // terminal scrollback; both markers clamp to the FIFO head.
        let overflow: Vec<String> = transcript
            .take_overflow(1, 80, &input_ctx("", 0))
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert!(overflow.contains(&"▍» hi".to_string()), "{overflow:?}");

        // A tool call arriving after the overflow must land after the
        // prompt in terminal scrollback order and before the response line
        // left in the FIFO.
        transcript.push_tool_line("grep");

        let mut order = overflow;
        order.extend(
            transcript
                .scrollable
                .visible_lines()
                .iter()
                .map(|l| l.to_string()),
        );
        let prompt = order.iter().position(|l| l == "▍» hi").unwrap();
        let tool = order.iter().position(|l| l == "◆ grep").unwrap();
        let response = order.iter().position(|l| l == "resp").unwrap();
        assert!(
            tool > prompt,
            "tool line landed before the prompt: {order:?}"
        );
        assert!(
            tool < response,
            "tool line must sit above the streaming response: {order:?}"
        );
    }

    #[test]
    fn tool_line_stays_below_prompt_when_response_marker_clamps_to_turn_start() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());

        // Simulate the degenerate post-overflow marker state while the
        // prompt is still the FIFO head. The prompt end is tracked
        // separately, so a tool line must be inserted after the prompt even
        // when both the turn and response markers point at index 0.
        transcript.turn_start = Some(0);
        transcript.response_start = Some(0);

        transcript.push_tool_line("grep");

        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(
            text,
            vec!["▍» hi".to_string(), "◆ grep".to_string()],
            "tool line must not be inserted before a prompt still in the FIFO"
        );
    }

    #[test]
    fn transcript_line_inserted_before_pinned_turn() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("resp");
        transcript.push_transcript_line("system note".to_string());
        let lines = transcript.scrollable.visible_lines();
        let text: Vec<String> = lines.iter().map(|l| l.to_string()).collect();
        // "system note" appears above the pinned turn.
        assert_eq!(text[0], "system note");
        assert!(text.contains(&"▍» hi".to_string()));
    }

    #[test]
    fn transcript_block_no_active_turn_is_contiguous() {
        let mut transcript = TranscriptWidget::new();
        transcript.push_transcript_block(vec![
            "line one".to_string(),
            "line two".to_string(),
            "line three".to_string(),
        ]);
        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        // No blank lines between the block's lines.
        assert_eq!(text, vec!["line one", "line two", "line three"]);
    }

    #[test]
    fn transcript_block_no_active_turn_pads_once_before_block() {
        let mut transcript = TranscriptWidget::new();
        transcript.push_transcript_line("prior".to_string());
        transcript.push_transcript_block(vec!["line one".to_string(), "line two".to_string()]);
        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        // Two blank lines before the block (completed-history padding), then
        // the block lines contiguously.
        assert_eq!(text, vec!["prior", "", "", "line one", "line two"]);
    }

    #[test]
    fn transcript_block_inserted_before_pinned_turn() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("resp");
        transcript.push_transcript_block(vec!["block one".to_string(), "block two".to_string()]);
        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        // The block lines appear above the pinned turn, contiguously. The
        // turn starts at index 0 (no prior content), so no blank separator
        // is inserted (mirroring `push_styled_line`). The response is still
        // in the accumulator (not yet rebuilt into the FIFO).
        assert_eq!(text, vec!["block one", "block two", "▍» hi"]);
    }

    #[test]
    fn transcript_block_inserted_before_pinned_turn_with_prior_content() {
        // Prior content means `submit_prompt` pushes a separator rule, so the
        // turn is pinned at index > 0 and the `t > 0` blank-separator branch
        // runs. The block lines stay contiguous above the pinned turn, with
        // exactly one blank separator between the block and the prompt.
        let mut transcript = TranscriptWidget::new();
        transcript.push_transcript_line("prior".to_string());
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("resp");
        transcript.push_transcript_block(vec!["block one".to_string(), "block two".to_string()]);
        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(
            text,
            vec![
                "prior",
                "────────────────────────────────────────",
                "block one",
                "block two",
                "",
                "▍» hi"
            ]
        );
    }

    #[test]
    fn transcript_block_single_line_matches_single_line_insertion() {
        // A one-line block inserted during a turn must produce the same FIFO
        // layout as `push_styled_line`, including when prior content pins the
        // turn at index > 0 (exercising the blank-separator branch).
        let mut block = TranscriptWidget::new();
        block.push_transcript_line("prior".to_string());
        block.submit_prompt("hi".to_string());
        block.push_response("resp");
        block.push_transcript_block(vec!["system note".to_string()]);

        let mut single = TranscriptWidget::new();
        single.push_transcript_line("prior".to_string());
        single.submit_prompt("hi".to_string());
        single.push_response("resp");
        single.push_transcript_line("system note".to_string());

        let block_text: Vec<String> = block
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        let single_text: Vec<String> = single
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(block_text, single_text);
    }

    #[test]
    fn take_overflow_drains_in_progress_turn() {
        let mut transcript = TranscriptWidget::new();
        // Completed history.
        transcript.push_transcript_line("prior".to_string());
        // In-progress turn: pinned at the prompt line.
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("resp");
        LiveAreaWidget::finalize(&mut transcript, 80);

        // Only 1 row available. The FIFO drains its head unconditionally,
        // so the prompt is now scrollback and the tail "resp" stays on
        // screen.
        let overflow = transcript.take_overflow(1, 80, &input_ctx("", 0));
        let overflow_text: Vec<String> = overflow.iter().map(|l| l.to_string()).collect();
        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(
            overflow_text,
            vec![
                "prior".to_string(),
                motif::glint_rule(79).to_string(),
                "▍» hi".to_string()
            ]
        );
        assert_eq!(text, vec!["resp"]);
    }

    #[test]
    fn take_overflow_drains_wrapped_head_lines_unconditionally() {
        let mut transcript = TranscriptWidget::new();
        // A long prior line that wraps to many rows.
        transcript.push_transcript_line("abcdefghijklmnopqrstuvwxyz".to_string());
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("resp");
        LiveAreaWidget::finalize(&mut transcript, 10);

        // Width 10: the prior line wraps to 3 rows. With 1 available row,
        // the wrapped-aware overflow drain rolls through the head (long
        // prior, separator, prompt) until only one wrapped row remains: the
        // response tail.
        let overflow = transcript.take_overflow(1, 10, &input_ctx("", 0));
        let overflow_text: Vec<String> = overflow.iter().map(|l| l.to_string()).collect();
        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(
            overflow_text,
            vec![
                "abcdefghijklmnopqrstuvwxyz".to_string(),
                motif::glint_rule(9).to_string(),
                "▍» hi".to_string()
            ]
        );
        assert_eq!(text, vec!["resp"]);
    }

    #[test]
    fn clear_current_turn_still_truncates_to_recorded_start_after_overflow() {
        let mut transcript = TranscriptWidget::new();

        // A completed turn remains in the FIFO before the current one.
        transcript.submit_prompt("first".to_string());
        transcript.push_response("first response");
        transcript.finish_turn();

        transcript.push_transcript_line("completed system note".to_string());

        // The current turn starts after that completed content.
        transcript.submit_prompt("current".to_string());
        transcript.push_response("current response");
        LiveAreaWidget::finalize(&mut transcript, 80);

        // Drain the head far enough that the turn start index shifts but the
        // pre-turn completed content stays in the FIFO.
        let overflow = transcript.take_overflow(5, 80, &input_ctx("", 0));
        assert!(!overflow.is_empty());

        transcript.clear_current_turn();

        assert!(!transcript.has_current_turn());
        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert!(!text.contains(&"▍» current".to_string()));
        assert!(
            text.contains(&"completed system note".to_string()),
            "completed content before the turn start must survive: {text:?}"
        );
    }

    #[test]
    fn streaming_response_accumulates_across_frames() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());

        // Stream the response word-by-word, finalizing after each chunk the
        // way `compose` does every frame. Each chunk must append to the
        // previously-rendered text, not replace it.
        for word in ["hello", " ", "world", " ", "again"] {
            transcript.push_response(word);
            LiveAreaWidget::finalize(&mut transcript, 80);
        }

        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert!(
            text.iter().any(|l| l.contains("hello world again")),
            "streamed words must accumulate into one response line: {text:?}"
        );
    }

    #[test]
    fn streaming_response_does_not_reemit_drained_lines() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());

        // A tall streamed response. List items render as distinct logical
        // lines, so re-emission into overflow is observable.
        transcript.push_response("- one\n- two\n- three\n- four");
        LiveAreaWidget::finalize(&mut transcript, 80);
        let first: Vec<String> = transcript
            .take_overflow(1, 80, &input_ctx("", 0))
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert!(!first.is_empty());

        // Stream another chunk. The rebuild must append to the retained tail
        // and skip the lines already committed to scrollback.
        transcript.push_response("\n- five");
        LiveAreaWidget::finalize(&mut transcript, 80);
        let second: Vec<String> = transcript
            .take_overflow(1, 80, &input_ctx("", 0))
            .iter()
            .map(|l| l.to_string())
            .collect();

        for line in &first {
            assert!(
                !second.contains(line),
                "line committed to scrollback was emitted again: {line:?}\nfirst={first:?}\nsecond={second:?}"
            );
        }

        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert!(
            text.iter().any(|l| l.contains("five")),
            "the newly streamed chunk must stay visible: {text:?}"
        );
    }

    #[test]
    fn finalize_rebuilds_dirty_response_before_measuring() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("short");
        // Reconcile to a much longer response, leaving the region dirty.
        transcript.reconcile_response("a much longer response body that wraps");

        // Finalize rebuilds the dirty response into the FIFO before
        // measurement/overflow.
        LiveAreaWidget::finalize(&mut transcript, 10);
        let _ = transcript.take_overflow(2, 10, &input_ctx("", 0));
        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert!(
            text.iter().any(|l| l.contains("longer response")),
            "dirty response must be rebuilt before overflow split: {text:?}"
        );
    }

    #[test]
    fn reconcile_response_handles_multibyte_char_boundaries() {
        let mut transcript = TranscriptWidget::new();
        // Stream a partial response ending mid-multibyte, then reconcile with
        // authoritative text that shares a multibyte suffix.
        transcript.push_response("héllo wörld");
        transcript.reconcile_response("wörld done");
        assert_eq!(transcript.response_accumulator, "héllo wörld done");
    }

    /// When `sealed_response_len` lands mid-character in the authoritative
    /// `text`, the offset must snap forward to the next char boundary
    /// rather than panic.
    #[test]
    fn reconcile_response_snaps_sealed_offset_past_char_boundary() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("prompt".to_string());
        // Accumulator: "ab" (2 ASCII bytes). Seal via tool chunk so
        // sealed_response_len becomes 2.
        transcript.push_response("ab");
        transcript.push_tool_output_chunk("id1", "tool", "output");
        // Accumulator is now empty (sealed into FIFO). Push "XYZ".
        transcript.push_response("XYZ");
        // Authoritative text: "a" + U+00E9 ("é", 2 bytes) + "XYZ done".
        // Byte offset 2 lands in the middle of é.
        // Before the fix this would panic with a char-boundary assertion.
        transcript.reconcile_response("aéXYZ done");
        // After snapping sealed offset forward past é, remaining text
        // "XYZ done" is reconciled against accumulator "XYZ" — full match.
        assert_eq!(transcript.response_accumulator, "XYZ done");
    }

    #[test]
    fn reasoning_partial_is_visible_in_reasoning_widget() {
        let mut reasoning = StreamingWidget::reasoning(5);
        reasoning.push_text("thinking");
        // The partial reasoning line must be visible before any newline.
        let text: Vec<String> = reasoning
            .rendered_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert!(text.contains(&"thinking".to_string()), "{text:?}");
    }

    #[test]
    fn reasoning_trim_keeps_wrapped_tail() {
        let mut reasoning = StreamingWidget::reasoning(5);
        reasoning.push_text("abcdefghijklmnopqrstuvwxyz\n");
        reasoning.flush();

        reasoning.trim_to(2, 10);

        // The single long line is taller than the 2 visible rows, but the
        // live tail keeps it and scrolls the visible tail one wrapped row at
        // a time instead of dropping the whole logical line.
        assert_eq!(reasoning.rendered_lines().len(), 1);
        assert_eq!(reasoning.desired_rows(10), 2);
    }

    #[test]
    fn reasoning_scrolled_tail_grows_with_streaming_chunks() {
        let mut reasoning = StreamingWidget::reasoning(5);
        for i in 0..5 {
            reasoning.push_text(&format!("reasoning line {i}\n"));
        }
        assert_eq!(reasoning.desired_rows(80), 5);

        reasoning.trim_to(2, 80);
        assert_eq!(reasoning.desired_rows(80), 2);

        // Chunks that arrive after the trim grow the visible tail instead of
        // being hidden behind a stale retained-visible-rows window.
        reasoning.push_text("reasoning line 5\n");
        reasoning.push_text("reasoning line 6\n");
        assert_eq!(reasoning.desired_rows(80), 4);
    }

    #[test]
    fn reasoning_taller_allocation_does_not_resurrect_scrolled_rows() {
        let mut reasoning = StreamingWidget::reasoning(5);
        reasoning.push_text("abcdefghijklmnopqrstuvwxyz\n");
        reasoning.flush();

        reasoning.trim_to(2, 10);
        assert_eq!(reasoning.desired_rows(10), 2);

        // A later taller allocation must not bring back the wrapped rows
        // that already scrolled off the head of this live tail.
        reasoning.trim_to(4, 10);
        assert_eq!(reasoning.desired_rows(10), 2);
    }

    #[test]
    fn reasoning_short_trailing_line_does_not_unscroll_head() {
        let mut reasoning = StreamingWidget::reasoning(5);
        reasoning.push_text("abcdefghijklmnopqrstuvwxyz\n");
        reasoning.push_text("tail\n");

        // The head line wraps to 5 body rows at outer width 10 (6 body
        // columns); the short trailing line is 1 row. With a 2-row
        // allocation the scrolled offset must stay 4 (four rows of the head
        // line hidden), not be clamped against the short tail line back to
        // zero.
        reasoning.trim_to(2, 10);
        assert_eq!(reasoning.desired_rows(10), 2);
        assert_eq!(reasoning.scrolled.get(), 4);
    }

    #[test]
    fn reasoning_wider_viewport_does_not_resurrect_scrolled_head() {
        let mut reasoning = StreamingWidget::reasoning(5);
        reasoning.push_text("abcdefghijklmnopqrstuvwxyz\n");
        reasoning.flush();

        reasoning.trim_to(2, 10);
        assert_eq!(reasoning.desired_rows(10), 2);
        assert_eq!(reasoning.scrolled.get(), 3);

        // At width 80 the whole line fits on a single body row. The three
        // rows hidden at width 10 correspond to a prefix that still occupies
        // one wide row, so the previously hidden characters must not
        // reappear; the tail asks for no visible rows until new content
        // arrives.
        assert_eq!(reasoning.desired_rows(80), 0);
        assert_eq!(reasoning.scrolled.get(), 1);
    }

    #[test]
    fn reasoning_narrower_viewport_does_not_hide_new_wraps() {
        let mut reasoning = StreamingWidget::reasoning(5);
        reasoning.push_text("abcdefghijklmnopqrstuvwxyz\n");
        reasoning.flush();

        // At outer width 10 the body gutter leaves 6 body columns, so the
        // 26-char word wraps to 5 rows.
        assert_eq!(reasoning.desired_rows(10), 5);
        // Nothing has scrolled off yet, so narrowing the body to a single
        // column must ask for all 26 newly wrapped rows rather than
        // clamping to the previous five visible rows.
        assert_eq!(reasoning.desired_rows(5), 26);
    }

    #[test]
    fn reasoning_clear_resets_scrolled_tail() {
        let mut reasoning = StreamingWidget::reasoning(5);
        reasoning.push_text("first\nsecond\nthird\n");
        reasoning.trim_to(1, 80);
        assert_eq!(reasoning.desired_rows(80), 1);

        reasoning.clear();
        assert!(reasoning.is_empty());
        assert_eq!(reasoning.desired_rows(80), 0);

        reasoning.push_text("fresh\n");
        assert_eq!(reasoning.desired_rows(80), 1);
    }

    #[test]
    fn reasoning_is_empty_when_never_fed() {
        let reasoning = StreamingWidget::reasoning(5);
        assert!(reasoning.is_empty());
        assert_eq!(reasoning.desired_rows(80), 0);
    }

    #[test]
    fn reasoning_reports_uncapped_desired_height() {
        let mut reasoning = StreamingWidget::reasoning(5);
        for i in 0..10 {
            reasoning.push_text(&format!("reasoning line {i}\n"));
        }
        // The child component itself is uncapped; the transcript enforces
        // the 5-row band cap during finalize/measurement.
        assert_eq!(reasoning.desired_rows(80), 10);
    }

    #[test]
    fn reasoning_desired_rows_are_wrapped_rows() {
        // The body gutter leaves 6 columns at outer width 10, so a 26-char
        // word wraps to 5 rows.
        let mut reasoning = StreamingWidget::reasoning(5);
        reasoning.push_text("abcdefghijklmnopqrstuvwxyz");
        assert_eq!(reasoning.desired_rows(10), 5);

        // A 52-char word wraps to 9 six-column rows, still reporting its
        // natural wrapped height at the component level even though the
        // transcript band cap is 5 rows.
        let mut reasoning = StreamingWidget::reasoning(5);
        reasoning.push_text("abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz");
        assert_eq!(reasoning.desired_rows(10), 9);
    }

    #[test]
    fn streaming_widget_with_title_renders_title_line() {
        let ctx = input_ctx("", 0);
        let mut widget = StreamingWidget::new(reasoning_stream_line, 5, 10)
            .with_title_prefix("◆ ")
            .with_body_indent(4);
        widget.set_title("LIVE TITLE");
        for i in 0..8 {
            widget.push_text(&format!("line {i}\n"));
        }

        assert_eq!(widget.desired_height(20, &ctx), 6);
        assert!(widget.take_overflow(1, 20, &ctx).is_empty());

        let area = Rect::new(0, 0, 20, 5);
        let mut buf = Buffer::empty(area);
        widget.render(area, &mut buf, &ctx);

        let rows = rendered_rows(&buf, 20, 5);
        assert!(rows[0].contains("◆ LIVE TITLE"), "{rows:?}");
        assert!(rows.iter().any(|r| r.contains("    line 7")), "{rows:?}");
        assert!(!rows.iter().any(|r| r.contains("line 0")), "{rows:?}");
    }

    #[test]
    fn streaming_widget_wrapped_body_indents_continuations_and_keeps_title_at_column_zero() {
        let ctx = input_ctx("", 0);
        let mut widget = StreamingWidget::new(reasoning_stream_line, 10, 10)
            .with_title_prefix("◆ ")
            .with_body_indent(4);
        widget.set_title("TITLE");
        widget.push_text("abcdefghijklmnopqrstuvwxyz\n");

        let width = 10;
        let area = Rect::new(0, 0, width, 8);
        let mut buf = Buffer::empty(area);
        widget.render(area, &mut buf, &ctx);

        let rows = rendered_rows(&buf, width, 8);
        assert_eq!(rows[0].trim_end(), "◆ TITLE", "{rows:?}");

        // Body gutter is 4 cells at width 10, leaving 6 body columns. The
        // 26-char word wraps into five rows, and every body row carries the
        // reserved gutter instead of only the first one.
        assert_eq!(rows[1].trim_end(), "    abcdef", "{rows:?}");
        assert_eq!(rows[2].trim_end(), "    ghijkl", "{rows:?}");
        assert_eq!(rows[3].trim_end(), "    mnopqr", "{rows:?}");
        assert_eq!(rows[4].trim_end(), "    stuvwx", "{rows:?}");
        assert_eq!(rows[5].trim_end(), "    yz", "{rows:?}");
    }

    #[test]
    fn streaming_widget_left_margin_offsets_title_and_body() {
        let ctx = input_ctx("", 0);
        let mut widget = StreamingWidget::reasoning(5).with_left_margin(1);
        widget.set_title("TITLE");
        widget.push_text("abcdef\n");

        let width = 12;
        let area = Rect::new(0, 0, width, 3);
        let mut buf = Buffer::empty(area);
        widget.render(area, &mut buf, &ctx);

        let rows = rendered_rows(&buf, width, 3);
        // A one-cell left margin matches the transcript's own inset: the
        // title starts at column 1 and the four-cell body gutter follows it,
        // so the committed FIFO tail painted at the transcript's x+1 inset
        // lines up with the live band.
        assert_eq!(rows[0].trim_end(), " ◈ TITLE", "{rows:?}");
        assert_eq!(rows[1].trim_end(), "     abcdef", "{rows:?}");
    }

    #[test]
    fn reasoning_title_uses_chrome_gold_style_distinct_from_tool_headers() {
        let ctx = input_ctx("", 0);

        // Reasoning headers render the glyph in chrome and the label in gold
        // bold, making them stronger than the nickel italic reasoning body.
        let mut reasoning = StreamingWidget::reasoning(5).with_left_margin(1);
        reasoning.set_title("clanking");
        let area = Rect::new(0, 0, 12, 1);
        let mut buf = Buffer::empty(area);
        reasoning.render(area, &mut buf, &ctx);

        assert_eq!(buf[(1, 0)].symbol(), "◈");
        assert_eq!(buf[(1, 0)].style().fg, Some(DEFAULT_THEME.chrome));
        assert_eq!(buf[(3, 0)].style().fg, Some(DEFAULT_THEME.heading_primary));
        assert!(buf[(3, 0)].style().add_modifier.contains(Modifier::BOLD));

        // The shared `◆` tool-header path remains nickel italic, not gold
        // bold, even when the same title text is rendered through it.
        let mut tool_like = StreamingWidget::new(reasoning_stream_line, 5, 10)
            .with_title_prefix("◆ ")
            .render_title_when_empty();
        tool_like.set_title("clanking");
        let mut tool_buf = Buffer::empty(area);
        tool_like.render(area, &mut tool_buf, &ctx);

        assert_eq!(tool_buf[(0, 0)].symbol(), "◆");
        assert_eq!(tool_buf[(0, 0)].style().fg, Some(DEFAULT_THEME.chrome));
        assert_eq!(tool_buf[(2, 0)].style().fg, Some(DEFAULT_THEME.subtle));
        assert!(tool_buf[(2, 0)]
            .style()
            .add_modifier
            .contains(Modifier::ITALIC));
        assert!(!tool_buf[(2, 0)]
            .style()
            .add_modifier
            .contains(Modifier::BOLD));
    }

    #[test]
    fn committed_stream_tail_indents_wrapped_body_rows_and_title_starts_at_column_zero() {
        let mut transcript = TranscriptWidget::new();
        transcript.last_width = 11;

        let mut tool = StreamingWidget::tool(10).with_title("TITLE");
        tool.push_text("abcdefghijklmnopqrstuvwxyz\n");
        let block = transcript.commit_stream_block(tool);

        let rows = full_rendered_rows(&block, 10);
        assert_eq!(rows[0].trim_end(), "◆ TITLE", "{rows:?}");
        assert_eq!(rows[1].trim_end(), "    abcdef", "{rows:?}");
        assert_eq!(rows[2].trim_end(), "    ghijkl", "{rows:?}");
        assert_eq!(rows[3].trim_end(), "    mnopqr", "{rows:?}");
        assert_eq!(rows[4].trim_end(), "    stuvwx", "{rows:?}");
        assert_eq!(rows[5].trim_end(), "    yz", "{rows:?}");
    }

    #[test]
    fn committed_empty_tool_stream_keeps_call_title() {
        let mut transcript = TranscriptWidget::new();
        transcript.last_width = 20;

        let tool = StreamingWidget::tool(10).with_title("grep foo");
        let block = transcript.commit_stream_block(tool);

        let rows = full_rendered_rows(&block, 20);
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].trim_end(), "◆ grep foo", "{rows:?}");
    }

    #[test]
    fn empty_tool_stream_collapses_live_despite_commit_title() {
        let ctx = input_ctx("", 0);
        let tool = StreamingWidget::tool(10).with_title("grep foo");

        assert!(tool.is_empty());
        assert_eq!(tool.min_height(20, &ctx), 0);
        assert_eq!(tool.desired_height(20, &ctx), 0);
        assert_eq!(tool.max_height(20, &ctx), 0);
    }

    #[test]
    fn empty_reasoning_stats_title_renders_live_and_exposes_title() {
        let ctx = input_ctx("", 0);
        let mut reasoning = StreamingWidget::reasoning(5);
        reasoning.set_title("turn 1 stats");

        assert!(reasoning.is_empty());
        assert_eq!(reasoning.min_height(20, &ctx), 1);
        assert_eq!(reasoning.desired_height(20, &ctx), 1);
        assert_eq!(reasoning.max_height(20, &ctx), 1);

        let area = Rect::new(0, 0, 20, 1);
        let mut buf = Buffer::empty(area);
        reasoning.render(area, &mut buf, &ctx);

        let rows = rendered_rows(&buf, 20, 1);
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].trim_end(), "◈ turn 1 stats", "{rows:?}");

        let title = reasoning.title_line().expect("title should be exposed");
        let rows = full_rendered_rows(&[title], 20);
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].trim_end(), "◈ turn 1 stats", "{rows:?}");

        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("answer");
        transcript.finish_turn();
        transcript.commit_reasoning_title(reasoning);

        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(
            text,
            vec![
                "▍» hi".to_string(),
                "answer".to_string(),
                "◈ turn 1 stats".to_string(),
            ]
        );
    }

    #[test]
    fn streaming_widget_title_collapses_when_idle() {
        let ctx = input_ctx("", 0);
        let mut widget = StreamingWidget::new(reasoning_stream_line, 5, 10).with_title_prefix("◆ ");
        widget.set_title("LIVE");

        assert!(widget.is_empty());
        assert_eq!(widget.min_height(20, &ctx), 0);
        assert_eq!(widget.desired_height(20, &ctx), 0);
        assert_eq!(widget.max_height(20, &ctx), 0);
    }

    #[test]
    fn streaming_widget_wrapping_title_paints_stream_after_measured_title_rows() {
        let ctx = input_ctx("", 0);
        let mut widget = StreamingWidget::new(reasoning_stream_line, 5, 10).with_title_prefix("◆ ");
        widget.set_title("THIS TITLE WRAPS");
        widget.push_text("one\ntwo\nthree\n");

        let width = 10;
        let title_rows = widget.title_rows(width, &ctx) as usize;
        assert!(
            title_rows > 1,
            "expected wrapping title, got {title_rows} row"
        );

        let area = Rect::new(0, 0, width, (title_rows + 3) as u16);
        let mut buf = Buffer::empty(area);
        widget.render(area, &mut buf, &ctx);

        let rows = rendered_rows(&buf, width, (title_rows + 3) as u16);
        assert!(
            rows[..title_rows].iter().any(|r| r.contains("TITLE")),
            "{rows:?}"
        );
        assert!(
            !rows[..title_rows].iter().any(|r| r.contains("one")),
            "{rows:?}"
        );
        assert!(
            rows[title_rows..].iter().any(|r| r.contains("one")),
            "{rows:?}"
        );
    }

    #[test]
    fn transcript_tool_desired_height_caps_at_stream_max_rows() {
        let ctx = input_ctx("", 0);
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("answer");
        for i in 0..8 {
            transcript.push_tool_output_chunk("b1", "bash", &format!("tool {i}\n"));
        }

        let cols = 40;
        LiveAreaWidget::finalize(&mut transcript, cols);

        // The tool stream has 8 lines pushed but its body is capped at
        // STREAM_MAX_ROWS (5). With the title "◆ bash", desired height is
        // 1 (title) + 5 (body cap) = 6.
        let tool_rows = transcript.tools_desired_height(cols - 1, &ctx);
        assert_eq!(tool_rows, 6);
    }

    #[test]
    fn transcript_render_orders_fifo_then_live_tools() {
        let ctx = input_ctx("", 0);
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        transcript.push_tool_line("grep");
        transcript.push_tool_output_chunk("b1", "bash", "stdout line\n");
        transcript.push_response("answer");

        let cols = 40;
        LiveAreaWidget::finalize(&mut transcript, cols);

        // After finalize: FIFO = [▍» hi, ◆ grep, answer], live tool = [◆ bash, stdout line].
        // The FIFO renders top-anchored, then live tools below.
        // Five rows: 3 for FIFO + 2 for tool.
        let area = Rect::new(0, 0, cols, 5);
        let mut buf = Buffer::empty(area);
        LiveAreaWidget::render(&mut transcript, area, &mut buf, &ctx);
        let rows = rendered_rows(&buf, cols, area.height);

        let prompt_row = rows.iter().position(|r| r.contains("▍» hi")).unwrap();
        let tool_event_row = rows.iter().position(|r| r.contains("◆ grep")).unwrap();
        let response_row = rows.iter().position(|r| r.contains("answer")).unwrap();
        let tool_output_row = rows.iter().position(|r| r.contains("stdout line")).unwrap();

        assert!(
            prompt_row < tool_event_row,
            "prompt must render above tool-call events: {rows:?}"
        );
        assert!(
            tool_event_row < response_row,
            "tool-call events must render above the response: {rows:?}"
        );
        assert!(
            response_row < tool_output_row,
            "response must render above live tool output: {rows:?}"
        );
    }

    // ── embedded live tool slot ─────────────────────────────────

    #[test]
    fn tool_slot_buffers_completed_lines_and_trailing_partial() {
        let mut live = StreamingWidget::tool(5);
        live.push_text("first\nsecond");
        let lines: Vec<String> = live
            .rendered_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(lines, vec!["first".to_string(), "second".to_string()]);
    }

    #[test]
    fn tool_slot_trims_head_to_visible_height() {
        let mut live = StreamingWidget::tool(5);
        for i in 0..8 {
            live.push_text(&format!("line {i}\n"));
        }
        assert_eq!(live.desired_rows(80), 8);

        live.trim_to(3, 80);
        assert_eq!(live.desired_rows(80), 3);
        let lines: Vec<String> = live
            .rendered_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(
            lines,
            vec![
                "line 5".to_string(),
                "line 6".to_string(),
                "line 7".to_string(),
            ]
        );
    }

    #[test]
    fn tool_slot_clear_resets_tail() {
        let mut live = StreamingWidget::tool(5);
        live.push_text("one\ntwo\nthree\n");
        live.trim_to(1, 80);
        assert_eq!(live.desired_rows(80), 1);

        live.clear();
        assert!(live.is_empty());
        assert_eq!(live.desired_rows(80), 0);

        live.push_text("fresh\n");
        assert_eq!(live.desired_rows(80), 1);
    }

    #[test]
    fn tool_slot_strips_ansi_escape_sequences() {
        let mut live = StreamingWidget::tool(5);
        live.push_text("\u{1b}[31mred\u{1b}[0m normal\n");
        let lines: Vec<String> = live
            .rendered_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(lines, vec!["red normal".to_string()]);
    }

    #[test]
    fn authoritative_tool_result_replaces_missing_partial_or_complete_chunks_once() {
        let output = "zero\none\ntwo\nthree\nfour\nfive\nsix";
        for history in [None, Some("zero\ntw"), Some(output), Some("stale output")] {
            let mut transcript = TranscriptWidget::new();
            transcript.push_response("before");
            if let Some(history) = history {
                transcript.push_tool_output_chunk("c1", "Bash(run)", history);
                transcript.tools.get_mut("c1").unwrap().trim_to(1, 80);
            }
            transcript.reconcile_tool_result("c1", "Bash(run)", output);
            transcript.reconcile_tool_result("c1", "Bash(run)", "duplicate");
            transcript.push_tool_output_chunk("c1", "Bash(run)", "late chunk");
            transcript.push_task_progress("c1", "Scout", "Bash(run)", "", "late", None, None);
            assert!(transcript.tools.is_empty());
            assert!(transcript.tool_calls_by_id.is_empty());
            transcript.reconcile_tool_calls(&["Bash(run)".into()]);
            transcript.push_response("after");
            transcript.finish_turn();
            let lines: Vec<String> = transcript
                .scrollable
                .visible_lines()
                .iter()
                .map(|line| line.to_string())
                .collect();
            assert_eq!(
                lines,
                vec![
                    "before",
                    "◆ Bash(run)",
                    "    two",
                    "    three",
                    "    four",
                    "    five",
                    "    six",
                    "after"
                ],
                "history: {history:?}"
            );
        }
    }

    #[test]
    fn empty_authoritative_tool_result_preserves_chunk_history() {
        let mut transcript = TranscriptWidget::new();
        transcript.push_tool_output_chunk("c1", "Bash(run)", "retained partial");
        transcript.reconcile_tool_result("c1", "Bash(run)", "");
        transcript.reconcile_tool_result("c2", "Read(file)", "");
        let lines: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|line| line.to_string())
            .collect();
        assert_eq!(
            lines,
            vec!["◆ Bash(run)", "    retained partial", "◆ Read(file)"]
        );
    }

    #[test]
    fn authoritative_task_result_preserves_progress_title_not_progress_body() {
        let mut transcript = TranscriptWidget::new();
        transcript.push_task_progress(
            "t1",
            "Scout",
            "Task(find)",
            "thinking",
            "progress",
            None,
            None,
        );
        let title = transcript.tools["t1"].title().unwrap().to_string();
        transcript.reconcile_tool_result("t1", "Task(find)", "final answer");
        let lines: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|line| line.to_string())
            .collect();
        assert_eq!(lines, vec![format!("◆ {title}"), "    final answer".into()]);
    }

    #[test]
    fn autonomous_tool_result_retains_tail_and_response_order_without_prompt() {
        let mut transcript = TranscriptWidget::new();
        transcript.push_response("before");
        for i in 0..8 {
            transcript.push_tool_output_chunk("c1", "Bash(run)", &format!("line {i}\n"));
        }
        transcript.commit_tool_result("c1", "Bash(run)");
        transcript.commit_tool_result("c1", "Bash(run)");
        transcript.reconcile_tool_calls(&["Bash(run)".into()]);
        transcript.push_response("after");
        assert!(!transcript.has_current_turn());
        assert!(transcript.tools.is_empty());
        transcript.finish_turn();

        let lines: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|line| line.to_string())
            .collect();
        assert_eq!(
            lines,
            vec![
                "before",
                "◆ Bash(run)",
                "    line 3",
                "    line 4",
                "    line 5",
                "    line 6",
                "    line 7",
                "after"
            ]
        );
        transcript.submit_prompt("later correction".into());
        transcript.clear_current_turn();
        assert_eq!(
            transcript
                .scrollable
                .visible_lines()
                .iter()
                .map(|line| line.to_string())
                .collect::<Vec<_>>(),
            lines
        );
    }

    #[test]
    fn autonomous_pending_tools_reconcile_without_prompt() {
        let mut transcript = TranscriptWidget::new();
        transcript.push_tool_output_chunk("c1", "Bash(run)", "retained output");
        transcript.reconcile_tool_calls(&["Bash(run)".into(), "Read(file)".into()]);
        assert!(!transcript.has_current_turn());
        transcript.finish_turn();
        let lines: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|line| line.to_string())
            .collect();
        assert_eq!(
            lines,
            vec!["◆ Bash(run)", "    retained output", "◆ Read(file)"]
        );
        assert!(transcript.tools.is_empty());
    }

    #[test]
    fn committed_stream_tool_uses_title_plus_five_row_tail_exactly_once() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("answer");
        let calls = vec!["Bash(command=\"run\")".to_string()];
        transcript.reconcile_tool_calls(&calls);
        for i in 0..8 {
            transcript.push_tool_output_chunk(
                "c1",
                "Bash(command=\"run\")",
                &format!("line {i}\n"),
            );
        }

        // A repeated completion for the same call must be ignored.
        transcript.commit_tool_result("c1", "Bash(command=\"run\")");
        transcript.commit_tool_result("c1", "Bash(command=\"run\")");
        transcript.finish_turn();

        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(
            text.iter()
                .filter(|l| *l == "◆ Bash(command=\"run\")")
                .count(),
            1,
            "streaming tool must commit exactly one title row: {text:?}"
        );
        let title = text
            .iter()
            .position(|l| l == "◆ Bash(command=\"run\")")
            .unwrap();
        let answer = text.iter().position(|l| l == "answer").unwrap();
        assert_eq!(text[0], "▍» hi");
        assert!(
            answer < title,
            "response text sealed before tool chunk appears before tool block: {text:?}"
        );
        assert_eq!(text[title + 1], "    line 3");
        assert!(text.contains(&"    line 7".to_string()), "{text:?}");
        assert!(!text.contains(&"    line 0".to_string()), "{text:?}");
    }

    #[test]
    fn dropped_tool_result_is_reconciled_at_finish_turn() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("answer");
        let calls = vec!["Bash(command=\"run\")".to_string()];
        transcript.reconcile_tool_calls(&calls);
        for i in 0..8 {
            transcript.push_tool_output_chunk(
                "c1",
                "Bash(command=\"run\")",
                &format!("line {i}\n"),
            );
        }

        // No ToolResult event: the safety net in `finish_turn` must commit
        // the stream rather than silently dropping the call.
        transcript.finish_turn();

        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(
            text.iter()
                .filter(|l| *l == "◆ Bash(command=\"run\")")
                .count(),
            1,
            "{text:?}"
        );
        let title = text
            .iter()
            .position(|l| l == "◆ Bash(command=\"run\")")
            .unwrap();
        assert_eq!(text[title + 1], "    line 3");
        assert!(text.contains(&"    line 7".to_string()), "{text:?}");
        assert!(!text.contains(&"    line 0".to_string()), "{text:?}");
    }

    #[test]
    fn turn_complete_after_commit_does_not_duplicate_tool() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("answer");

        // ToolResult arrives before the TurnComplete that seeds the list.
        transcript.commit_tool_result("g1", "Grep(pattern=\"fn main\")");
        let calls = vec!["Grep(pattern=\"fn main\")".to_string()];
        transcript.reconcile_tool_calls(&calls);
        transcript.finish_turn();

        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(
            text.iter()
                .filter(|l| *l == "◆ Grep(pattern=\"fn main\")")
                .count(),
            1,
            "{text:?}"
        );
    }

    #[test]
    fn later_turn_complete_merges_pending_calls() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("answer");

        let first = vec![
            "Grep(pattern=\"fn main\")".to_string(),
            "Bash(command=\"one\")".to_string(),
        ];
        transcript.reconcile_tool_calls(&first);
        transcript.commit_tool_result("g1", "Grep(pattern=\"fn main\")");

        // A later agent-loop iteration must not wipe the still-uncommitted
        // Bash call from the first iteration.
        let second = vec!["Glob(pattern=\"*.rs\")".to_string()];
        transcript.reconcile_tool_calls(&second);
        transcript.finish_turn();

        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(
            text.iter()
                .filter(|l| *l == "◆ Grep(pattern=\"fn main\")")
                .count(),
            1,
            "{text:?}"
        );
        assert_eq!(
            text.iter()
                .filter(|l| *l == "◆ Bash(command=\"one\")")
                .count(),
            1,
            "{text:?}"
        );
        assert_eq!(
            text.iter()
                .filter(|l| *l == "◆ Glob(pattern=\"*.rs\")")
                .count(),
            1,
            "{text:?}"
        );
    }

    #[test]
    fn reasoning_title_commits_after_response() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("answer");

        let mut reasoning = StreamingWidget::reasoning(TranscriptWidget::STREAM_MAX_ROWS);
        reasoning.set_title("turn 1 stats");
        reasoning.push_text("thinking\n");
        reasoning.flush();
        transcript.finish_turn();
        transcript.commit_reasoning_title(reasoning);

        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(
            text,
            vec![
                "▍» hi".to_string(),
                "answer".to_string(),
                "◈ turn 1 stats".to_string(),
            ]
        );
        assert!(
            !text.iter().any(|l| l.contains("thinking")),
            "reasoning body must be cleared, not committed: {text:?}"
        );
    }

    #[test]
    fn reasoning_title_commits_after_response_exactly_once() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("answer");

        let mut reasoning = StreamingWidget::reasoning(TranscriptWidget::STREAM_MAX_ROWS);
        reasoning.set_title("turn 1 stats");
        for i in 0..8 {
            reasoning.push_text(&format!("thinking {i}\n"));
        }
        reasoning.flush();
        transcript.finish_turn();
        transcript.commit_reasoning_title(reasoning);

        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(
            text.iter().filter(|l| *l == "◈ turn 1 stats").count(),
            1,
            "reasoning must commit exactly one glyph-prefixed header row: {text:?}"
        );
        let title = text.iter().position(|l| l == "◈ turn 1 stats").unwrap();
        let answer = text.iter().position(|l| l == "answer").unwrap();
        assert_eq!(text[0], "▍» hi");
        assert!(
            answer < title,
            "reasoning title must be the final line of the turn: {text:?}"
        );
        assert_eq!(title, text.len() - 1, "title must be last: {text:?}");
        assert!(
            text[title].contains(glyph::REASONING),
            "reasoning header must carry the reasoning glyph: {text:?}"
        );
        assert!(
            !text[title].contains('◆'),
            "reasoning header must use the reasoning glyph, not the tool diamond: {text:?}"
        );
        assert!(
            !text.iter().any(|l| l.contains("thinking")),
            "reasoning body must not enter the FIFO: {text:?}"
        );
    }

    #[test]
    fn empty_reasoning_commits_no_title() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("answer");
        transcript.finish_turn();

        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(text, vec!["▍» hi".to_string(), "answer".to_string()]);
        assert!(
            !text.iter().any(|l| l.contains(glyph::REASONING)),
            "empty reasoning must not commit a header: {text:?}"
        );
    }

    #[test]
    fn finish_turn_orders_prompt_tools_response_reasoning_title() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        let mut reasoning = StreamingWidget::reasoning(TranscriptWidget::STREAM_MAX_ROWS);
        reasoning.set_title("turn 1 stats");
        reasoning.push_text("thinking\n");
        reasoning.flush();
        transcript.push_tool_line("grep");
        transcript.push_response("answer");
        transcript.finish_turn();
        transcript.commit_reasoning_title(reasoning);

        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(
            text,
            vec![
                "▍» hi".to_string(),
                "◆ grep".to_string(),
                "answer".to_string(),
                "◈ turn 1 stats".to_string(),
            ]
        );
    }

    #[test]
    fn reasoning_commit_is_title_only_after_short_display() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("answer");

        let mut reasoning = StreamingWidget::reasoning(TranscriptWidget::STREAM_MAX_ROWS);
        reasoning.set_title("turn 1 stats");
        for i in 0..8 {
            reasoning.push_text(&format!("thinking {i}\n"));
        }
        reasoning.flush();

        // Simulate a contested frame where the band is transiently painted
        // into a two-row body viewport; the live display may trim the body
        // but the finish commit must discard it entirely.
        let ctx = input_ctx("", 0);
        {
            let area = Rect::new(0, 0, 40, 3);
            let mut buf = Buffer::empty(area);
            LiveAreaWidget::render(&mut reasoning, area, &mut buf, &ctx);
        }

        transcript.finish_turn();
        transcript.commit_reasoning_title(reasoning);

        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(
            text,
            vec![
                "▍» hi".to_string(),
                "answer".to_string(),
                "◈ turn 1 stats".to_string(),
            ]
        );
        assert!(
            !text.iter().any(|l| l.contains("thinking")),
            "reasoning body must be discarded regardless of the live display: {text:?}"
        );
    }

    #[test]
    fn reasoning_body_stays_out_of_fifo_after_commit() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("answer");
        let mut reasoning = StreamingWidget::reasoning(TranscriptWidget::STREAM_MAX_ROWS);
        reasoning.set_title("turn 1 stats");
        reasoning.push_text("thinking\n");
        reasoning.flush();
        LiveAreaWidget::finalize(&mut transcript, 80);

        // Live reasoning lives in the top-level band, not the FIFO.
        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert!(!text.iter().any(|l| l.contains("thinking")), "{text:?}");
        assert!(!text.iter().any(|l| l.contains("turn 1 stats")), "{text:?}");

        let live: Vec<String> = reasoning
            .rendered_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(live, vec!["thinking".to_string()]);

        transcript.finish_turn();
        transcript.commit_reasoning_title(reasoning);
        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert!(
            text.iter().any(|l| l.contains("◈ turn 1 stats")),
            "reasoning title must commit as the final FIFO line: {text:?}"
        );
        assert!(
            !text.iter().any(|l| l.contains("thinking")),
            "reasoning body must never enter the FIFO: {text:?}"
        );
    }

    #[test]
    fn all_tools_commit_uniformly_including_read_and_edit() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("answer");
        let calls = vec![
            "Grep(pattern=\"fn main\")".to_string(),
            "Read(file_path=\"x\")".to_string(),
            "Edit(file_path=\"y\")".to_string(),
        ];
        transcript.reconcile_tool_calls(&calls);
        transcript.commit_tool_result("g1", "Grep(pattern=\"fn main\")");
        transcript.finish_turn();

        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(
            text.iter()
                .filter(|l| *l == "◆ Grep(pattern=\"fn main\")")
                .count(),
            1,
            "{text:?}"
        );
        // Read is no longer filtered — all tools participate uniformly.
        assert_eq!(
            text.iter()
                .filter(|l| *l == "◆ Read(file_path=\"x\")")
                .count(),
            1,
            "Read must now appear in the transcript: {text:?}"
        );
        assert_eq!(
            text.iter()
                .filter(|l| *l == "◆ Edit(file_path=\"y\")")
                .count(),
            1,
            "Edit must now appear in the transcript: {text:?}"
        );
    }

    #[test]
    fn non_streaming_tool_seals_accumulated_text_before_inserting_block() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("pre-tool text");
        // Non-streaming: commit_tool_result with no prior chunk.
        transcript.commit_tool_result("r1", "Read(file_path=\"x\")");
        transcript.push_response("post-tool text");
        let calls = vec!["Read(file_path=\"x\")".to_string()];
        transcript.reconcile_tool_calls(&calls);
        transcript.finish_turn();

        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        let pre = text.iter().position(|l| l.contains("pre-tool")).unwrap();
        let read = text
            .iter()
            .position(|l| l == "◆ Read(file_path=\"x\")")
            .unwrap();
        let post = text.iter().position(|l| l.contains("post-tool")).unwrap();
        assert!(
            pre < read && read < post,
            "pre-tool text must appear before the ◆ Read block: {text:?}"
        );
    }

    #[test]
    fn multi_tool_render_clamped_to_area_keeps_fifo_row() {
        let ctx = input_ctx("", 0);
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        // Two live tools whose combined desired height exceeds the area.
        // No response — the prompt alone must survive the FIFO floor.
        for i in 0..8 {
            transcript.push_tool_output_chunk("t1", "Bash(command=\"one\")", &format!("one {i}\n"));
            transcript.push_tool_output_chunk("t2", "Bash(command=\"two\")", &format!("two {i}\n"));
        }
        LiveAreaWidget::finalize(&mut transcript, 40);

        // Render into a 10-row area — tools would want 6+6=12 rows, but
        // the 1-row FIFO floor leaves at most 9 for tools.
        let cols: u16 = 40;
        let rows: u16 = 10;
        let area = Rect::new(0, 0, cols, rows);
        let mut buf = Buffer::empty(area);
        LiveAreaWidget::render(&mut transcript, area, &mut buf, &ctx);

        let visible = rendered_rows(&buf, cols, rows);
        // The prompt must survive — at least one FIFO row.
        assert!(
            visible.iter().any(|r| r.contains("▍» hi")),
            "prompt must survive: {visible:?}"
        );

        // Take overflow from a 6-row space: tools want 12 but capped at 5
        // (6-1), FIFO gets 1, prompt is the only FIFO line and stays.
        let overflow = transcript.take_overflow(6, cols, &ctx);
        let overflow_texts: Vec<String> = overflow.iter().map(|l| l.to_string()).collect();
        assert!(
            overflow_texts.is_empty(),
            "only FIFO line (prompt) must not be drained: {overflow_texts:?}"
        );
    }

    #[test]
    fn stream_commit_uses_retained_five_row_tail_after_short_display() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("answer");
        let calls = vec!["Bash(command=\"run\")".to_string()];
        transcript.reconcile_tool_calls(&calls);
        for i in 0..8 {
            transcript.push_tool_output_chunk(
                "c1",
                "Bash(command=\"run\")",
                &format!("line {i}\n"),
            );
        }

        // Simulate a contested frame where the stream is transiently painted
        // into a title row plus a two-row body band.
        let ctx = input_ctx("", 0);
        {
            let stream = transcript.tools.get_mut("c1").unwrap();
            let area = Rect::new(0, 0, 40, 3);
            let mut buf = Buffer::empty(area);
            LiveAreaWidget::render(stream, area, &mut buf, &ctx);
        }

        transcript.commit_tool_result("c1", "Bash(command=\"run\")");
        transcript.finish_turn();

        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        assert!(text.contains(&"    line 7".to_string()), "{text:?}");
        assert!(text.contains(&"    line 3".to_string()), "{text:?}");
        assert!(!text.contains(&"    line 2".to_string()), "{text:?}");
        assert!(!text.contains(&"    line 0".to_string()), "{text:?}");
    }

    #[test]
    fn concurrent_stream_commits_are_separate_blocks_in_result_order() {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("answer");
        let calls = vec![
            "Bash(command=\"one\")".to_string(),
            "Bash(command=\"two\")".to_string(),
        ];
        transcript.reconcile_tool_calls(&calls);

        transcript.push_tool_output_chunk("c2", "Bash(command=\"two\")", "two-body\n");
        transcript.commit_tool_result("c2", "Bash(command=\"two\")");
        transcript.push_tool_output_chunk("c1", "Bash(command=\"one\")", "one-body\n");
        transcript.commit_tool_result("c1", "Bash(command=\"one\")");
        transcript.finish_turn();

        let text: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string())
            .collect();
        let two = text
            .iter()
            .position(|l| l == "◆ Bash(command=\"two\")")
            .unwrap();
        let one = text
            .iter()
            .position(|l| l == "◆ Bash(command=\"one\")")
            .unwrap();
        assert!(
            two < one,
            "commit order follows tool-result order: {text:?}"
        );
        assert_eq!(text[two + 1], "    two-body");
        assert_eq!(text[one + 1], "    one-body");
    }

    #[test]
    fn strip_ansi_drops_trailing_incomplete_escape() {
        assert_eq!(strip_ansi("ok\u{1b}[31mred\u{1b}["), "okred");
    }

    #[test]
    fn strip_ansi_drops_carriage_returns_and_other_controls_but_keeps_tab() {
        assert_eq!(strip_ansi("a\r b\u{1}c\td"), "a bc\td");
    }

    // ── input bar cursor positioning ────────────────────────────

    fn input_ctx<'a>(input: &'a str, cursor: usize) -> RenderContext<'a> {
        static EMPTY: std::sync::OnceLock<HashMap<String, ActiveRun>> = std::sync::OnceLock::new();
        static EXECUTIONS: std::sync::OnceLock<HashMap<String, super::super::app::LiveExecution>> =
            std::sync::OnceLock::new();
        RenderContext {
            input,
            cursor,
            following_log: None,
            gremlin_count: "0",
            project_name: "",
            chat_model: None,
            identity: ConversationIdentity::default(),
            watch_screen: false,
            target_is_session_chat: true,
            chat_run_id: None,
            conversation_status: ConversationStatus::Idle,
            active_runs: EMPTY.get_or_init(HashMap::new),
            watch_ids: Vec::new(),
            live_executions: EXECUTIONS.get_or_init(HashMap::new),
            watch_selection: None,
            watch_following: None,
            watch_follow_error: None,
            completion_preview: None,
            history_search: None,
        }
    }

    #[allow(dead_code)]
    fn rendered_rows(buf: &Buffer, width: u16, height: u16) -> Vec<String> {
        (0..height)
            .map(|y| {
                (0..width)
                    .map(|x| buf[(x, y)].symbol().to_string())
                    .collect::<String>()
            })
            .collect()
    }

    #[allow(dead_code)]
    fn full_rendered_rows(lines: &[Line<'static>], width: u16) -> Vec<String> {
        let height = wrapped_height(lines, width) as u16;
        let area = Rect::new(0, 0, width, height);
        let mut buf = Buffer::empty(area);
        Paragraph::new(lines.to_vec())
            .wrap(Wrap { trim: false })
            .render(area, &mut buf);
        rendered_rows(&buf, width, height)
    }

    #[test]
    fn input_bar_view_only_targets_render_local_command_placeholder() {
        for status in [
            ConversationStatus::ReadOnly,
            ConversationStatus::Ended,
            ConversationStatus::Idle,
        ] {
            let mut ctx = input_ctx("", 0);
            ctx.target_is_session_chat = false;
            ctx.conversation_status = status;
            let mut bar = InputBarWidget::new();
            for width in [80, 12] {
                let height = bar.desired_height(width, &ctx);
                let lines = InputBarWidget::context_lines(&ctx);
                assert_eq!(height as usize, wrapped_height(&lines, width));
                let area = Rect::new(0, 0, width, height);
                let mut buf = Buffer::empty(area);
                bar.render(area, &mut buf, &ctx);
                assert_eq!(
                    rendered_rows(&buf, width, height),
                    full_rendered_rows(&lines, width)
                );
                assert_eq!(buf[(2, 0)].style().bg, Some(DEFAULT_THEME.cursor));
                assert_eq!(lines[0].to_string(), ": local commands only (/help)");
                assert_eq!(ctx.input, "");
            }
        }
    }

    #[test]
    fn input_bar_session_chat_and_interactive_agents_keep_composer() {
        for session_chat in [true, false] {
            for status in [
                ConversationStatus::ReadOnly,
                ConversationStatus::Ended,
                ConversationStatus::Idle,
                ConversationStatus::Running,
                ConversationStatus::Paused,
            ] {
                if !session_chat
                    && !matches!(
                        status,
                        ConversationStatus::Running | ConversationStatus::Paused
                    )
                {
                    continue;
                }
                for input in ["", "/help", "draft text"] {
                    let mut ctx = input_ctx(input, input.len());
                    ctx.target_is_session_chat = session_chat;
                    ctx.conversation_status = status;
                    let area = Rect::new(0, 0, 80, 1);
                    let mut buf = Buffer::empty(area);
                    InputBarWidget::new().render(area, &mut buf, &ctx);
                    assert_eq!(
                        rendered_rows(&buf, 80, 1),
                        full_rendered_rows(&InputBarWidget::full_lines(input), 80)
                    );
                    assert_eq!(buf[(0, 0)].symbol(), glyph::CHEVRON);
                }
            }
        }
    }

    #[test]
    fn input_bar_local_commands_preserve_drafts_wrapping_and_cursor() {
        for input in [
            "/help",
            "/watch run",
            "draft 😀 text\nsecond line",
            "a\nb\nc\nd\ne\nf\ng",
        ] {
            for cursor in input
                .char_indices()
                .map(|(i, _)| i)
                .chain(std::iter::once(input.len()))
            {
                let mut ctx = input_ctx(input, cursor);
                ctx.target_is_session_chat = false;
                ctx.conversation_status = ConversationStatus::ReadOnly;
                ctx.completion_preview = Some(" suffix");
                let mut bar = InputBarWidget::new();
                let width = 10;
                let height = bar.min_height(width, &ctx);
                let area = Rect::new(0, 0, width, height);
                let mut buf = Buffer::empty(area);
                bar.render(area, &mut buf, &ctx);
                let lines = InputBarWidget::context_lines(&ctx);
                assert!(lines[0].to_string().starts_with(": "));
                assert!(!lines[0].to_string().contains("local commands only"));
                let expected = full_rendered_rows(&lines, width);
                assert_eq!(
                    rendered_rows(&buf, width, height),
                    expected[bar.v_scroll as usize..]
                        .iter()
                        .take(height as usize)
                        .cloned()
                        .collect::<Vec<_>>()
                );
                let (row, col) = InputBarWidget::cursor_position(cursor, input, width);
                assert_eq!(
                    buf[(col, row - bar.v_scroll)].style().bg,
                    Some(DEFAULT_THEME.cursor)
                );
                assert_eq!(ctx.input, input);
                assert_eq!(ctx.cursor, cursor);
            }
        }
    }

    fn example_identity() -> ConversationIdentity {
        ConversationIdentity {
            run_id: "run-123".into(),
            definition: Some("pipeline".into()),
            stage: Some("build".into()),
            stage_run_id: Some("stage-456".into()),
        }
    }

    #[test]
    fn identity_formats_optional_descriptions_without_dangling_separators() {
        let mut identity = example_identity();
        assert_eq!(
            identity.fitted_label(200),
            "Gremlin: pipeline · run-123 / build · stage-456"
        );
        identity.definition = Some("   ".into());
        identity.stage = Some(String::new());
        assert_eq!(identity.fitted_label(200), "Gremlin: run-123 / stage-456");
        identity.stage_run_id = None;
        assert_eq!(identity.fitted_label(200), "Gremlin: run-123");
        identity.stage = Some("build".into());
        assert_eq!(identity.fitted_label(200), "Gremlin: run-123 / build");
    }

    #[test]
    fn identity_fitting_preserves_both_ids_before_clipping() {
        let mut identity = example_identity();
        identity.definition = Some("界😀".repeat(50));
        identity.stage = Some("長い工程".repeat(50));
        let minimal = "Gremlin: run-123 / stage-456";
        let minimum_width = Line::from(minimal).width();
        for width in [minimum_width, minimum_width + 5, 60] {
            let label = identity.fitted_label(width);
            assert!(label.contains("run-123"), "{label}");
            assert!(label.contains("stage-456"), "{label}");
            assert!(Line::from(label.as_str()).width() <= width, "{label}");
        }
        assert_eq!(identity.fitted_label(minimum_width), minimal);
        assert_eq!(identity.fitted_label(1), minimal);
    }

    #[test]
    fn identity_fitting_handles_zero_width_stage_on_narrow_terminals() {
        let identity = ConversationIdentity {
            run_id: "run".into(),
            stage: Some("\u{0301}".into()),
            stage_run_id: Some("invocation".into()),
            ..Default::default()
        };
        assert_eq!(identity.fitted_label(1), "Gremlin: run / invocation");
    }

    #[test]
    fn identity_fitting_keeps_graphemes_intact() {
        let mut identity = ConversationIdentity {
            run_id: "run".into(),
            definition: Some("👩‍💻e\u{0301}".repeat(10_000)),
            ..Default::default()
        };
        assert_eq!(identity.fitted_label(17), "Gremlin: 👩‍💻 · run");
        identity.definition = Some("e\u{0301}".repeat(10_000));
        assert_eq!(identity.fitted_label(16), "Gremlin: e\u{0301} · run");
    }

    #[test]
    fn info_bar_keeps_follow_indicator_when_shortcuts_do_not_fit() {
        let mut ctx = input_ctx("", 0);
        ctx.identity.run_id = "run".into();
        ctx.following_log = Some("followed-run");
        let expected = "Gremlin: run  status: idle  project:   0 running  following: followed-run";
        let width = expected.width() as u16;
        let area = Rect::new(0, 0, width, 1);
        let mut buf = Buffer::empty(area);
        InfoBarWidget.render(area, &mut buf, &ctx);
        assert_eq!(rendered_rows(&buf, width, 1)[0], expected);
    }

    #[test]
    fn info_bar_drops_trailing_info_before_shortening_identity() {
        let mut ctx = input_ctx("", 0);
        ctx.identity = example_identity();
        ctx.chat_model = Some("model-name");
        let label = ctx.identity.fitted_label(200);
        let width = Line::from(label.as_str()).width() as u16;
        let area = Rect::new(0, 0, width, 1);
        let mut buf = Buffer::empty(area);
        InfoBarWidget.render(area, &mut buf, &ctx);
        assert_eq!(rendered_rows(&buf, width, 1)[0], label);

        ctx.identity.definition = Some("very long definition ".repeat(20));
        ctx.identity.stage = Some("very long stage ".repeat(20));
        InfoBarWidget.render(area, &mut buf, &ctx);
        let row = &rendered_rows(&buf, width, 1)[0];
        assert!(row.contains("run-123"), "{row}");
        assert!(row.contains("stage-456"), "{row}");
        assert!(!row.contains("status:"), "{row}");
    }

    #[test]
    fn info_bar_wide_chat_and_watch_share_identity_and_stay_one_row() {
        let mut ctx = input_ctx("", 0);
        ctx.identity = example_identity();
        ctx.chat_model = Some("chat-model");
        ctx.following_log = Some("followed-run");
        ctx.project_name = "project-name";
        let area = Rect::new(0, 0, 250, 3);
        for watch in [false, true] {
            ctx.watch_screen = watch;
            let mut bar = InfoBarWidget;
            assert_eq!(bar.min_height(area.width, &ctx), 1);
            assert_eq!(bar.desired_height(area.width, &ctx), 1);
            assert_eq!(bar.max_height(area.width, &ctx), 1);
            let mut buf = Buffer::empty(area);
            bar.render(area, &mut buf, &ctx);
            let rows = rendered_rows(&buf, area.width, area.height);
            let row = &rows[0];
            assert!(row.starts_with("Gremlin: pipeline · run-123 / build · stage-456"));
            assert!(row.contains("status:"));
            assert!(row.contains("project-name"));
            assert!(row.contains("0 running"));
            for hint in [
                "model:",
                "chat-model",
                "following:",
                "Ctrl+G",
                "Tab",
                "/help",
            ] {
                assert_eq!(row.contains(hint), !watch, "{row}");
            }
            assert!(rows[1..].iter().all(|row| row.trim().is_empty()));
        }
        for width in [0, 1, 8] {
            let area = Rect::new(0, 0, width, 2);
            let mut buf = Buffer::empty(area);
            InfoBarWidget.render(area, &mut buf, &ctx);
            assert!(rendered_rows(&buf, width, 2)[1].trim().is_empty());
        }
    }

    #[test]
    fn info_bar_renders_each_selected_conversation_status() {
        let area = Rect::new(0, 0, 160, 1);
        let mut ctx = input_ctx("", 0);
        ctx.target_is_session_chat = false;
        ctx.identity.run_id = "run".into();
        ctx.identity.stage = Some("agent".into());
        ctx.chat_model = Some("session_chat-only-model");
        let mut buf = Buffer::empty(area);
        for status in [
            ConversationStatus::ReadOnly,
            ConversationStatus::Running,
            ConversationStatus::Paused,
            ConversationStatus::Ended,
            ConversationStatus::Idle,
        ] {
            ctx.conversation_status = status;
            InfoBarWidget.render(area, &mut buf, &ctx);
            let row = &rendered_rows(&buf, area.width, 1)[0];
            assert!(
                row.contains(&format!("status: {}", status.label())),
                "{row}"
            );
            assert!(row.starts_with("Gremlin: run / agent"), "{row}");
            assert!(!row.contains("session_chat-only-model"), "{row}");
        }
    }

    #[test]
    fn info_bar_shows_model_only_when_chat_model_is_some() {
        let width = 80;
        let height = 1;
        let area = Rect::new(0, 0, width, height);

        let mut with_model = input_ctx("", 0);
        with_model.chat_model = Some("openai/gpt-4o");
        let mut buf = Buffer::empty(area);
        InfoBarWidget.render(area, &mut buf, &with_model);
        let row = &rendered_rows(&buf, width, height)[0];
        assert!(row.contains("model:"), "expected model segment: {row:?}");
        assert!(
            row.contains("openai/gpt-4o"),
            "expected model value: {row:?}"
        );

        let without_model = input_ctx("", 0);
        let mut buf = Buffer::empty(area);
        InfoBarWidget.render(area, &mut buf, &without_model);
        let row = &rendered_rows(&buf, width, height)[0];
        assert!(
            !row.contains("model:"),
            "model segment must be omitted when None: {row:?}"
        );
    }

    #[test]
    fn cursor_position_uses_display_width_for_wide_chars() {
        // "😀" is 2 cells wide; "é" is 1 cell. Prompt is 2 cells.
        // input = "😀" → cursor at end = col 2 + 2 = 4.
        assert_eq!(InputBarWidget::cursor_position(4, "😀", 10), (0, 4));
        // input = "a😀" → cursor after 'a' (byte 1) = col 2 + 1 = 3.
        assert_eq!(InputBarWidget::cursor_position(1, "a😀", 10), (0, 3));
        // cursor after 😀 (byte 5) = col 2 + 1 + 2 = 5.
        assert_eq!(InputBarWidget::cursor_position(5, "a😀", 10), (0, 5));
    }

    #[test]
    fn cursor_position_wraps_at_width() {
        // width 5, prompt 2 cells. "abcd" is a single word that word-wraps as
        // "> " / "abcd", so every character lands on row 1.
        assert_eq!(InputBarWidget::cursor_position(1, "abcd", 5), (1, 1));
        // Cursor after "abc" (byte 3) but more text follows → before 'd'.
        assert_eq!(InputBarWidget::cursor_position(3, "abcd", 5), (1, 3));
        // "abcd" → cursor at end, just past 'd'.
        assert_eq!(InputBarWidget::cursor_position(4, "abcd", 5), (1, 4));
    }

    #[test]
    fn cursor_position_word_wraps_at_space_boundary() {
        // "hello world" at width 7 wraps as "> hello" / "world" (word wrap),
        // not "> hello" / " world" (linear wrap): the space at the boundary
        // is dropped. The cursor at end of input lands immediately after
        // "world".
        assert_eq!(
            InputBarWidget::cursor_position(11, "hello world", 7),
            (1, 5)
        );
        // At width 5 it wraps to three rows; the cursor parks at the end of
        // the final "world" row.
        assert_eq!(
            InputBarWidget::cursor_position(11, "hello world", 5),
            (2, 4)
        );
    }

    #[test]
    fn cursor_position_on_wrap_space_parks_at_word_end() {
        // Cursor on the space that word-wrap drops (byte 5 in "hello world"
        // at width 7). The space occupies no cell, so the cursor sits at the
        // end of the preceding word "hello", which fills row 0 exactly.
        assert_eq!(InputBarWidget::cursor_position(5, "hello world", 7), (0, 6));
    }

    #[test]
    fn cursor_position_mid_word_after_wrap() {
        // Cursor inside the word that follows a wrap boundary (byte 8 is the
        // 'r' in "world"), which lands on row 1 col 2.
        assert_eq!(InputBarWidget::cursor_position(8, "hello world", 7), (1, 2));
    }

    #[test]
    fn cursor_position_ignores_marker_chars_in_input() {
        // The cursor is located by style, not symbol, so an input that already
        // contains the former marker characters ("😀", U+E000) cannot collide.
        assert_eq!(InputBarWidget::cursor_position(1, "a😀b", 10), (0, 3));
        assert_eq!(InputBarWidget::cursor_position(1, "a\u{E000}b", 10), (0, 3));
    }

    #[test]
    fn cursor_position_parks_at_end_of_full_row() {
        // width 5, prompt 2 cells, input "abc" fills exactly 5 cells.
        // Cursor at end-of-input on a wrap boundary must park on (0, 4),
        // not address a non-existent row 1.
        assert_eq!(InputBarWidget::cursor_position(3, "abc", 5), (0, 4));
    }

    #[test]
    fn cursor_position_zero_width_does_not_panic() {
        assert_eq!(InputBarWidget::cursor_position(0, "", 0), (0, 0));
        assert_eq!(InputBarWidget::cursor_position(3, "abc", 0), (0, 0));
    }

    #[test]
    fn ensure_cursor_visible_scrolls_past_five_rows() {
        let mut bar = InputBarWidget::new();
        // width 5, prompt 2 cells. 30 chars → col 32 → row 6 (col_in_row 2).
        let input = "x".repeat(30);
        bar.ensure_cursor_visible(input.len(), &input, 5, 5);
        // Cursor row 6 must be within [v_scroll, v_scroll + 5).
        assert!(bar.v_scroll <= 6 && 6 < bar.v_scroll + 5);
        assert_eq!(bar.v_scroll, 2);
    }

    #[test]
    fn ensure_cursor_visible_zero_width_does_not_panic() {
        let mut bar = InputBarWidget::new();
        bar.ensure_cursor_visible(0, "", 0, 5);
        bar.ensure_cursor_visible(3, "abc", 0, 5);
    }

    // ── multi-line input bar ────────────────────────────────────

    #[test]
    fn full_lines_splits_on_newline_with_chevron_on_first_line_only() {
        let lines = InputBarWidget::full_lines("one\ntwo\nthree");
        assert_eq!(lines.len(), 3);
        assert_eq!(lines[0].to_string(), "» one");
        assert_eq!(lines[1].to_string(), "  two");
        assert_eq!(lines[2].to_string(), "  three");
    }

    #[test]
    fn full_lines_empty_input_yields_chevron_only() {
        let lines = InputBarWidget::full_lines("");
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0].to_string(), "» ");
    }

    #[test]
    fn full_lines_trailing_newline_produces_empty_continuation() {
        let lines = InputBarWidget::full_lines("a\n");
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0].to_string(), "» a");
        assert_eq!(lines[1].to_string(), "  ");
    }

    #[test]
    fn wrapped_rows_counts_hard_breaks() {
        let bar = InputBarWidget::new();
        // Two logical lines at a wide width → 2 rows.
        assert_eq!(bar.wrapped_rows(80, "one\ntwo", None), 2);
        // Three logical lines → 3 rows.
        assert_eq!(bar.wrapped_rows(80, "one\ntwo\nthree", None), 3);
    }

    #[test]
    fn cursor_position_on_second_logical_line() {
        // "ab\ncd" at width 10: line 0 = "» ab" (4 cells), line 1 = "  cd"
        // (4 cells). Cursor at end of input (byte 5) → end of line 1.
        assert_eq!(InputBarWidget::cursor_position(5, "ab\ncd", 10), (1, 4));
        // Cursor before 'c' (byte 3) → line 1, col 2 (after the 2-cell indent).
        assert_eq!(InputBarWidget::cursor_position(3, "ab\ncd", 10), (1, 2));
    }

    #[test]
    fn cursor_position_on_newline_parks_at_end_of_prior_line() {
        // Cursor on the '\n' (byte 2 in "ab\ncd") sits at the end of line 0.
        assert_eq!(InputBarWidget::cursor_position(2, "ab\ncd", 10), (0, 4));
    }

    #[test]
    fn cursor_position_word_wraps_within_a_logical_line() {
        // "hello world\nnext" at width 7. Line 0 wraps: "» hello" / "world".
        // Line 1 = "  next". Cursor at end of input lands after "next".
        let input = "hello world\nnext";
        let end = input.len();
        // "  next" is 6 cells, so end of line 1 is col 6, on row 2.
        assert_eq!(InputBarWidget::cursor_position(end, input, 7), (2, 6));
    }

    #[test]
    fn ensure_cursor_visible_scrolls_to_later_logical_line() {
        let mut bar = InputBarWidget::new();
        // 10 logical lines at width 80 → 10 rows. Cursor at end (row 9) must
        // scroll within a 5-row window: v_scroll = 9 - 4 = 5.
        let input = "a\nb\nc\nd\ne\nf\ng\nh\ni\nj";
        bar.ensure_cursor_visible(input.len(), input, 80, 5);
        assert_eq!(bar.v_scroll, 5);
    }

    #[test]
    fn render_multi_line_chevron_only_on_first_row() {
        let mut bar = InputBarWidget::new();
        let area = Rect::new(0, 0, 10, 3);
        let mut buf = Buffer::empty(area);
        let ctx = input_ctx("one\ntwo", 7);
        bar.render(area, &mut buf, &ctx);

        // Row 0 starts with the chevron glyph; row 1 starts with two spaces.
        let row0: String = (0..area.width).map(|x| buf[(x, 0)].symbol()).collect();
        let row1: String = (0..area.width).map(|x| buf[(x, 1)].symbol()).collect();
        assert!(row0.starts_with('»'), "row0 = {row0:?}");
        assert!(row1.starts_with("  "), "row1 = {row1:?}");
        assert!(row0.contains("one"), "row0 = {row0:?}");
        assert!(row1.contains("two"), "row1 = {row1:?}");
    }

    #[test]
    fn render_draws_cursor_only_when_visible() {
        let mut bar = InputBarWidget::new();
        let area = Rect::new(0, 0, 5, 1);
        let mut buf = Buffer::empty(area);
        let ctx = input_ctx("abc", 3); // cursor at end, parked at (0,4)
        bar.render(area, &mut buf, &ctx);
        assert_eq!(buf[(4, 0)].style().bg, Some(DEFAULT_THEME.cursor));
        assert_ne!(buf[(0, 0)].style().bg, Some(DEFAULT_THEME.cursor));
    }
}
