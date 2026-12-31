mod call_row;
mod fifo;
mod response;
mod task_key;

use call_row::{CallRow, CommittedTitle};
use chrono::{DateTime, Utc};
use fifo::Fifo;
use task_key::task_row_key;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TurnEnding {
    Completed,
    CutShort,
}

use super::lines::*;
use super::StreamingWidget;
use super::{LiveAreaWidget, RenderContext};
use crate::tui::buffer::{line_wrapped_height, tail_window};
use crate::tui::markdown;
use crate::tui::theme::DEFAULT_THEME;
use gremlins::events::{CorrId, EventContext, EventKind, TaskOutcome, ToolDisplay, ToolStatus};
use ratatui::{
    buffer::{Buffer, CellWidth},
    layout::Rect,
    style::{Color, Style},
    text::{Line, Span},
    widgets::{Paragraph, Widget, Wrap},
};
use response::ResponseStream;
use std::borrow::Cow;
use std::cell::Cell;
use std::collections::{HashMap, HashSet};

/// The transcript: a single styled FIFO plus the current turn's draft state.
///
/// The FIFO is the only overflow producer in the widget model. The live
/// tool-output bands are nested [`StreamingWidget`] children laid out inside
/// the height the outer engine allocates to the transcript; the transcript
/// paints top-to-bottom the pre-tool FIFO head, FIFO tool-call events, live
/// tool output, then the streaming-response tail. The FIFO head drains into
/// terminal scrollback when the combined content exceeds the region's height.
/// The live reasoning stream is owned by the typed scene as a top-level
/// bottom band. Its title and body are display-only and never enter the
/// transcript FIFO or terminal scrollback.
pub struct TranscriptWidget {
    /// The single styled FIFO — the only transcript content that overflows.
    scrollable: Fifo,
    /// Live calls in arrival order; each row owns its identity and presentation.
    calls: Vec<CallRow>,
    /// Launch calls whose worker may still produce task-scoped events.
    background_launches: HashMap<String, String>,
    early_task_outcomes: HashMap<String, TaskOutcome>,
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
    /// Current response text and rendering state.
    response: ResponseStream,
    /// FIFO index where the current turn starts (the pinned boundary).
    turn_start: Option<usize>,
    /// FIFO index where the response region starts.
    response_start: Option<usize>,
    /// Whether the FIFO insertion boundary ends in a compact completed-call block.
    compact_tools: bool,
    /// Boundary context retained after settled history leaves this FIFO.
    moved_tail_nonblank: bool,
    scrollback_tail_nonblank: bool,
    /// Whether the retained response region starts with a synthetic gap.
    response_gap: bool,
    /// A drained gap belongs only to the current insertion boundary.
    response_gap_drained: bool,
    /// FIFO index where the rendered prompt ends (one past the last prompt
    /// line). When the response boundary has been clamped by overflow this
    /// stays behind as a lower bound so tool lines can never be inserted
    /// into the prompt region.
    prompt_end: usize,
    /// Last-known content width (from `finalize`), used to size rules when
    /// the response region is rebuilt outside a finalize pass.
    last_width: u16,
    /// Cached wrapped desired height `(width, height)` for the FIFO,
    /// invalidated whenever the FIFO, accumulator, or width changes.
    desired_cache: Cell<Option<(u16, u16)>>,
}

impl TranscriptWidget {
    /// Shared row cap for live reasoning/tool bands and committed tool tails.
    pub(crate) const STREAM_MAX_ROWS: u16 = 5;

    pub fn new() -> Self {
        Self {
            scrollable: Fifo::new(),
            calls: Vec::new(),
            background_launches: HashMap::new(),
            early_task_outcomes: HashMap::new(),
            committed_tool_ids: HashSet::new(),
            pending_tool_calls: Vec::new(),
            committed_unmatched: HashMap::new(),
            response: ResponseStream::default(),
            turn_start: None,
            response_start: None,
            compact_tools: false,
            moved_tail_nonblank: false,
            scrollback_tail_nonblank: false,
            response_gap: false,
            response_gap_drained: false,
            prompt_end: 0,
            last_width: 40,
            desired_cache: Cell::new(None),
        }
    }

    pub fn has_live_call_row(&self) -> bool {
        !self.calls.is_empty()
    }

    /// Move immutable FIFO entries into history, retaining each call's title metadata.
    /// Returns whether any entries moved; empty handoffs do not change source identity.
    pub fn move_settled_into(&mut self, destination: &mut Self, source_changed: bool) -> bool {
        let count = self.settled_end();
        if count == 0 {
            return false;
        }
        self.moved_tail_nonblank = !line_is_blank(&self.scrollable.visible_lines()[count - 1]);
        self.scrollback_tail_nonblank = false;
        let index = destination.settled_end();
        let gap = source_changed
            && destination.history_needs_gap(index, self.scrollable.visible_lines().first());
        if gap {
            destination.scrollable.insert(index, Line::default());
        }
        self.scrollable.move_head_into(
            count,
            &mut destination.scrollable,
            index + usize::from(gap),
        );
        self.shift_boundaries(count);
        let inserted = count + usize::from(gap);
        if let Some(t) = &mut destination.turn_start {
            *t += inserted;
        }
        if let Some(r) = &mut destination.response_start {
            *r += inserted;
        }
        if destination.prompt_end > 0 {
            destination.prompt_end += inserted;
        }
        self.invalidate_desired_cache();
        destination.invalidate_desired_cache();
        true
    }

    fn settled_end(&self) -> usize {
        self.turn_start
            .into_iter()
            .chain(self.response_start)
            .min()
            .unwrap_or(self.scrollable.len())
    }

    fn shift_boundaries(&mut self, count: usize) {
        if let Some(t) = &mut self.turn_start {
            *t = t.saturating_sub(count);
        }
        if let Some(r) = &mut self.response_start {
            *r = r.saturating_sub(count);
        }
        self.prompt_end = self.prompt_end.saturating_sub(count);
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
    /// appears before the tool's `◇` line in the final transcript.
    pub fn push_tool_output_chunk(&mut self, id: &str, call: &str, text: &str, at: DateTime<Utc>) {
        if (id.is_empty() && call.is_empty()) || self.committed_tool_ids.contains(id) {
            return;
        }
        let index = self.live_row_index(id, call);
        self.calls[index].push_output(call, text, at);
    }

    /// Consume task-scoped events, including events deliberately dropped.
    /// Task lineage without a launching tool identity cannot safely own a row.
    pub fn apply_task_event(
        &mut self,
        corr: &CorrId,
        context: &EventContext,
        event: &EventKind,
    ) -> bool {
        if corr.task().is_none() {
            return false;
        }
        let Some(key) = task_row_key(corr) else {
            return true;
        };
        if self.committed_tool_ids.contains(key) {
            return true;
        }
        let call = self
            .background_launches
            .get(key)
            .cloned()
            .unwrap_or_default();
        let index = self.live_row_index(key, &call);
        self.calls[index].apply_task_event(context, event);
        if let EventKind::TaskFinished { outcome } = event {
            if self.background_launches.contains_key(key) {
                self.finish_background_task(index, *outcome);
            } else {
                self.early_task_outcomes.insert(key.into(), *outcome);
            }
        }
        true
    }

    fn finish_background_task(&mut self, index: usize, outcome: TaskOutcome) {
        let row = self.calls.remove(index);
        self.background_launches.remove(row.id());
        self.committed_tool_ids.insert(row.id().into());
        let (title, body) = row.settle_task(outcome, self.last_width.saturating_sub(1));
        self.insert_call(title, body);
    }

    /// Settle a call with its authoritative display, replacing all live output.
    /// The live title survives; only the tool chooses the committed body and note.
    pub fn settle_tool_result(
        &mut self,
        id: &str,
        call: &str,
        display: &ToolDisplay,
        status: ToolStatus,
        duration_secs: f64,
    ) {
        if (id.is_empty() && call.is_empty()) || self.committed_tool_ids.contains(id) {
            return;
        }
        let background = status == ToolStatus::Running && !id.is_empty();
        if background {
            if self
                .background_launches
                .insert(id.into(), call.into())
                .is_some()
            {
                return;
            }
        } else if !id.is_empty() {
            self.committed_tool_ids.insert(id.to_string());
        }
        let early_outcome = self.early_task_outcomes.remove(id);
        let row = if let Some(index) = self.calls.iter().position(|row| row.id() == id) {
            if background && self.calls[index].has_task_events() {
                self.calls[index].record_call(call);
                CallRow::new(id, call)
            } else {
                self.calls.remove(index)
            }
        } else {
            self.seal_response();
            CallRow::new(id, call)
        };
        self.note_committed_call(call);
        let (title, body) = row.settle(
            call,
            display,
            status,
            duration_secs,
            self.last_width.saturating_sub(1),
        );
        self.insert_call(title, body);
        if background {
            if let Some(outcome) = early_outcome {
                let index = self.live_row_index(id, call);
                self.finish_background_task(index, outcome);
            }
        }
    }

    /// Seed the current turn's tool-call list for end-of-turn reconciliation.
    /// Every tool participates uniformly. Later `TurnComplete` events merge
    /// into the existing list, consuming any already-committed result first
    /// so exactly-once holds regardless of whether the result or the
    /// completion event arrived first.
    pub fn reconcile_tool_calls(&mut self, calls: &[String]) {
        for call in calls.iter().filter(|call| !call.is_empty()) {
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

    /// Clear turn-local tool streams, preserving confirmed background workers.
    pub fn clear_tool_output(&mut self) {
        self.clear_live_tools();
    }

    fn live_row_index(&mut self, id: &str, call: &str) -> usize {
        let index = if let Some(index) = self.calls.iter().position(|row| row.id() == id) {
            index
        } else {
            self.seal_response();
            self.calls.push(CallRow::new(id, call));
            self.calls.len() - 1
        };
        self.calls[index].record_call(call);
        index
    }

    fn clear_live_tools(&mut self) {
        self.calls
            .retain(|row| self.background_launches.contains_key(row.id()));
        self.early_task_outcomes.clear();
    }

    fn clear_tool_state(&mut self) {
        self.compact_tools = false;
        self.response_gap = false;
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
        if call.is_empty() {
            return;
        }
        if let Some(pos) = self.pending_tool_calls.iter().position(|c| c == call) {
            self.pending_tool_calls.remove(pos);
        } else {
            *self
                .committed_unmatched
                .entry(call.to_string())
                .or_insert(0) += 1;
        }
    }

    /// Commit any tool calls still pending when the turn finishes. ToolResult
    /// events normally commit each call as it completes; this safety net keeps
    /// a bounded-event-channel drop from silently losing a permanent entry.
    fn reconcile_pending_tools(&mut self, ending: TurnEnding) {
        let pending = std::mem::take(&mut self.pending_tool_calls);
        for call in pending {
            if let Some(index) = self.calls.iter().position(|row| {
                !self.background_launches.contains_key(row.id()) && row.matches_call(&call)
            }) {
                let row = self.calls.remove(index);
                self.commit_pending_row(row, ending);
            } else if !call.is_empty() {
                self.seal_response();
                match ending {
                    TurnEnding::Completed => self.insert_call(CallRow::pending(&call), Vec::new()),
                    TurnEnding::CutShort => {
                        self.commit_pending_row(CallRow::new("", &call), ending)
                    }
                }
            }
        }
        for row in std::mem::take(&mut self.calls) {
            if self.background_launches.contains_key(row.id()) {
                self.calls.push(row);
            } else {
                self.commit_pending_row(row, ending);
            }
        }
    }

    fn commit_pending_row(&mut self, row: CallRow, ending: TurnEnding) {
        if !row.id().is_empty() {
            self.committed_tool_ids.insert(row.id().into());
        }
        let (title, stream) = row.end(ending);
        let body = self.commit_stream_block(stream);
        self.insert_call(title, body);
    }

    /// Flush and expand the retained body tail at the FIFO's inner width.
    fn commit_stream_block(&mut self, mut stream: StreamingWidget) -> Vec<Line<'static>> {
        stream.flush();
        let rendered = stream.commit_lines();
        let mut block: Vec<Line<'static>> = Vec::new();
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

    fn insert_call(&mut self, title: CommittedTitle, body: Vec<Line<'static>>) {
        self.invalidate_desired_cache();
        let mut index = self
            .response_start
            .unwrap_or(self.scrollable.len())
            .max(self.prompt_end);
        let compact = body.is_empty();
        let width = self.last_width.saturating_sub(1);
        if !(compact && self.compact_tools)
            && self.boundary_needs_gap(index, Some(&title.line(width)))
        {
            self.scrollable.insert(index, Line::default());
            index += 1;
        }
        self.scrollable.insert_title(index, title, width);
        index += 1;
        for line in body {
            self.scrollable.insert(index, line);
            index += 1;
        }
        self.compact_tools = compact;
        self.response_start = Some(index);
        self.response_gap_drained = false;
        self.response.mark_dirty();
    }

    /// Seal the response accumulator: rebuild any accumulated model text
    /// into the FIFO, clear the accumulator, and advance `response_start`
    /// past the committed lines so subsequent tool blocks appear below the
    /// text that arrived before them.
    fn seal_response(&mut self) {
        if self.response.is_empty() {
            return;
        }
        self.response.mark_dirty();
        self.rebuild_response();
        self.response.take_for_seal();
        self.response_start = Some(self.scrollable.len());
        self.response.reset_drained_lines();
        self.response_gap = false;
        self.response_gap_drained = false;
        self.compact_tools = false;
    }

    /// Keep system notices outside the replaceable response region.
    fn insert_system_lines(&mut self, mut lines: Vec<Line<'static>>) {
        self.invalidate_desired_cache();
        let index = self
            .response_start
            .unwrap_or(self.scrollable.len())
            .max(self.prompt_end);
        if self.history_needs_gap(index, lines.first()) {
            lines.insert(0, Line::default());
        }
        let count = lines.len();
        for (offset, line) in lines.into_iter().enumerate() {
            self.scrollable.insert(index + offset, line);
        }
        self.response_start = Some(index + count);
    }

    fn boundary_needs_gap(&self, index: usize, first: Option<&Line<'static>>) -> bool {
        let above_nonblank = if index == 0 {
            self.moved_tail_nonblank
        } else {
            !line_is_blank(&self.scrollable.visible_lines()[index - 1])
        };
        above_nonblank && first.is_some_and(|line| !line_is_blank(line))
    }

    fn history_needs_gap(&self, index: usize, first: Option<&Line<'static>>) -> bool {
        self.boundary_needs_gap(index, first)
            || (index == 0
                && self.scrollback_tail_nonblank
                && first.is_some_and(|line| !line_is_blank(line)))
    }

    #[cfg(test)]
    fn insert_block(&mut self, mut lines: Vec<Line<'static>>, compact: bool) {
        if lines.is_empty() {
            return;
        }
        self.invalidate_desired_cache();
        let idx = self
            .response_start
            .unwrap_or(self.scrollable.len())
            .max(self.prompt_end);
        if !(compact && self.compact_tools) && self.boundary_needs_gap(idx, lines.first()) {
            lines.insert(0, Line::default());
        }
        self.compact_tools = compact;
        let mut inserted = 0usize;
        for line in lines {
            self.scrollable.insert(idx + inserted, line);
            inserted += 1;
        }
        self.response_start = Some(idx + inserted);
        self.response_gap_drained = false;
        self.response.mark_dirty();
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
    /// `push_styled_line`. Lines within the block stay contiguous. During an
    /// active turn, single boundary gaps separate the notice from history and
    /// the pinned turn; the latter gap remains part of the discard range.
    pub fn push_styled_block(&mut self, block: Vec<Line<'static>>) {
        self.invalidate_desired_cache();
        if block.is_empty() {
            return;
        }
        match self.turn_start {
            Some(t) => {
                let trailing_gap = t > 0
                    && block.last().is_some_and(|line| !line_is_blank(line))
                    && self
                        .scrollable
                        .visible_lines()
                        .get(t)
                        .is_some_and(|line| !line_is_blank(line));
                let mut inserted = 0usize;
                if self.history_needs_gap(t, block.first()) {
                    self.scrollable.insert(t, Line::default());
                    inserted += 1;
                }
                for styled in block {
                    self.scrollable.insert(t + inserted, styled);
                    inserted += 1;
                }
                self.turn_start = Some(t + inserted);
                if trailing_gap {
                    self.scrollable.insert(t + inserted, Line::default());
                    inserted += 1;
                }
                self.prompt_end += inserted;
                if let Some(r) = &mut self.response_start {
                    *r += inserted;
                }
            }
            // Observed streams can have a response without an operator prompt.
            // Keep system notices outside the region replaced by response rebuilds.
            None if self.response_start.is_some() => self.insert_system_lines(block),
            None => {
                if self.history_needs_gap(self.scrollable.len(), block.first()) {
                    self.scrollable.push(Line::default());
                }
                for styled in block {
                    self.scrollable.push(styled);
                }
            }
        }
    }

    /// Insert a tool-call line into the active turn, directly above the
    /// streaming response region. Adjacent title-only calls share a compact
    /// block and must survive response rebuilds and reconciliations, so
    /// they are inserted at the response-boundary marker, clamped to be no
    /// earlier than the end of the rendered prompt, and that marker is
    /// advanced past the inserted line.
    ///
    /// Outside a turn (degenerate — tool calls only arrive during a turn) the
    /// line is appended as ordinary styled scrollback content.
    /// Insert a single bare tool-call line into the active turn.
    #[cfg(test)]
    pub fn push_tool_line(&mut self, name: &str) {
        let line = completed_tool_line(name, ToolStatus::Succeeded);
        self.invalidate_desired_cache();
        match self.turn_start {
            Some(_) => self.insert_block(vec![line], true),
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

    /// Start a new turn with a blank boundary row and a tinted markdown
    /// prompt, pinning the boundary for discard. Any reasoning from
    /// the previous turn is cleared before the new turn begins.
    pub fn submit_prompt(&mut self, prompt: String) {
        self.invalidate_desired_cache();
        self.clear_tool_state();
        let start = self.scrollable.len();
        if !self.fifo_tail_is_blank() {
            self.scrollable.push(Line::default());
        }
        // Reserve the two-cell prefix and the transcript's outer margin.
        for line in render_prompt(&prompt, self.last_width.saturating_sub(3)) {
            self.scrollable.push(line);
        }
        self.turn_start = Some(start);
        self.prompt_end = self.scrollable.len();
        self.response_start = None;
        self.compact_tools = false;
        self.response_gap = false;
        self.response_gap_drained = false;
        self.response.reset();
    }

    /// Label a completion wake without consuming an operator draft.
    pub fn submit_wake(&mut self) {
        self.submit_prompt("background jobs finished".into());
    }

    /// Append streaming response text.
    pub fn push_response(&mut self, text: &str) {
        self.invalidate_desired_cache();
        if self.response_start.is_none() {
            self.response_start = Some(self.scrollable.len());
        }
        self.response.push(text);
    }

    /// Append one execution-output line record, restoring its newline.
    /// Empty records remain visible blank rows; stderr retains its buffer prefix.
    pub fn push_exec_output_record(&mut self, text: &str, is_stderr: bool) {
        self.response.set_literal();
        let prefix = if is_stderr { "stderr: " } else { "" };
        self.push_response(&format!("{prefix}{text}\n"));
    }

    /// Whether the streaming response is empty.
    pub fn response_is_empty(&self) -> bool {
        self.response.is_empty()
    }

    /// Borrow the raw response accumulator.
    #[cfg(test)]
    pub fn response_accumulator(&self) -> &str {
        self.response.text()
    }

    /// Reconcile the streamed response against authoritative full text.
    pub fn reconcile_response(&mut self, text: &str) {
        if self.response.reconcile(text) {
            self.invalidate_desired_cache();
            if self.response_start.is_none() {
                self.response_start = Some(self.scrollable.len());
            }
        }
    }

    /// Whether a current turn is active (pinned).
    pub fn has_current_turn(&self) -> bool {
        self.turn_start.is_some()
    }

    /// Unpin the current turn and clear its draft state. Pending tool results
    /// are reconciled and the dirty response region is rebuilt. Reasoning
    /// remains display-only in the scene's separate band.
    pub fn finish_turn(&mut self, ending: TurnEnding) {
        self.reconcile_pending_tools(ending);
        self.rebuild_response();
        self.invalidate_desired_cache();
        self.clear_tool_state();
        self.turn_start = None;
        self.response_start = None;
        self.prompt_end = 0;
        self.response_gap = false;
        self.response_gap_drained = false;
        self.response.reset();
    }

    /// Discard the current turn: truncate the FIFO back to the turn start
    /// and clear the draft state.
    pub fn clear_current_turn(&mut self) {
        self.invalidate_desired_cache();
        self.clear_tool_state();
        if let Some(t) = self.turn_start {
            self.scrollable.truncate(t);
        }
        self.turn_start = None;
        self.response_start = None;
        self.prompt_end = 0;
        self.response_gap = false;
        self.response_gap_drained = false;
        self.response.reset();
    }

    /// Clear the scrollable FIFO.
    pub fn clear_scrollable(&mut self) {
        self.invalidate_desired_cache();
        self.background_launches.clear();
        self.clear_tool_state();
        self.scrollable.clear();
        self.moved_tail_nonblank = false;
        self.scrollback_tail_nonblank = false;
        self.turn_start = None;
        self.response_start = None;
        self.prompt_end = 0;
        self.response_gap = false;
        self.response_gap_drained = false;
        self.response.reset();
    }

    /// Re-render the response region into the FIFO if dirty.
    fn rebuild_response(&mut self) {
        if !self.response.is_dirty() {
            return;
        }
        self.invalidate_desired_cache();
        self.response.mark_clean();
        let start = self.response_start.unwrap_or(self.scrollable.len());
        self.scrollable.truncate(start);
        // Re-render the full accumulator so appended chunks merge into the
        // retained response instead of replacing it, but skip the leading
        // lines already committed to scrollback by overflow.
        let lines = self.render_response_lines();
        let mut retained = lines.into_iter().map(|mapped| mapped.line).peekable();
        self.response_gap = !self.response.is_literal()
            && !self.response_gap_drained
            && self.boundary_needs_gap(start, retained.peek());
        if self.response_gap {
            self.scrollable.push(Line::default());
        }
        for line in retained {
            self.scrollable.push(line);
        }
    }

    /// Reparse authoritative text, then resume at the first unseen source position.
    fn render_response_lines(&self) -> Vec<markdown::MappedLine> {
        let style = Style::default().fg(DEFAULT_THEME.text);
        let lines = if self.response.is_literal() {
            // Every restored newline terminates a record, not an extra row.
            // Unlike `lines()`, splitting on '\n' also preserves literal CRs.
            let mut source = 0;
            self.response
                .text()
                .split_terminator('\n')
                .map(|record| {
                    let line = markdown::MappedLine::literal(
                        Line::from(Span::styled(record.to_owned(), style)),
                        source,
                    );
                    source += record.len() + 1;
                    line
                })
                .collect()
        } else {
            markdown::render_response(
                self.response.text(),
                style,
                self.last_width.saturating_sub(1),
            )
        };
        if let Some(cursor) = self.response.cursor() {
            let mut lines = lines.into_iter();
            let first = lines.find_map(|line| {
                if self.response.boundary_blanks_consumed()
                    && line.line.spans.iter().all(|span| span.content.is_empty())
                    && line.cursor_at(0).source == cursor.source
                {
                    return None;
                }
                line.resume(cursor)
            });
            first.into_iter().chain(lines).collect()
        } else {
            lines
                .into_iter()
                .skip(self.response.drained_lines())
                .collect()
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
        let h = self
            .scrollable
            .visible_lines()
            .iter()
            .enumerate()
            .map(|(index, line)| {
                if self.scrollable.is_title(index) {
                    usize::from(width > 0)
                } else {
                    transcript_line_height(line, width)
                }
            })
            .sum::<usize>()
            .min(u16::MAX as usize) as u16;
        self.desired_cache.set(Some((width, h)));
        h
    }

    /// Wrapped height of the composite transcript: the FIFO plus every live
    /// tool stream's desired height (each child caps itself at its row cap).
    fn desired_height(&self, width: u16, ctx: &RenderContext) -> u16 {
        let inner = width.saturating_sub(1);
        let fifo = self.fifo_desired_height(inner);
        let tools = self.tools_desired_height(inner, ctx);
        fifo.saturating_add(tools)
            .saturating_add(self.live_gap_count(inner, tools, ctx))
    }

    /// Live gaps are layout, not FIFO content: removing a call removes its gap.
    fn fifo_tail_is_blank(&self) -> bool {
        self.scrollable
            .visible_lines()
            .last()
            .map_or(!self.moved_tail_nonblank, line_is_blank)
    }

    fn tool_allocations(&self, width: u16, mut rows: u16, ctx: &RenderContext) -> Vec<u16> {
        let mut titles = self.tools_min_height(width, ctx);
        self.calls
            .iter()
            .map(|stream| {
                titles = titles.saturating_sub(stream.min_height(width, ctx));
                let allocated = stream
                    .desired_height(width, ctx)
                    .min(rows.saturating_sub(titles));
                rows = rows.saturating_sub(allocated);
                allocated
            })
            .collect()
    }

    fn live_gap_count(&self, width: u16, rows: u16, ctx: &RenderContext) -> u16 {
        let mut needs_gap = !self.fifo_tail_is_blank();
        let mut gaps = 0u16;
        for (stream, allocated) in self
            .calls
            .iter()
            .zip(self.tool_allocations(width, rows, ctx))
        {
            if allocated == 0 {
                continue;
            }
            gaps = gaps.saturating_add(u16::from(needs_gap));
            needs_gap = !stream.displayed_tail_is_blank(width, allocated, ctx);
        }
        gaps
    }

    /// Reserve content before decoration, retaining the FIFO floor and all
    /// visible tool titles before spending any rows on layout gaps.
    fn tool_layout(&self, height: u16, width: u16, ctx: &RenderContext) -> (u16, u16) {
        let content = self.tools_desired_height(width, ctx);
        let fifo = self.fifo_desired_height(width);
        let content = content.min(height.saturating_sub(fifo.min(1)));
        let gaps = self
            .live_gap_count(width, content, ctx)
            .min(height.saturating_sub(fifo.saturating_add(content)));
        (content, gaps)
    }

    fn tools_desired_height(&self, width: u16, ctx: &RenderContext) -> u16 {
        self.calls.iter().fold(0u16, |acc, stream| {
            acc.saturating_add(stream.desired_height(width, ctx))
        })
    }

    fn tools_min_height(&self, width: u16, ctx: &RenderContext) -> u16 {
        self.calls.iter().fold(0u16, |acc, stream| {
            acc.saturating_add(stream.min_height(width, ctx))
        })
    }

    fn drain_response_content(&mut self, content_count: usize, fifo_rows: u16) {
        if content_count == 0 {
            return;
        }
        let next_cursor = if fifo_rows == 0 || self.response.cursor().is_some() {
            let lines = self.render_response_lines();
            if content_count >= lines.len() {
                let end = markdown::SourceCursor {
                    source: self.response.text().len(),
                    offset: 0,
                };
                let cursor = lines.last().map_or(end, |mapped| {
                    let bytes = mapped
                        .line
                        .spans
                        .iter()
                        .map(|span| span.content.len())
                        .sum();
                    end.max(mapped.cursor_at(bytes))
                });
                Some((cursor, true))
            } else {
                lines.get(content_count).map(|mapped| {
                    let has_content = mapped
                        .line
                        .spans
                        .iter()
                        .any(|span| !span.content.is_empty());
                    (mapped.cursor_at(0), has_content)
                })
            }
        } else {
            None
        };
        self.response.add_drained_lines(content_count);
        if let Some((cursor, boundary_blanks_consumed)) = next_cursor {
            self.response.set_cursor(cursor, boundary_blanks_consumed);
        }
    }

    /// Drain the head of the transcript FIFO that does not fit in
    /// `available_rows`. Live tool content is allocated first; boundary gaps
    /// use only spare rows. Then the FIFO is drained
    /// unconditionally: an in-progress turn overflows into terminal
    /// scrollback exactly like completed history. Tool output is never
    /// returned as overflow. When the FIFO is nonempty, the tool budget is
    /// capped at one row below `available_rows` so a FIFO row can survive.
    pub fn take_overflow(
        &mut self,
        available_rows: u16,
        width: u16,
        ctx: &RenderContext,
    ) -> Vec<Line<'static>> {
        self.invalidate_desired_cache();
        let inner = width.saturating_sub(1);
        self.scrollable.reproject(inner);
        let (tool_rows, gaps) = self.tool_layout(available_rows, inner, ctx);
        let fifo_rows = available_rows
            .saturating_sub(tool_rows)
            .saturating_sub(gaps);
        let drained = transcript_head_drain(self.scrollable.visible_lines(), fifo_rows, inner);
        let mut overflow_lines: Vec<_> = self.scrollable.visible_lines()[..drained]
            .iter()
            .flat_map(|line| transcript_display_lines(line, inner).into_owned())
            .collect();
        // Count the drained lines that belonged to the response region so a
        // later rebuild skips them instead of emitting them to scrollback a
        // second time.
        let response_start_old = self.response_start.unwrap_or(self.scrollable.len());
        let response_drained = drained.saturating_sub(response_start_old);
        let gap_drained = self.response_gap && response_drained > 0;
        if gap_drained {
            self.response_gap = false;
            self.response_gap_drained = true;
        }
        self.drain_response_content(
            response_drained.saturating_sub(usize::from(gap_drained)),
            fifo_rows,
        );
        self.scrollable.drain_head(drained);
        self.invalidate_desired_cache();
        if let Some(t) = &mut self.turn_start {
            *t = t.saturating_sub(drained);
        }
        if let Some(r) = &mut self.response_start {
            *r = r.saturating_sub(drained);
        }
        self.prompt_end = self.prompt_end.saturating_sub(drained);
        // Completed responses still need partial-line draining when pinned
        // bands shrink the FIFO budget. Keep the newest wrapped rows live.
        if fifo_rows > 0
            && inner > 0
            && self.scrollable.len() == 1
            && !self.scrollable.is_title(0)
            && !is_prompt_band(&self.scrollable.visible_lines()[0])
            && !self.response_gap
        {
            let line = &self.scrollable.visible_lines()[0];
            let prefix_rows = line_wrapped_height(line, inner).saturating_sub(fifo_rows as usize);
            if prefix_rows > 0 {
                let (prefix, tail, bytes) = split_wrapped_line(line, inner, prefix_rows);
                self.scrollable.remove(0);
                self.scrollable.push(tail);
                if self.response_start == Some(0) {
                    // A preceding gap can share this line's source boundary.
                    if let Some(mapped) = self.render_response_lines().into_iter().last() {
                        self.response.set_cursor(mapped.cursor_at(bytes), true);
                    }
                }
                overflow_lines.extend(prefix);
            }
        }
        if let Some(last) = overflow_lines.last() {
            self.scrollback_tail_nonblank = !line_is_blank(last);
            self.moved_tail_nonblank = false;
        }
        overflow_lines
    }
}

impl Default for TranscriptWidget {
    fn default() -> Self {
        Self::new()
    }
}

fn line_is_blank(line: &Line<'_>) -> bool {
    let painted = |bg| !matches!(bg, None | Some(Color::Reset));
    !painted(line.style.bg)
        && line
            .spans
            .iter()
            .all(|span| span.content.trim().is_empty() && !painted(span.style.bg))
}

fn prompt_prefix(first: bool) -> Span<'static> {
    if first {
        Span::styled("» ", Style::default().fg(DEFAULT_THEME.prompt_glyph))
    } else {
        Span::raw("  ")
    }
}

fn is_prompt_band(line: &Line<'_>) -> bool {
    line.style.bg == Some(DEFAULT_THEME.prompt_bg)
        && line
            .spans
            .first()
            .is_some_and(|span| *span == prompt_prefix(true) || *span == prompt_prefix(false))
}

/// Project logical prompt lines at the current width without changing the FIFO.
fn transcript_display_lines<'a>(line: &'a Line<'static>, width: u16) -> Cow<'a, [Line<'static>]> {
    if width == 0 || line.width() <= width as usize || !is_prompt_band(line) {
        return Cow::Borrowed(std::slice::from_ref(line));
    }
    if width <= 2
        || (width == 3
            && line.spans.iter().skip(1).any(|span| {
                span.styled_graphemes(Style::default())
                    .any(|grapheme| grapheme.symbol.cell_width() > 1)
            }))
    {
        return Cow::Owned(wrapped_line_rows(line, width));
    }
    let mut body = line.clone();
    let prefix = body.spans.remove(0);
    let mut rows = wrapped_line_rows(&body, width - 2);
    for (index, row) in rows.iter_mut().enumerate() {
        row.spans.insert(
            0,
            if index == 0 {
                prefix.clone()
            } else {
                prompt_prefix(false)
            },
        );
    }
    Cow::Owned(rows)
}

fn transcript_line_height(line: &Line<'static>, width: u16) -> usize {
    transcript_display_lines(line, width)
        .iter()
        .map(|row| line_wrapped_height(row, width))
        .sum()
}

fn transcript_head_drain(lines: &[Line<'static>], available: u16, width: u16) -> usize {
    if available == 0 {
        return lines.len();
    }
    if width == 0 {
        return 0;
    }
    let heights: Vec<_> = lines
        .iter()
        .map(|line| transcript_line_height(line, width))
        .collect();
    let mut remaining: usize = heights.iter().sum();
    let mut count = 0;
    while remaining > available as usize && count + 1 < lines.len() {
        remaining -= heights[count];
        count += 1;
    }
    count
}

/// Render a full-width tinted markdown band with a gold `» ` on the first
/// logical line and a dedicated two-cell prefix on later lines. Soft-wrap
/// indentation is projected at display time, leaving these styled logical
/// lines canonical. Plain text is regular weight; markdown retains its styling.
/// `rule_width` sizes thematic breaks.
fn render_prompt(prompt: &str, rule_width: u16) -> Vec<Line<'static>> {
    let band_style = Style::default().bg(DEFAULT_THEME.prompt_bg);
    let text_style = Style::default().fg(DEFAULT_THEME.prompt_text);

    // Render the prompt once, as a single markdown document. A bare newline
    // is preserved as a hard line break (the prompt is what the user typed),
    // blank lines remain paragraph separators, and multi-line constructs such
    // as fenced code blocks still parse as one unit.
    let mut rendered = markdown::render_preserving_breaks(prompt, text_style, rule_width);
    if rendered.is_empty() {
        rendered.push(Line::default());
    }

    let mut out = Vec::with_capacity(rendered.len());
    for (index, line) in rendered.into_iter().enumerate() {
        let mut spans = Vec::with_capacity(line.spans.len() + 1);
        spans.push(prompt_prefix(index == 0));
        spans.extend(line.spans);
        out.push(Line::from(spans).style(band_style.patch(line.style)));
    }
    out
}

impl LiveAreaWidget for TranscriptWidget {
    #[cfg(feature = "telemetry")]
    fn name(&self) -> &'static str {
        "transcript"
    }

    fn size_priority(&self) -> i32 {
        self.calls
            .iter()
            .map(|stream| stream.size_priority())
            .fold(10, |acc, p| acc.min(p))
    }

    fn overflow_priority(&self) -> i32 {
        self.calls
            .iter()
            .map(|stream| stream.overflow_priority())
            .fold(0, |acc, p| acc.min(p))
    }

    fn min_height(&self, width: u16, ctx: &RenderContext) -> u16 {
        if self.turn_start.is_none() && self.calls.is_empty() {
            return 0;
        }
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
        if self.last_width != width {
            self.response.mark_dirty();
        }
        self.last_width = width;
        self.rebuild_response();
        let inner = width.saturating_sub(1);
        if self.scrollable.reproject(inner) {
            self.invalidate_desired_cache();
        }
        for stream in self.calls.iter_mut() {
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
            .into_iter()
            .map(|mut line| {
                if line.style.bg == Some(DEFAULT_THEME.prompt_bg) {
                    line.spans.insert(0, Span::styled(" ", Style::reset()));
                }
                line
            })
            .collect()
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
        if self.scrollable.reproject(width) {
            self.invalidate_desired_cache();
        }
        if width == 0 {
            return;
        }

        // Keep at least one FIFO row so the prompt is never hidden mid-turn.
        let (tool_rows, mut gaps) = self.tool_layout(area.height, width, ctx);
        let fifo_budget = area.height.saturating_sub(tool_rows).saturating_sub(gaps);

        let lines = self.scrollable.visible_lines();
        let fifo_h = if lines.is_empty() || fifo_budget == 0 {
            0
        } else {
            self.fifo_desired_height(width).min(fifo_budget)
        };
        if fifo_h > 0 {
            let fifo_area = Rect::new(inner.x, inner.y, width, fifo_h);
            let display: Vec<_> = lines
                .iter()
                .flat_map(|line| transcript_display_lines(line, width).into_owned())
                .collect();
            render_wrapped_tail(&display, fifo_area, buf, fifo_h as usize);
        }

        let mut y = inner.y + fifo_h;
        let allocations = self.tool_allocations(width, tool_rows, ctx);
        let mut needs_gap = !self.fifo_tail_is_blank();
        for (stream, stream_rows) in self.calls.iter_mut().zip(allocations) {
            if stream_rows == 0 {
                continue;
            }
            if needs_gap && gaps > 0 {
                y += 1;
                gaps -= 1;
            }
            needs_gap = !stream.displayed_tail_is_blank(width, stream_rows, ctx);
            let tool_area = Rect::new(inner.x, y, width, stream_rows);
            LiveAreaWidget::render(stream, tool_area, buf, ctx);
            y += stream_rows;
        }
    }
}

#[cfg(test)]
#[path = "transcript/call_row_tests.rs"]
mod call_row_tests;

#[cfg(test)]
#[path = "transcript_tests.rs"]
mod tests;
