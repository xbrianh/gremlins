use super::lines::*;
use super::{LiveAreaWidget, RenderContext};
use crate::tui::buffer::{line_wrapped_height, wrapped_height, LineBuffer};
use crate::tui::motif::glyph;
use ratatui::{
    buffer::Buffer,
    layout::Rect,
    text::{Line, Span},
};
use std::cell::Cell;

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
    /// streams keep their call title at commit time; the reasoning
    /// stream keeps the live stats title so no-body turns persist a line to
    /// scrollback.
    pub(super) retain_title_when_empty: bool,
    /// Whether the title reserves live rows even without body output.
    /// Tool calls and reasoning stats both remain visible while silent.
    render_title_when_empty: bool,
    /// Left margin, in cells, reserved before both the title row and the
    /// body gutter (e.g. the one-cell chat inset so a top-level stream aligns
    /// with the transcript's own left margin).
    left_margin: u16,
    /// Left gutter, in cells, reserved before every streamed body line (e.g.
    /// a four-space indent for reasoning and tool output).
    pub(super) body_indent: u16,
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
    /// live visibility and retention at commit are independent policies.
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
    /// The title reserves wrapped rows immediately, even without output.
    /// Completed tool blocks restyle the retained title. Text is ANSI-stripped.
    pub fn tool(row_cap: u16) -> Self {
        Self::new(tool_stream_line, row_cap, 10)
            .with_title_prefix(&format!("{} ", glyph::DIAMOND))
            .with_body_indent(4)
            .retain_tail()
            .retain_title_when_empty()
            .render_title_when_empty()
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
    #[allow(dead_code)] // Keep uncapped measurement available to callers.
    pub fn desired_rows(&self, width: u16) -> u16 {
        self.normalize_scroll(self.body_width(width));
        self.measured_rows(width)
    }

    fn measured_rows(&self, width: u16) -> u16 {
        let body_width = self.body_width(width);
        if self.is_empty() || body_width == 0 {
            return 0;
        }
        let rendered = self.rendered_lines();
        let total = wrapped_height(&rendered, body_width);
        total
            .saturating_sub(self.projected_scroll(body_width))
            .min(u16::MAX as usize) as u16
    }

    fn projected_scroll(&self, width: u16) -> usize {
        let last = self.last_width.get();
        if last == 0 || last == width || self.scrolled.get() == 0 {
            return self.scrolled.get();
        }
        self.rendered_lines().first().map_or(0, |head| {
            Self::reanchor_scrolled(head, self.scrolled.get(), last, width)
        })
    }

    /// Inspect the displayed tail without trimming or re-anchoring live state.
    pub(super) fn displayed_tail_is_blank(
        &self,
        width: u16,
        height: u16,
        ctx: &RenderContext,
    ) -> bool {
        if width == 0 || height == 0 {
            return true;
        }
        let title_rows = self.title_rows(width, ctx).min(height);
        let body_rows = height.saturating_sub(title_rows);
        let area = Rect::new(0, 0, width, 1);
        let mut buf = Buffer::empty(area);
        if body_rows > 0 {
            let body_width = self.body_width(width);
            let visible = self.measured_rows(width).min(body_rows);
            if body_width > 0 && visible == body_rows {
                let body_area = Rect::new(self.left_margin + self.body_indent, 0, body_width, 1);
                render_scrolled_tail(&self.rendered_lines(), body_area, &mut buf, body_width, 1);
            }
        } else if let Some(title) = self.title_line() {
            let title_width = self.title_width(width);
            if title_width > 0 {
                let title_area = Rect::new(self.left_margin, 0, title_width, 1);
                render_scrolled_tail(&[title], title_area, &mut buf, title_width, 1);
            }
        }
        (0..width).all(|x| buf[(x, 0)].symbol().chars().all(char::is_whitespace))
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
            self.measured_rows(width).min(self.row_cap)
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

#[cfg(test)]
#[path = "streaming_tests.rs"]
mod tests;
