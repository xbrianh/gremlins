use super::HistorySearchRender;
use super::{LiveAreaWidget, RenderContext};
use crate::tui::buffer::{line_wrapped_height, wrapped_height};
use crate::tui::motif::glyph;
use crate::tui::render_context::ConversationStatus;
use crate::tui::theme::DEFAULT_THEME;
use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::{Paragraph, Widget, Wrap},
};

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

#[cfg(test)]
#[path = "input_bar_tests.rs"]
mod tests;
