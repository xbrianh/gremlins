use crate::tui::buffer::{line_wrapped_height, tail_window, wrapped_height};
use crate::tui::theme::DEFAULT_THEME;
use gremlins::events::ToolStatus;
use ratatui::{
    buffer::{Buffer, CellWidth},
    layout::Rect,
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::{Paragraph, Widget, Wrap},
};

/// A single reasoning line: nickel italic text. The four-space body indent
/// is reserved by [`super::StreamingWidget`] as a layout gutter, not baked into the
/// line text.
pub(super) fn reasoning_line(text: &str) -> Line<'static> {
    Line::from(vec![Span::styled(
        text.to_string(),
        Style::default()
            .fg(DEFAULT_THEME.subtle)
            .add_modifier(Modifier::ITALIC),
    )])
}

/// Active tool title: gold marker and upright theme text.
pub(super) fn tool_chrome_line(prefix: &str, text: &str) -> Line<'static> {
    Line::from(vec![
        Span::styled(
            prefix.to_string(),
            Style::default().fg(DEFAULT_THEME.chrome),
        ),
        Span::styled(text.to_string(), Style::default().fg(DEFAULT_THEME.text)),
    ])
}

/// Historical tool title: status-coloured outlined marker and italic text.
pub(crate) fn completed_tool_line(text: &str, status: ToolStatus) -> Line<'static> {
    let tone = CommittedTitleTone::from_status(status);
    committed_tool_title(text, tone)
}

#[derive(Clone, Copy)]
pub(super) enum CommittedTitleTone {
    Settled,
    Failed,
}

impl CommittedTitleTone {
    pub(super) fn from_status(status: ToolStatus) -> Self {
        if status.is_unsuccessful() {
            Self::Failed
        } else {
            Self::Settled
        }
    }

    pub(super) fn marker(self, width: u16) -> Span<'static> {
        let text = match width {
            0 => "",
            1 => "◇",
            _ => "◇ ",
        };
        let color = match self {
            Self::Settled => DEFAULT_THEME.subtle,
            Self::Failed => DEFAULT_THEME.danger,
        };
        Span::styled(text, Style::default().fg(color))
    }
}

pub(super) fn committed_tool_title(text: &str, tone: CommittedTitleTone) -> Line<'static> {
    let text_color = match tone {
        CommittedTitleTone::Settled => DEFAULT_THEME.text,
        CommittedTitleTone::Failed => DEFAULT_THEME.danger,
    };
    Line::from(vec![
        tone.marker(2),
        Span::styled(
            text.to_string(),
            Style::default()
                .fg(text_color)
                .add_modifier(Modifier::ITALIC),
        ),
    ])
}

/// Streaming styler: reasoning lines are plain nickel-italic text. The
/// body indent is applied by [`super::StreamingWidget`] as a layout gutter.
pub(super) fn reasoning_stream_line(text: &str, _index: usize) -> Line<'static> {
    reasoning_line(text)
}

/// Streaming styler: live tool output is ANSI-stripped before it is painted.
///
/// The tool slot's body indent is applied by [`super::StreamingWidget`] itself (via
/// its configured `body_indent` gutter); this styler only styles the raw
/// text.
pub(super) fn tool_stream_line(text: &str, _index: usize) -> Line<'static> {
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
pub(super) fn strip_ansi(text: &str) -> String {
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

/// Split off up to `prefix_rows` complete rows of a single wrapped line.
///
/// Uses Paragraph's `Wrap { trim: false }` semantics, including whitespace
/// discarded at wrap boundaries and graphemes wider than the viewport. The
/// suffix is unwrapped text, ready to wrap again. Styles, span boundaries, and
/// line alignment are retained. Width zero or a zero row budget consumes nothing.
///
/// The byte count addresses the concatenation of `Span::styled_graphemes`
/// symbols (not terminal cells or raw input bytes). It counts displayed bytes
/// up to the first retained grapheme after wrap-boundary whitespace is discarded,
/// including discarded whitespace. Commits stop at a complete-row boundary
/// before the first overwide grapheme, preserving it in the suffix for a wider
/// viewport. Control-containing graphemes filtered by ratatui are not counted.
/// Request fewer than the total rows to retain an uncommitted final row.
pub(super) fn split_wrapped_line(
    line: &Line<'static>,
    width: u16,
    prefix_rows: usize,
) -> (Vec<Line<'static>>, Line<'static>, usize) {
    if width == 0 || prefix_rows == 0 {
        return (Vec::new(), line.clone(), 0);
    }
    let symbols = rendered_symbols(line);
    let rows = wrapped_symbol_rows(&symbols, width);
    let blocked = symbols.iter().position(|symbol| symbol.width > width);
    let safe_rows = blocked.map_or(rows.len(), |blocked| {
        rows.iter()
            .take_while(|row| row.last().is_some_and(|&index| index < blocked))
            .count()
    });
    let count = prefix_rows.min(safe_rows);
    if count == 0 {
        return (Vec::new(), line.clone(), 0);
    }
    let boundary = rows
        .get(count)
        .and_then(|row| row.first())
        .copied()
        .unwrap_or(symbols.len());
    let boundary = blocked.map_or(boundary, |blocked| boundary.min(blocked));
    let consumed = symbols[..boundary]
        .iter()
        .map(|symbol| symbol.text.len())
        .sum();
    let prefix = rows[..count]
        .iter()
        .map(|row| symbols_to_line(line, &symbols, row.iter().copied()))
        .collect();
    let suffix = symbols_to_line(line, &symbols, boundary..symbols.len());
    (prefix, suffix, consumed)
}

/// Physical rows of drained history, with Paragraph's untrimmed wrapping.
/// Unlike live-tail splitting, every row is committed, including blank rows.
pub(crate) fn wrapped_line_rows(line: &Line<'static>, width: u16) -> Vec<Line<'static>> {
    if width == 0 {
        return Vec::new();
    }
    let symbols = rendered_symbols(line);
    let mut physical_rows = Vec::new();
    for row in wrapped_symbol_rows(&symbols, width) {
        let mut start = 0;
        let mut used = 0;
        for (offset, &index) in row.iter().enumerate() {
            let symbol_width = symbols[index].width;
            if symbol_width > width - used {
                physical_rows.push(symbols_to_line(
                    line,
                    &symbols,
                    row[start..offset].iter().copied(),
                ));
                start = offset;
                used = 0;
            }
            used += symbol_width;
        }
        physical_rows.push(symbols_to_line(
            line,
            &symbols,
            row[start..].iter().copied(),
        ));
    }
    physical_rows
}

struct RenderedSymbol<'a> {
    text: &'a str,
    span: usize,
    whitespace: bool,
    width: u16,
}

fn rendered_symbols<'a>(line: &'a Line<'_>) -> Vec<RenderedSymbol<'a>> {
    line.spans
        .iter()
        .enumerate()
        .flat_map(|(span, source)| {
            source
                .styled_graphemes(Style::default())
                .map(move |grapheme| RenderedSymbol {
                    text: grapheme.symbol,
                    span,
                    whitespace: grapheme.is_whitespace(),
                    width: grapheme.symbol.cell_width(),
                })
        })
        .collect()
}

fn symbols_to_line(
    source: &Line<'static>,
    symbols: &[RenderedSymbol<'_>],
    indices: impl IntoIterator<Item = usize>,
) -> Line<'static> {
    let mut spans: Vec<Span<'static>> = Vec::new();
    let mut previous_span = None;
    for index in indices {
        let symbol = &symbols[index];
        if previous_span == Some(symbol.span) {
            spans
                .last_mut()
                .expect("previous span exists")
                .content
                .to_mut()
                .push_str(symbol.text);
        } else {
            spans.push(Span::styled(
                symbol.text.to_owned(),
                source.spans[symbol.span].style,
            ));
            previous_span = Some(symbol.span);
        }
    }
    Line {
        spans,
        style: source.style,
        alignment: source.alignment,
    }
}

/// Mirrors ratatui-widgets 0.3.2 reflow::WordWrapper::process_input with
/// trim=false. The unstable rendered-line-info API provides counts/widths,
/// not wrapped graphemes or source offsets, so it cannot supply this boundary.
fn wrapped_symbol_rows(symbols: &[RenderedSymbol<'_>], width: u16) -> Vec<Vec<usize>> {
    use std::collections::VecDeque;

    let mut rows = Vec::new();
    let mut line = Vec::new();
    let mut word = Vec::new();
    let mut whitespace: VecDeque<usize> = VecDeque::new();
    let (mut line_width, mut word_width, mut whitespace_width) = (0, 0, 0);
    let mut non_whitespace_previous = false;
    for (index, symbol) in symbols.iter().enumerate() {
        if symbol.width > width {
            continue;
        }
        let word_found = non_whitespace_previous && symbol.whitespace;
        let overflow = line.is_empty() && word_width + whitespace_width + symbol.width > width;
        if word_found || overflow {
            line.extend(whitespace.drain(..));
            line_width += whitespace_width;
            line.append(&mut word);
            line_width += word_width;
            whitespace_width = 0;
            word_width = 0;
        }
        if line_width >= width
            || (symbol.width > 0 && line_width + whitespace_width + word_width >= width)
        {
            let mut remaining = width.saturating_sub(line_width);
            rows.push(std::mem::take(&mut line));
            line_width = 0;
            while let Some(&front) = whitespace.front() {
                let symbol_width = symbols[front].width;
                if symbol_width > remaining {
                    break;
                }
                whitespace_width -= symbol_width;
                remaining -= symbol_width;
                whitespace.pop_front();
            }
            if symbol.whitespace && whitespace.is_empty() {
                continue;
            }
        }
        if symbol.whitespace {
            whitespace_width += symbol.width;
            whitespace.push_back(index);
        } else {
            word_width += symbol.width;
            word.push(index);
        }
        non_whitespace_previous = !symbol.whitespace;
    }
    line.extend(whitespace);
    line.append(&mut word);
    if !line.is_empty() {
        rows.push(line);
    }
    if rows.is_empty() {
        rows.push(Vec::new());
    }
    rows
}

/// Paint only the maintained wrapped tail of `lines` into `area` using
/// ratatui's own `Paragraph::scroll` vertical offset.
///
/// `visible_rows` is the tail window maintained by the widget, recomputed for
/// `width` by the caller. If the allocated area is taller than the maintained
/// window, `Paragraph::scroll` still starts at the requested offset and the
/// already-scrolled rows stay hidden; the extra area simply paints blank cells
/// below the tail.
pub(super) fn render_scrolled_tail(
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
        fill_line_styles(lines, area, buf);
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
    fill_line_styles(&lines[window.start..], render_area, &mut render_buf);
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

/// Extend each logical line's style across all of its physical rows.
fn fill_line_styles(lines: &[Line<'static>], area: Rect, buf: &mut Buffer) {
    let mut y = area.y;
    for line in lines {
        let rows = line_wrapped_height(line, area.width)
            .min(area.bottom().saturating_sub(y) as usize) as u16;
        buf.set_style(Rect::new(area.x, y, area.width, rows), line.style);
        y += rows;
        if y == area.bottom() {
            break;
        }
    }
}

#[cfg(test)]
#[path = "lines_tests.rs"]
mod tests;
