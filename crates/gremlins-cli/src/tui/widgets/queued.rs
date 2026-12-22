use super::{LiveAreaWidget, RenderContext};
use crate::tui::theme::DEFAULT_THEME;
use ratatui::{buffer::Buffer, layout::Rect, style::Style, text::Line};
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

/// Pending corrections, displayed without retaining submission state.
pub struct QueuedWidget;

impl LiveAreaWidget for QueuedWidget {
    #[cfg(feature = "telemetry")]
    fn name(&self) -> &'static str {
        "queued"
    }

    fn size_priority(&self) -> i32 {
        80
    }

    fn min_height(&self, _width: u16, ctx: &RenderContext) -> u16 {
        ctx.queued_texts.len().min(u16::MAX as usize) as u16
    }

    fn max_height(&self, width: u16, ctx: &RenderContext) -> u16 {
        self.min_height(width, ctx)
    }

    fn render(&mut self, area: Rect, buf: &mut Buffer, ctx: &RenderContext) {
        for y in area.y..area.bottom() {
            for x in area.x..area.right() {
                buf[(x, y)].reset();
            }
        }
        if area.width == 0 {
            return;
        }
        let style = Style::default().fg(DEFAULT_THEME.subtle);
        for (row, text) in ctx
            .queued_texts
            .iter()
            .take(area.height as usize)
            .enumerate()
        {
            let line = Line::styled(queued_line(text, area.width as usize), style);
            buf.set_line(area.x, area.y + row as u16, &line, area.width);
        }
    }
}

fn queued_line(text: &str, width: usize) -> String {
    if width == 0 {
        return String::new();
    }
    let mut lines = text.split('\n');
    let first = lines.next().unwrap_or_default().trim_end_matches('\r');
    let line = format!("queued: {first}");
    if lines.next().is_none() && line.width() <= width {
        return line;
    }
    let mut result = String::new();
    let mut columns = 0;
    for grapheme in line.graphemes(true) {
        let next = grapheme.width();
        if columns + next > width - 1 {
            break;
        }
        result.push_str(grapheme);
        columns += next;
    }
    result.push('…');
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tui::widgets::test_support::{input_ctx, rendered_rows};

    #[test]
    fn queued_rows() {
        let cases = [
            ("short", "queued: short"),
            ("a long correction", "queued: a long …"),
            ("first\nsecond", "queued: first…"),
        ];
        let width = 16;
        let mut ctx = input_ctx("not queued", 0);
        ctx.queued_texts = cases.iter().map(|(text, _)| *text).collect();
        let mut widget = QueuedWidget;
        let height = widget.desired_height(width, &ctx);
        assert_eq!(usize::from(height), ctx.queued_texts.len());
        let area = Rect::new(0, 0, width, height);
        let mut buf = Buffer::empty(area);
        widget.render(area, &mut buf, &ctx);
        let rows: Vec<_> = rendered_rows(&buf, width, height)
            .into_iter()
            .map(|row| row.trim_end().to_owned())
            .collect();
        let expected: Vec<_> = cases.iter().map(|(_, expected)| *expected).collect();
        assert_eq!(rows, expected);
        for y in 0..height {
            assert_eq!(buf[(0, y)].fg, DEFAULT_THEME.subtle);
        }
    }
}
