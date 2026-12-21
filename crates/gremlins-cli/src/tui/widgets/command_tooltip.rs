use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::Style,
    text::{Line, Span},
    widgets::{Clear, Widget},
};
use unicode_width::UnicodeWidthStr;

use crate::tui::{
    motif::glyph, render_context::TooltipRow, text::truncate_str, theme::DEFAULT_THEME,
};

/// Paint-only overlay: never participates in layout or transcript overflow.
pub(crate) fn render_command_tooltip(buf: &mut Buffer, anchor: u16, rows: &[TooltipRow]) {
    let capacity = usize::from(anchor.min(6));
    if capacity == 0 || rows.is_empty() || buf.area.width == 0 {
        return;
    }
    let overflow = rows.len() > capacity;
    let count = rows
        .len()
        .min(capacity.saturating_sub(usize::from(overflow)));
    let highlighted = rows.iter().position(|row| row.highlighted).unwrap_or(0);
    let start = highlighted
        .saturating_sub(count.saturating_sub(1))
        .min(rows.len() - count);
    let visible = &rows[start..start + count];
    let height = count + usize::from(overflow);
    let area = Rect::new(
        buf.area.x,
        anchor - height as u16,
        buf.area.width,
        height as u16,
    );
    Clear.render(area, buf);
    let base = Style::default()
        .fg(DEFAULT_THEME.text)
        .bg(DEFAULT_THEME.midnight);
    buf.set_style(area, base);
    let width = usize::from(area.width).saturating_sub(3);
    let column = visible
        .iter()
        .map(|row| row.invocation.width())
        .max()
        .unwrap_or(0)
        .min(width / 2);
    for (index, row) in visible.iter().enumerate() {
        let invocation = truncate_str(&row.invocation, column);
        let padding = column.saturating_sub(invocation.width());
        let style = base.fg(if row.applies {
            DEFAULT_THEME.text
        } else {
            DEFAULT_THEME.subtle
        });
        let marker = if row.highlighted { glyph::CHEVRON } else { " " };
        let line = Line::from(vec![
            Span::styled(format!("{marker} "), base.fg(DEFAULT_THEME.accent_primary)),
            Span::styled(invocation, style),
            Span::styled(" ".repeat(padding + 1), style),
            Span::styled(
                truncate_str(&row.summary, width.saturating_sub(column)),
                style,
            ),
        ]);
        line.render(Rect::new(area.x, area.y + index as u16, area.width, 1), buf);
    }
    if overflow {
        let text = truncate_str(
            &format!("{} more", rows.len() - count),
            usize::from(area.width),
        );
        Line::styled(text, base.fg(DEFAULT_THEME.subtle))
            .render(Rect::new(area.x, area.y + count as u16, area.width, 1), buf);
    }
}
