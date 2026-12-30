use super::{LiveAreaWidget, RenderContext};
use crate::tui::motif::glyph;
use crate::tui::render_context::ConversationStatus;
use crate::tui::theme::DEFAULT_THEME;
use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::{Paragraph, Widget},
};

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

        let count_style = if ctx.has_running_runs {
            malachite
        } else {
            brass
        };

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
        if let Some(project_name) = ctx.project_name {
            segments.push(vec![
                Span::styled("  project: ", nickel),
                Span::styled(project_name.to_string(), chrome),
            ]);
        }
        segments.push(vec![Span::styled(
            format!("  {} running", ctx.gremlin_count),
            count_style,
        )]);

        if ctx.background_count > 0 {
            segments.push(vec![Span::styled(
                format!("  {} in background", ctx.background_count),
                chrome,
            )]);
        }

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
#[path = "info_bar_tests.rs"]
mod tests;
