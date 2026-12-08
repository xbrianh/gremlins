//! Presentation of the precomputed stage outline.

use super::{RowKey, StageRow};
use crate::tui::{render_context::RenderContext, text::truncate_str, theme::DEFAULT_THEME};
use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::{Paragraph, Widget},
};
use std::ops::Range;
use unicode_width::UnicodeWidthStr;

fn connector(row: &StageRow, width: usize) -> String {
    let mut text = String::new();
    for (index, &sibling) in row.connectors.iter().take(width / 2).enumerate() {
        text.push_str(match (index + 1 == row.depth, sibling) {
            (true, true) => "├─",
            (true, false) => "└─",
            (false, true) => "│ ",
            (false, false) => "  ",
        });
    }
    truncate_str(&text, width.saturating_sub(2))
}

fn row_line(
    row: &StageRow,
    status: &str,
    is_current: bool,
    is_cursor: bool,
    width: usize,
) -> Line<'static> {
    let prefix = connector(row, width);
    let available = width.saturating_sub(prefix.width() + 2);
    let metadata = truncate_str(&format!(" {} {}", row.kind, status), available);
    let name_width = available.saturating_sub(metadata.width());
    Line::from(vec![
        Span::raw(prefix),
        Span::styled(
            if is_current { "▶ " } else { "  " },
            if is_current {
                Style::default().fg(DEFAULT_THEME.heading_primary)
            } else {
                Style::default()
            },
        ),
        Span::raw(truncate_str(&row.name, name_width)),
        Span::raw(metadata),
    ])
    .style(if is_cursor {
        Style::default().add_modifier(Modifier::REVERSED)
    } else {
        Style::default()
    })
}

fn scroll_window(selected: usize, height: usize, len: usize) -> Range<usize> {
    if height == 0 || len == 0 {
        return 0..0;
    }
    let start = selected.saturating_sub(height - 1);
    start..start.saturating_add(height).min(len)
}

pub(crate) fn render(area: Rect, buf: &mut Buffer, ctx: &RenderContext) {
    for y in area.y..area.bottom() {
        for x in area.x..area.right() {
            buf[(x, y)].reset();
        }
    }
    let Some(tree) = ctx.watch_tree else {
        return;
    };
    if area.width == 0 || area.height == 0 {
        return;
    }
    let current = tree.current_stage();
    let window = scroll_window(tree.cursor_index(), area.height as usize, tree.rows.len());
    for (y, index) in window.enumerate() {
        let row = &tree.rows[index];
        let status = if row.depth == 0 {
            ctx.active_runs
                .get(&tree.run_id)
                .map(|run| run.status.as_str())
                .unwrap_or("unknown")
        } else {
            row.status.as_str()
        };
        let is_current = matches!(&row.key, RowKey::Stage(path) if current == Some(path.as_str()));
        Paragraph::new(row_line(
            row,
            status,
            is_current,
            row.key == tree.cursor,
            area.width as usize,
        ))
        .render(Rect::new(area.x, area.y + y as u16, area.width, 1), buf);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tui::{
        app::{ActiveRun, App},
        screen_app::render_context,
        stage_tree::{RowKind, StageKind, StageTree, Status},
    };

    fn stage(name: &str, connectors: Vec<bool>, status: Status) -> StageRow {
        StageRow {
            key: RowKey::Stage(name.into()),
            depth: connectors.len(),
            connectors,
            path: name.into(),
            name: name.into(),
            kind: RowKind::Stage(StageKind::Exec),
            status,
        }
    }

    fn text(buf: &Buffer) -> String {
        (buf.area.y..buf.area.bottom())
            .map(|y| {
                (buf.area.x..buf.area.right())
                    .map(|x| buf[(x, y)].symbol())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn following_tree_narrow_keeps_metadata_marker_and_independent_cursor() {
        let mut app = App::new();
        app.active_runs
            .insert("root".into(), ActiveRun::new("failed"));
        let mut tree = StageTree::new("root".into());
        let mut running = stage("long", vec![true], Status::Running);
        running.name = "a very long stage name that must not wrap".into();
        tree.rows.push(running);
        let mut next = stage("next", vec![false], Status::Pending);
        next.kind = RowKind::Stage(StageKind::Agent);
        tree.rows.push(next);
        tree.cursor = RowKey::Stage("next".into());
        let area = Rect::new(0, 0, 20, 8);
        let mut buf = Buffer::empty(area);
        let mut ctx = render_context(&app, "1");
        ctx.watch_tree = Some(&tree);
        render(area, &mut buf, &ctx);
        let rows = text(&buf);
        assert!(rows.contains("run failed"));
        assert!(rows.contains("├─▶"));
        assert!(rows.contains('…'));
        assert!(rows.contains("exec running"));
        assert!(rows.contains("└─"));
        assert!(rows.contains("agent pending"));
        assert_eq!(buf[(2, 1)].fg, DEFAULT_THEME.heading_primary);
        assert!(!buf[(2, 1)].modifier.contains(Modifier::REVERSED));
        assert!(buf[(2, 2)].modifier.contains(Modifier::REVERSED));
        let mut selected_tree = StageTree::new(tree.run_id.clone());
        selected_tree.rows = tree.rows.clone();
        selected_tree.cursor = RowKey::Stage("long".into());
        ctx.watch_tree = Some(&selected_tree);
        render(area, &mut buf, &ctx);
        assert_eq!(buf[(2, 1)].fg, DEFAULT_THEME.heading_primary);
        assert!(buf[(2, 1)].modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn following_tree_root_only_clears_dirty_buffer() {
        let app = App::new();
        let tree = StageTree::new("root".into());
        let mut ctx = render_context(&app, "0");
        ctx.watch_tree = Some(&tree);
        let area = Rect::new(0, 0, 40, 4);
        let mut buf = Buffer::empty(area);
        for y in 0..area.height {
            buf.set_string(
                0,
                y,
                "x".repeat(area.width as usize),
                Style::default().fg(DEFAULT_THEME.heading_primary),
            );
        }
        let mut expected = Buffer::empty(area);
        render(area, &mut expected, &ctx);
        render(area, &mut buf, &ctx);
        assert!(text(&buf).contains("run unknown"));
        assert_eq!(buf, expected);
        ctx.watch_tree = None;
        render(area, &mut buf, &ctx);
        assert_eq!(buf, Buffer::empty(area));
    }

    #[test]
    fn following_tree_child_path_collision_keeps_marker_and_cursor_distinct() {
        let app = App::new();
        let mut tree = StageTree::new("root".into());
        tree.rows.push(stage("same", vec![true], Status::Running));
        let mut child = stage("same", vec![false], Status::Running);
        child.key = RowKey::Child("same".into());
        child.kind = RowKind::Child;
        tree.rows.push(child);
        tree.cursor = RowKey::Child("same".into());
        let mut ctx = render_context(&app, "0");
        ctx.watch_tree = Some(&tree);
        let area = Rect::new(0, 0, 40, 2);
        let mut buf = Buffer::empty(area);
        render(area, &mut buf, &ctx);
        assert_eq!(buf[(2, 0)].symbol(), "▶");
        assert!(!buf[(2, 0)].modifier.contains(Modifier::REVERSED));
        assert_eq!(buf[(2, 1)].symbol(), " ");
        assert!(buf[(2, 1)].modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn following_tree_root_status_comes_only_from_active_runs() {
        let mut app = App::new();
        let mut tree = StageTree::new("root".into());
        tree.observe(&serde_json::json!({
            "ts": 1, "seq": 1, "corr_id": "r:root",
            "event": {"type": "run_completed", "exit_code": 0}
        }));
        let area = Rect::new(0, 0, 60, 1);
        for status in [None, Some("failed"), Some("running")] {
            app.active_runs.clear();
            if let Some(status) = status {
                app.active_runs
                    .insert("root".into(), ActiveRun::new(status));
            }
            let mut ctx = render_context(&app, "1");
            ctx.watch_tree = Some(&tree);
            let mut buf = Buffer::empty(area);
            render(area, &mut buf, &ctx);
            assert!(text(&buf).contains(&format!("run {}", status.unwrap_or("unknown"))));
            assert!(!text(&buf).contains("run done"));
        }
    }

    #[test]
    fn following_tree_scrolls_cursor_without_wrapping_and_handles_tiny_widths() {
        let app = App::new();
        let mut tree = StageTree::new("root".into());
        for i in 0..8 {
            tree.rows
                .push(stage(&i.to_string(), vec![i < 7], Status::Pending));
        }
        tree.cursor = RowKey::Stage("7".into());
        let mut ctx = render_context(&app, "0");
        ctx.watch_tree = Some(&tree);
        let area = Rect::new(0, 0, 20, 2);
        let mut buf = Buffer::empty(area);
        render(area, &mut buf, &ctx);
        assert!(buf[(2, 1)].modifier.contains(Modifier::REVERSED));
        for width in 0..=2 {
            let area = Rect::new(0, 0, width, 2);
            render(area, &mut Buffer::empty(area), &ctx);
        }
    }

    #[test]
    fn connectors_use_precomputed_flags_and_reserve_marker_width() {
        let row = stage("leaf", vec![true, false, true], Status::Pending);
        assert_eq!(connector(&row, 20), "│   ├─");
        assert_eq!(connector(&row, 6), "│  …");
        assert_eq!(connector(&row, 2), "");
        assert_eq!(connector(&row, 1), "");
        assert_eq!(connector(&row, 0), "");
        let row = stage("leaf", vec![false, false], Status::Pending);
        assert_eq!(connector(&row, 20), "  └─");
    }

    #[test]
    fn row_line_preserves_unicode_metadata_and_independent_styles() {
        let row = stage("界界界界", vec![false], Status::Running);
        let line = row_line(&row, "running", true, true, 20);
        assert_eq!(line.to_string(), "└─▶ 界… exec running");
        assert!(line.width() <= 20);
        assert_eq!(line.spans[1].style.fg, Some(DEFAULT_THEME.heading_primary));
        assert!(line.style.add_modifier.contains(Modifier::REVERSED));
        let line = row_line(&row, "done", false, false, 20);
        assert_eq!(line.spans[1].content, "  ");
        assert_eq!(line.style, Style::default());
        assert_eq!(
            row_line(&row, "running", false, false, 8).to_string(),
            "└─   ex…"
        );
    }

    #[test]
    fn scroll_window_handles_empty_and_boundary_allocations() {
        assert_eq!(scroll_window(0, 0, 9), 0..0);
        assert_eq!(scroll_window(0, 4, 0), 0..0);
        assert_eq!(scroll_window(0, 4, 9), 0..4);
        assert_eq!(scroll_window(3, 4, 9), 0..4);
        assert_eq!(scroll_window(8, 2, 9), 7..9);
        assert_eq!(scroll_window(8, 20, 9), 0..9);
    }
}
