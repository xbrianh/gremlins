//! Presentation of the precomputed stage outline.

use super::{RowKey, RowKind, StageKind, StageRow};
use crate::presentation::{format_cache_pct, format_cost_usd, format_token_count};
use crate::tui::{
    motif::glyph, render_context::RenderContext, text::truncate_str, theme::DEFAULT_THEME,
};
use gremlins::executor::gremlin::RunUsage;
use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Paragraph, Widget},
};
use std::{collections::HashMap, ops::Range};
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

fn status_color(status: &str) -> Color {
    match status {
        "pending" => DEFAULT_THEME.subtle,
        "running" => DEFAULT_THEME.sunburst,
        "done" => DEFAULT_THEME.success,
        "failed" => DEFAULT_THEME.danger,
        "stopped" => DEFAULT_THEME.accent_secondary,
        _ => DEFAULT_THEME.text,
    }
}

/// A non-colour status cue for monochrome terminals.
fn status_modifier(status: &str) -> Modifier {
    match status {
        "pending" => Modifier::DIM,
        "running" => Modifier::BOLD,
        "failed" => Modifier::BOLD | Modifier::UNDERLINED,
        "stopped" => Modifier::ITALIC,
        _ => Modifier::empty(),
    }
}

fn kind_glyph(kind: &RowKind) -> &'static str {
    match kind {
        RowKind::Run => glyph::KIND_RUN,
        RowKind::Stage(StageKind::Agent) | RowKind::Task => glyph::KIND_AGENT,
        RowKind::Stage(StageKind::Exec) => glyph::KIND_EXEC,
        RowKind::Stage(StageKind::Sequence(_)) => glyph::KIND_SEQUENCE,
        RowKind::Stage(StageKind::Parallel(_)) => glyph::KIND_PARALLEL,
        RowKind::Child => glyph::KIND_CHILD,
    }
}

/// A custom stage-type label worth showing next to the name.
fn kind_label(kind: &RowKind) -> Option<String> {
    match kind {
        RowKind::Stage(StageKind::Sequence(label)) if label != "sequence" => {
            Some(format!(" {label}"))
        }
        RowKind::Stage(StageKind::Parallel(label)) if label != "parallel" => {
            Some(format!(" {label}"))
        }
        _ => None,
    }
}

fn row_line(
    row: &StageRow,
    display_name: &str,
    status: &str,
    is_current: bool,
    is_cursor: bool,
    width: usize,
) -> Line<'static> {
    let prefix = connector(row, width);
    let available = width.saturating_sub(prefix.width() + 2);
    let mut spans = vec![
        Span::raw(prefix),
        Span::styled(
            if is_current { "▶ " } else { "  " },
            if is_current {
                Style::default().fg(DEFAULT_THEME.heading_primary)
            } else {
                Style::default()
            },
        ),
    ];
    let glyph = kind_glyph(&row.kind);
    let marker = if available > glyph.width() {
        format!("{glyph} ")
    } else {
        glyph.to_string()
    };
    if available >= marker.width() {
        let rest = available - marker.width();
        let label = kind_label(&row.kind).unwrap_or_default();
        let name = truncate_str(display_name, rest.saturating_sub(label.width()));
        let label = truncate_str(&label, rest - name.width());
        spans.push(Span::styled(
            marker,
            Style::default().fg(DEFAULT_THEME.subtle),
        ));
        spans.push(Span::styled(
            name,
            Style::default()
                .fg(status_color(status))
                .add_modifier(status_modifier(status)),
        ));
        spans.push(Span::raw(label));
    }
    Line::from(spans).style(if is_cursor {
        Style::default().add_modifier(Modifier::REVERSED)
    } else {
        Style::default()
    })
}

const USAGE_LABELS: [&str; 8] = [
    "Input",
    "Output",
    "Cached input %",
    "Turns",
    "Cost",
    "Cached input",
    "Cache creation",
    "Reasoning",
];

fn usage_cells(usage: Option<&RunUsage>) -> [String; 8] {
    let usage = usage.copied().unwrap_or_default();
    [
        format_token_count(usage.prompt_tokens),
        format_token_count(usage.completion_tokens),
        format_cache_pct(usage.prompt_tokens, usage.cached_input_tokens),
        format_token_count(usage.turns),
        format_cost_usd(usage.cost_usd),
        format_token_count(usage.cached_input_tokens),
        format_token_count(usage.cache_creation_input_tokens),
        format_token_count(usage.reasoning_tokens),
    ]
}

/// Snapshot-formatted cells; redraws only look up visible rows.
#[derive(Debug)]
pub(super) struct UsageCache {
    cells: HashMap<RowKey, [String; 8]>,
    unknown: [String; 8],
    widths: [usize; 8],
}

impl Default for UsageCache {
    fn default() -> Self {
        let unknown = usage_cells(None);
        let widths = std::array::from_fn(|index| unknown[index].width());
        Self {
            cells: HashMap::new(),
            unknown,
            widths,
        }
    }
}

impl UsageCache {
    pub(super) fn apply(&mut self, usage: &HashMap<RowKey, RunUsage>, rows: &[StageRow]) {
        self.cells = usage
            .iter()
            .map(|(key, usage)| (key.clone(), usage_cells(Some(usage))))
            .collect();
        self.refresh_widths(rows);
    }

    // Structural changes may add rows whose usage arrived before their definition.
    pub(super) fn refresh_widths(&mut self, rows: &[StageRow]) {
        let mut widths = std::array::from_fn(|index| self.unknown[index].width());
        for row in rows {
            for (width, cell) in widths.iter_mut().zip(self.cells(&row.key)) {
                *width = (*width).max(cell.width());
            }
        }
        self.widths = widths;
    }

    fn cells(&self, key: &RowKey) -> &[String; 8] {
        self.cells.get(key).unwrap_or(&self.unknown)
    }
}

const MIN_NAME_WIDTH: usize = 12;
const MIN_ACTIVITY_WIDTH: usize = 20;
const COLUMN_SEPARATOR_WIDTH: usize = 1;

struct UsageColumns {
    widths: [usize; 8],
    count: usize,
    activity_width: usize,
}

impl UsageColumns {
    fn new(widths: [usize; 8], width: usize, activity_text_width: usize) -> Self {
        let widths = std::array::from_fn(|i| widths[i].max(USAGE_LABELS[i].width()));
        let mut count = widths.len();
        while count > 0 && width.saturating_sub(Self::reserved(&widths[..count])) < MIN_NAME_WIDTH {
            count -= 1;
        }
        let remaining = width.saturating_sub(Self::reserved(&widths[..count]));
        // Numeric columns take priority. Activity uses the remaining space only
        // after reserving the name and its separator, and is hidden if too narrow.
        let available = remaining.saturating_sub(MIN_NAME_WIDTH + COLUMN_SEPARATOR_WIDTH);
        let activity_width = if available >= MIN_ACTIVITY_WIDTH {
            activity_text_width.max(MIN_ACTIVITY_WIDTH).min(available)
        } else {
            0
        };
        Self {
            widths,
            count,
            activity_width,
        }
    }

    fn reserved(widths: &[usize]) -> usize {
        widths
            .iter()
            .map(|width| width + COLUMN_SEPARATOR_WIDTH)
            .sum()
    }

    fn row_line(
        &self,
        (row, display_name): (&StageRow, &str),
        status: &str,
        is_current: bool,
        is_cursor: bool,
        width: usize,
        cells: &[String; 8],
    ) -> Line<'static> {
        let widths = &self.widths[..self.count];
        let name_width = width.saturating_sub(Self::reserved(widths) + self.activity_reserved());
        let line = row_line(row, display_name, status, is_current, is_cursor, name_width);
        self.finish_line(line, name_width, cells)
    }

    fn activity_reserved(&self) -> usize {
        if self.activity_width > 0 {
            self.activity_width + COLUMN_SEPARATOR_WIDTH
        } else {
            0
        }
    }

    fn header(&self, width: usize) -> Line<'static> {
        let name_width = width
            .saturating_sub(Self::reserved(&self.widths[..self.count]) + self.activity_reserved());
        self.finish_line(
            Line::from(truncate_str("Run / stage", name_width)),
            name_width,
            &USAGE_LABELS,
        )
        .style(
            Style::default()
                .fg(DEFAULT_THEME.heading_primary)
                .add_modifier(Modifier::BOLD),
        )
    }

    fn finish_line(
        &self,
        mut line: Line<'static>,
        name_width: usize,
        cells: &[impl AsRef<str>; 8],
    ) -> Line<'static> {
        let widths = &self.widths[..self.count];
        if self.count > 0 || self.activity_width > 0 {
            line.spans.push(Span::raw(
                " ".repeat(name_width.saturating_sub(line.width())),
            ));
            for (cell, width) in cells.iter().zip(widths) {
                let cell = cell.as_ref();
                line.spans.push(Span::styled(
                    format!(" {}{cell}", " ".repeat(width.saturating_sub(cell.width()))),
                    Style::default().fg(DEFAULT_THEME.subtle),
                ));
            }
        }
        line
    }

    fn with_activity(
        &self,
        mut line: Line<'static>,
        activity: &str,
        width: usize,
    ) -> Line<'static> {
        if self.activity_width > 0 {
            let start = width - self.activity_reserved();
            line.spans.push(Span::raw(
                " ".repeat(start.saturating_sub(line.width()) + 1),
            ));
            let activity = truncate_str(activity, self.activity_width);
            let padding = " ".repeat(self.activity_width.saturating_sub(activity.width()));
            line.spans.push(Span::styled(
                format!("{activity}{padding}"),
                Style::default().fg(DEFAULT_THEME.subtle),
            ));
        }
        line
    }
}

fn scroll_window(selected: usize, height: usize, len: usize) -> Range<usize> {
    if height == 0 || len == 0 {
        return 0..0;
    }
    let start = selected.saturating_sub(height - 1);
    start..start.saturating_add(height).min(len)
}

#[cfg(test)]
pub(crate) fn render(area: Rect, buf: &mut Buffer, ctx: &RenderContext) {
    render_window(area, buf, ctx, None);
}

pub(crate) fn render_window(
    area: Rect,
    buf: &mut Buffer,
    ctx: &RenderContext,
    preferred: Option<&[RowKey]>,
) -> Vec<RowKey> {
    for y in area.y..area.bottom() {
        for x in area.x..area.right() {
            buf[(x, y)].reset();
        }
    }
    let Some(tree) = ctx.watch_tree else {
        return Vec::new();
    };
    if area.width == 0 || area.height == 0 {
        return Vec::new();
    }
    // Cached maxima include off-screen rows, keeping columns stable when scrolling.
    let columns = UsageColumns::new(
        tree.usage_cache.widths,
        area.width as usize,
        tree.activity_width(),
    );
    let current = tree.current_stage();
    let header_height = u16::from(area.height > 1);
    if header_height > 0 {
        Paragraph::new(columns.with_activity(
            columns.header(area.width as usize),
            "Activity",
            area.width as usize,
        ))
        .render(Rect::new(area.x, area.y, area.width, 1), buf);
    }
    let height = (area.height - header_height) as usize;
    let window = preferred
        .and_then(|keys| {
            let first = keys.first()?;
            let start = tree.rows.iter().position(|row| &row.key == first)?;
            let end = (start + height).min(tree.rows.len());
            (keys.len() == end - start
                && tree.rows[start..end]
                    .iter()
                    .map(|row| &row.key)
                    .eq(keys.iter()))
            .then_some(start..end)
        })
        .unwrap_or_else(|| scroll_window(tree.cursor_index(), height, tree.rows.len()));
    let visible = tree.rows[window.clone()]
        .iter()
        .map(|row| row.key.clone())
        .collect();
    for (y, index) in window.enumerate() {
        let row = &tree.rows[index];
        let display_name = tree.display_name(row);
        let status = if row.depth == 0 {
            ctx.active_runs
                .get(&tree.run_id)
                .map(|run| run.status.as_str())
                .unwrap_or("unknown")
        } else {
            row.status.as_str()
        };
        let is_current = matches!(&row.key, RowKey::Stage(path) if current == Some(path.as_str()));
        Paragraph::new(columns.with_activity(
            columns.row_line(
                (row, &display_name),
                status,
                is_current,
                row.key == tree.cursor,
                area.width as usize,
                tree.usage_cache.cells(&row.key),
            ),
            tree.activity(row, status),
            area.width as usize,
        ))
        .render(
            Rect::new(area.x, area.y + header_height + y as u16, area.width, 1),
            buf,
        );
    }
    visible
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tui::{
        app::{ActiveRun, App},
        screen_app::render_context,
        stage_tree::{RowKind, StageKind, StageTree, Status},
    };
    use ratatui::style::Color;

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

    fn window_tree() -> StageTree {
        let mut tree = StageTree::new("root".into());
        for i in 0..9 {
            tree.rows
                .push(stage(&i.to_string(), vec![i < 8], Status::Pending));
        }
        tree.cursor = tree.rows[7].key.clone();
        tree
    }

    fn visible_keys(tree: &StageTree, area: Rect, preferred: Option<&[RowKey]>) -> Vec<RowKey> {
        let app = App::new();
        let mut ctx = render_context(&app, "0");
        ctx.watch_tree = Some(tree);
        render_window(area, &mut Buffer::empty(area), &ctx, preferred)
    }

    #[test]
    fn render_window_returns_five_painted_keys_and_matches_wrapper() {
        let tree = window_tree();
        let area = Rect::new(0, 0, 40, 6);
        let app = App::new();
        let mut ctx = render_context(&app, "0");
        ctx.watch_tree = Some(&tree);
        let mut buf = Buffer::empty(area);
        let keys = render_window(area, &mut buf, &ctx, None);
        assert_eq!(
            keys,
            tree.rows[3..8]
                .iter()
                .map(|row| row.key.clone())
                .collect::<Vec<_>>()
        );
        let mut expected = Buffer::empty(area);
        render(area, &mut expected, &ctx);
        assert_eq!(buf, expected);
        for (y, key) in keys.iter().enumerate() {
            let RowKey::Stage(name) = key else {
                panic!("expected stage key");
            };
            assert!(buffer_row(&buf, y as u16 + 1).contains(name));
        }
    }

    #[test]
    fn preferred_window_survives_cursor_h_then_l() {
        let mut tree = window_tree();
        let area = Rect::new(0, 0, 40, 6);
        let keys = visible_keys(&tree, area, None);
        // H and L select the first and last visible identities.
        tree.cursor = keys.first().unwrap().clone();
        assert_ne!(visible_keys(&tree, area, None), keys);
        let after_h = visible_keys(&tree, area, Some(&keys));
        assert_eq!(after_h, keys);
        tree.cursor = after_h.last().unwrap().clone();
        assert_eq!(visible_keys(&tree, area, Some(&after_h)), keys);
    }

    #[test]
    fn render_window_handles_one_line_zero_area_and_no_tree() {
        let tree = window_tree();
        let area = Rect::new(0, 0, 40, 1);
        assert_eq!(visible_keys(&tree, area, None), vec![tree.cursor.clone()]);
        let preferred = vec![tree.rows[2].key.clone()];
        assert_eq!(visible_keys(&tree, area, Some(&preferred)), preferred);
        for area in [Rect::new(0, 0, 0, 6), Rect::new(0, 0, 40, 0)] {
            assert!(visible_keys(&tree, area, Some(&preferred)).is_empty());
        }
        let app = App::new();
        let ctx = render_context(&app, "0");
        // Keep the dirty/clear assertion explicitly separate from zero-area cases.
        let area = Rect::new(0, 0, 40, 1);
        let mut buf = Buffer::empty(area);
        buf.set_string(0, 0, "dirty", Style::default());
        assert!(render_window(area, &mut buf, &ctx, Some(&preferred)).is_empty());
        assert_eq!(buf, Buffer::empty(area));
    }

    #[test]
    fn stale_preferred_windows_fall_back_to_normal_scroll() {
        let mut tree = window_tree();
        let area = Rect::new(0, 0, 40, 6);
        let keys = visible_keys(&tree, area, None);
        tree.cursor = tree.rows[1].key.clone();
        let normal = visible_keys(&tree, area, None);
        let mut missing = keys.clone();
        missing[2] = RowKey::Stage("missing".into());
        let mut reordered = keys.clone();
        reordered.swap(1, 2);
        for stale in [missing, reordered, keys[..4].to_vec(), Vec::new()] {
            assert_eq!(visible_keys(&tree, area, Some(&stale)), normal);
        }
        let smaller = Rect::new(0, 0, 40, 5);
        assert_eq!(
            visible_keys(&tree, smaller, Some(&keys)),
            visible_keys(&tree, smaller, None)
        );
        let tail: Vec<_> = tree.rows[8..].iter().map(|row| row.key.clone()).collect();
        assert_eq!(visible_keys(&tree, area, Some(&tail)), tail);
        tree.rows.push(stage("new", vec![false], Status::Pending));
        assert_eq!(
            visible_keys(&tree, area, Some(&tail)),
            visible_keys(&tree, area, None)
        );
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
        assert!(rows.contains('◈'));
        assert!(!rows.contains("run failed"));
        assert!(rows.contains("├─▶"));
        assert!(rows.contains('…'));
        assert!(rows.contains('›'));
        assert!(rows.contains("└─"));
        assert!(rows.contains('◇'));
        assert_eq!(buf[(6, 2)].fg, DEFAULT_THEME.sunburst);
        assert_eq!(buf[(6, 3)].fg, DEFAULT_THEME.subtle);
        assert_eq!(buf[(2, 2)].fg, DEFAULT_THEME.heading_primary);
        assert!(!buf[(2, 2)].modifier.contains(Modifier::REVERSED));
        assert!(buf[(2, 3)].modifier.contains(Modifier::REVERSED));
        let mut selected_tree = StageTree::new(tree.run_id.clone());
        selected_tree.rows = tree.rows.clone();
        selected_tree.cursor = RowKey::Stage("long".into());
        ctx.watch_tree = Some(&selected_tree);
        render(area, &mut buf, &ctx);
        assert_eq!(buf[(2, 2)].fg, DEFAULT_THEME.heading_primary);
        assert!(buf[(2, 2)].modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn row_line_keeps_kind_glyph_when_only_glyph_fits() {
        let row = stage("name", vec![true], Status::Pending);
        // Connector "├─" (2) + marker column (2) leaves exactly one cell.
        let line = row_line(&row, &row.name, "pending", false, false, 5);
        let rendered: String = line.spans.iter().map(|s| s.content.as_ref()).collect();
        assert!(rendered.ends_with(kind_glyph(&row.kind)));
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
        assert!(text(&buf).contains('◈'));
        assert_eq!(buf[(4, 1)].fg, DEFAULT_THEME.text);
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
        let area = Rect::new(0, 0, 40, 3);
        let mut buf = Buffer::empty(area);
        render(area, &mut buf, &ctx);
        assert_eq!(buf[(2, 1)].symbol(), "▶");
        assert!(!buf[(2, 1)].modifier.contains(Modifier::REVERSED));
        assert_eq!(buf[(2, 2)].symbol(), " ");
        assert!(buf[(2, 2)].modifier.contains(Modifier::REVERSED));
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
            let rendered = text(&buf);
            assert!(rendered.contains('◈'));
            assert!(!rendered.contains("run "));
            let expected = match status {
                Some("failed") => DEFAULT_THEME.danger,
                Some("running") => DEFAULT_THEME.sunburst,
                _ => DEFAULT_THEME.text,
            };
            assert_eq!(buf[(4, 0)].fg, expected);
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

    fn name_fg(line: &Line) -> Option<Color> {
        line.spans[3].style.fg
    }

    #[test]
    fn row_line_colors_name_by_status_without_status_words() {
        let cases = [
            (Status::Pending, DEFAULT_THEME.subtle),
            (Status::Running, DEFAULT_THEME.sunburst),
            (Status::Done, DEFAULT_THEME.success),
            (Status::Failed, DEFAULT_THEME.danger),
            (Status::Stopped, DEFAULT_THEME.accent_secondary),
        ];
        for (status, color) in cases {
            let row = stage("name", vec![false], status);
            let line = row_line(&row, &row.name, status.as_str(), false, false, 30);
            assert_eq!(name_fg(&line), Some(color));
            assert!(!line.to_string().contains(status.as_str()));
        }
        let row = stage("name", vec![false], Status::Done);
        assert_eq!(
            name_fg(&row_line(&row, &row.name, "unknown", false, false, 30)),
            Some(DEFAULT_THEME.text)
        );
    }

    #[test]
    fn row_line_shows_kind_glyphs_and_custom_labels() {
        let kinds = [
            (RowKind::Run, "◈"),
            (RowKind::Stage(StageKind::Agent), "◇"),
            (RowKind::Stage(StageKind::Exec), "›"),
            (RowKind::Stage(StageKind::Sequence("sequence".into())), "≡"),
            (RowKind::Stage(StageKind::Parallel("parallel".into())), "‖"),
            (RowKind::Child, "◦"),
            (RowKind::Task, "◇"),
        ];
        for (kind, glyph) in kinds {
            let mut row = stage("plan", vec![false], Status::Running);
            row.kind = kind;
            let line = row_line(&row, &row.name, "running", false, false, 20);
            assert_eq!(line.to_string(), format!("└─  {glyph} plan"));
            assert_eq!(line.spans[2].style.fg, Some(DEFAULT_THEME.subtle));
        }
        let mut row = stage("plan", vec![false], Status::Running);
        row.kind = RowKind::Stage(StageKind::Agent);
        assert_eq!(
            row_line(&row, &row.name, "running", true, false, 20).to_string(),
            "└─▶ ◇ plan"
        );
        row.kind = RowKind::Stage(StageKind::Parallel("fanout".into()));
        assert_eq!(
            row_line(&row, &row.name, "running", false, false, 30).to_string(),
            "└─  ‖ plan fanout"
        );
    }

    #[test]
    fn row_line_truncates_unicode_names_and_keeps_styles() {
        let row = stage("界界界界", vec![false], Status::Running);
        let line = row_line(&row, &row.name, "running", true, true, 8);
        assert_eq!(line.to_string(), "└─▶ › …");
        assert!(line.width() <= 8);
        assert_eq!(line.spans[1].style.fg, Some(DEFAULT_THEME.heading_primary));
        assert!(line.style.add_modifier.contains(Modifier::REVERSED));
        let line = row_line(&row, &row.name, "done", false, false, 20);
        assert_eq!(line.spans[1].content, "  ");
        assert_eq!(line.style, Style::default());
    }

    fn render_tree(tree: &StageTree, width: u16, height: u16) -> Buffer {
        let app = App::new();
        let mut ctx = render_context(&app, "0");
        ctx.watch_tree = Some(tree);
        let area = Rect::new(0, 0, width, height);
        let mut buf = Buffer::empty(area);
        render(area, &mut buf, &ctx);
        buf
    }

    fn buffer_row(buf: &Buffer, y: u16) -> String {
        (0..buf.area.width)
            .map(|x| {
                let symbol = buf[(x, y)].symbol();
                if symbol.is_ascii() {
                    symbol
                } else {
                    "?"
                }
            })
            .collect()
    }

    fn assert_usage_row(buf: &Buffer, y: u16, values: [&str; 8]) {
        let header = buffer_row(buf, 0);
        let row = buffer_row(buf, y);
        for (label, value) in USAGE_LABELS.iter().zip(values) {
            let end = header.rfind(label).unwrap() + label.len();
            assert_eq!(&row[end - value.len()..end], value, "{label}: {row}");
        }
    }

    fn sample_usage() -> RunUsage {
        RunUsage {
            prompt_tokens: Some(1234),
            cached_input_tokens: Some(617),
            completion_tokens: Some(56),
            turns: Some(7),
            cost_usd: Some(0.25),
            ..RunUsage::default()
        }
    }

    #[test]
    fn usage_cache_refreshes_on_snapshots_and_structural_changes() {
        let mut tree = StageTree::new("root".into());
        let row = stage("later", vec![false], Status::Done);
        assert_eq!(
            tree.usage_cache.cells(&row.key),
            &["-", "-", "-", "-", "-", "-", "-", "-"]
        );
        tree.apply_usage(2, [(row.key.clone(), sample_usage())]);
        // Values for rows not yet attached do not widen the outline.
        assert_eq!(tree.usage_cache.widths, [1; 8]);
        tree.rows.push(row);
        tree.rebuild_connectors();
        assert_eq!(tree.usage_cache.widths, [5, 2, 3, 1, 7, 3, 1, 1]);
        assert!(!tree.apply_usage(1, []));
        assert_eq!(tree.usage_cache.widths, [5, 2, 3, 1, 7, 3, 1, 1]);
        tree.apply_usage(2, []);
        assert_eq!(tree.usage_cache.widths, [1; 8]);
        assert_eq!(
            tree.usage_cache.cells(&tree.rows[1].key),
            &["-", "-", "-", "-", "-", "-", "-", "-"]
        );
    }

    #[test]
    fn usage_columns_align_using_offscreen_rows_and_stay_stable_when_scrolling() {
        let mut tree = StageTree::new("root".into());
        tree.rows.push(stage("small", vec![true], Status::Done));
        tree.rows.push(stage("large", vec![false], Status::Done));
        let mut small = sample_usage();
        small.prompt_tokens = Some(1);
        small.completion_tokens = Some(2);
        small.cached_input_tokens = Some(0);
        let mut large = sample_usage();
        large.prompt_tokens = Some(123456789);
        large.completion_tokens = Some(12345);
        large.cached_input_tokens = Some(123456789);
        large.turns = Some(123);
        tree.apply_usage(
            1,
            [
                (tree.rows[1].key.clone(), small),
                (tree.rows[2].key.clone(), large),
            ],
        );
        let first = render_tree(&tree, 120, 3);
        assert_usage_row(&first, 2, ["1", "2", "0%", "7", "$0.2500", "0", "-", "-"]);
        tree.cursor = tree.rows[2].key.clone();
        let scrolled = render_tree(&tree, 120, 3);
        assert_eq!(buffer_row(&first, 0), buffer_row(&scrolled, 0));
        let start = buffer_row(&first, 0).find("Input").unwrap();
        for x in start as u16..120 {
            assert_eq!(first[(x, 2)].symbol(), scrolled[(x, 1)].symbol());
        }
    }

    #[test]
    fn usage_columns_drop_from_the_right_and_reserve_twelve_name_cells() {
        let mut tree = StageTree::new("root".into());
        tree.apply_usage(1, [(tree.rows[0].key.clone(), sample_usage())]);
        // Header labels also determine column widths.
        for (width, suffix) in [
            (54, "1,234     56            50%     7 $0.2500"),
            (53, "1,234     56            50%     7"),
            (46, "1,234     56            50%     7"),
            (45, "1,234     56            50%"),
            (40, "1,234     56            50%"),
            (37, "1,234     56"),
            (25, "1,234     56"),
            (24, "1,234"),
            (18, "1,234"),
            (17, ""),
        ] {
            let buf = render_tree(&tree, width, 1);
            let rendered = text(&buf);
            if suffix.is_empty() {
                assert!(!rendered.contains("1,234"));
            } else {
                assert!(rendered.ends_with(suffix), "{width}: {rendered:?}");
            }
            assert!(rendered.contains('◈'));
        }
        for width in 0..=2 {
            let _ = render_tree(&tree, width, 1);
        }
    }

    #[test]
    fn usage_columns_keep_missing_distinct_from_zero() {
        let mut tree = StageTree::new("root".into());
        tree.rows.push(stage("zero", vec![false], Status::Done));
        tree.apply_usage(
            1,
            [(
                tree.rows[1].key.clone(),
                RunUsage {
                    prompt_tokens: Some(0),
                    cached_input_tokens: Some(0),
                    completion_tokens: Some(0),
                    turns: Some(0),
                    cost_usd: Some(0.0),
                    ..RunUsage::default()
                },
            )],
        );
        let buf = render_tree(&tree, 110, 3);
        assert_usage_row(&buf, 1, ["-", "-", "-", "-", "-", "-", "-", "-"]);
        assert_usage_row(&buf, 2, ["0", "0", "-", "0", "$0.0000", "0", "-", "-"]);
    }

    #[test]
    fn usage_columns_render_cache_percentage_from_inclusive_prompt() {
        for (prompt, cached, expected) in [
            (Some(1000), Some(750), "75%"),
            (Some(3), Some(1), "33%"),
            (Some(10), Some(0), "0%"),
            (Some(10), Some(10), "100%"),
            (Some(10), Some(15), "150%"),
            (Some(u64::MAX), Some(u64::MAX), "100%"),
            (None, Some(1), "-"),
            (Some(10), None, "-"),
            (None, None, "-"),
            (Some(0), Some(0), "-"),
            (Some(0), Some(1), "-"),
        ] {
            let mut tree = StageTree::new("root".into());
            tree.apply_usage(
                1,
                [(
                    tree.rows[0].key.clone(),
                    RunUsage {
                        prompt_tokens: prompt,
                        cached_input_tokens: cached,
                        ..RunUsage::default()
                    },
                )],
            );
            let buf = render_tree(&tree, 120, 2);
            let header = buffer_row(&buf, 0);
            let end = header.find("Cached input %").unwrap() + "Cached input %".len();
            let row = buffer_row(&buf, 1);
            assert_eq!(
                &row[end - expected.len()..end],
                expected,
                "prompt={prompt:?}, cached={cached:?}"
            );
        }
    }

    #[test]
    fn usage_columns_stay_width_bounded_at_every_column_boundary() {
        let row = stage("界界界界界界界界", vec![false], Status::Running);
        let cells = usage_cells(Some(&sample_usage()));
        let widths = std::array::from_fn(|index| cells[index].width());
        for width in 2..=160 {
            let columns = UsageColumns::new(widths, width, MIN_ACTIVITY_WIDTH);
            let line = columns.row_line((&row, &row.name), "running", true, true, width, &cells);
            assert!(line.width() <= width, "width={width}: {line}");
            if columns.count > 0 {
                assert!(width - UsageColumns::reserved(&widths[..columns.count]) >= 12);
                assert!(line.to_string().ends_with(&cells[columns.count - 1]));
                assert_eq!(line.width() + columns.activity_reserved(), width);
            }
        }
    }

    #[test]
    fn usage_columns_preserve_unicode_name_status_marker_and_cursor_styles() {
        let mut tree = StageTree::new("root".into());
        tree.rows
            .push(stage("界界界界界界界界", vec![false], Status::Running));
        tree.cursor = tree.rows[1].key.clone();
        tree.apply_usage(1, [(tree.rows[1].key.clone(), sample_usage())]);
        let buf = render_tree(&tree, 54, 2);
        assert!(text(&buf).contains('…'));
        assert_eq!(buf[(2, 1)].symbol(), "▶");
        assert_eq!(buf[(2, 1)].fg, DEFAULT_THEME.heading_primary);
        assert_eq!(buf[(6, 1)].fg, DEFAULT_THEME.sunburst);
        assert!(buf[(6, 1)].modifier.contains(Modifier::BOLD));
        for x in [2, 6, 53] {
            assert!(buf[(x, 1)].modifier.contains(Modifier::REVERSED));
        }
        assert_eq!(buf[(53, 1)].symbol(), "0");
        assert_eq!(buf[(53, 1)].fg, DEFAULT_THEME.subtle);
    }

    #[test]
    fn rendered_usage_keeps_root_task_zero_and_absent_details_distinct() {
        let mut tree = StageTree::new("root".into());
        for (name, id) in [("task", "one"), ("zero", "zero"), ("absent", "absent")] {
            let mut row = stage(name, vec![true], Status::Done);
            row.kind = RowKind::Task;
            row.key = RowKey::Task {
                path: "agent".into(),
                stage_run_id: "inv".into(),
                task: id.into(),
            };
            tree.rows.push(row);
        }
        tree.apply_usage(
            1,
            [
                (
                    RowKey::Root,
                    RunUsage {
                        prompt_tokens: Some(1000),
                        completion_tokens: Some(80),
                        cached_input_tokens: Some(260),
                        cache_creation_input_tokens: Some(37),
                        reasoning_tokens: Some(19),
                        turns: Some(3),
                        cost_usd: Some(0.25),
                        ..RunUsage::default()
                    },
                ),
                (
                    tree.rows[1].key.clone(),
                    RunUsage {
                        prompt_tokens: Some(200),
                        completion_tokens: Some(11),
                        cached_input_tokens: Some(50),
                        cache_creation_input_tokens: Some(7),
                        reasoning_tokens: Some(5),
                        turns: Some(1),
                        cost_usd: Some(0.01),
                        ..RunUsage::default()
                    },
                ),
                (
                    tree.rows[2].key.clone(),
                    RunUsage {
                        prompt_tokens: Some(0),
                        completion_tokens: Some(0),
                        cached_input_tokens: Some(0),
                        cache_creation_input_tokens: Some(0),
                        reasoning_tokens: Some(0),
                        turns: Some(0),
                        cost_usd: Some(0.0),
                        ..RunUsage::default()
                    },
                ),
            ],
        );
        let buf = render_tree(&tree, 120, 5);
        assert_usage_row(
            &buf,
            1,
            ["1,000", "80", "26%", "3", "$0.2500", "260", "37", "19"],
        );
        assert_usage_row(
            &buf,
            2,
            ["200", "11", "25%", "1", "$0.0100", "50", "7", "5"],
        );
        assert_usage_row(&buf, 3, ["0", "0", "-", "0", "$0.0000", "0", "0", "0"]);
        assert_usage_row(&buf, 4, ["-", "-", "-", "-", "-", "-", "-", "-"]);
        let narrow = render_tree(&tree, 25, 5);
        assert_eq!(
            buffer_row(&narrow, 0)
                .split_whitespace()
                .collect::<Vec<_>>(),
            ["Run", "/", "stage", "Input", "Output"]
        );
        assert!(buffer_row(&narrow, 1).ends_with("1,000     80"));
    }

    #[test]
    fn rendered_activity_uses_cached_path_width_and_only_truncates_when_needed() {
        let path = "outer.branch.with.a.long.current.stage.path";
        let mut tree = StageTree::new("root".into());
        tree.rows.push(stage(path, vec![false], Status::Running));
        tree.refresh_activity();
        let mut app = App::new();
        app.active_runs
            .insert("root".into(), ActiveRun::new("running"));
        let mut ctx = render_context(&app, "0");
        ctx.watch_tree = Some(&tree);
        for width in [120, 240] {
            let area = Rect::new(0, 0, width, 3);
            let mut buf = Buffer::empty(area);
            render(area, &mut buf, &ctx);
            let columns = UsageColumns::new(
                tree.usage_cache.widths,
                width as usize,
                tree.activity_width(),
            );
            let numeric_width = UsageColumns::reserved(&columns.widths[..columns.count]);
            assert_eq!(columns.count, USAGE_LABELS.len());
            assert!(width as usize - numeric_width - columns.activity_reserved() >= MIN_NAME_WIDTH);
            let root = buffer_row(&buf, 1);
            if width == 240 {
                assert!(root.ends_with(path), "{root}");
                assert_eq!(columns.activity_width, path.width());
            } else {
                assert!(columns.activity_width < path.width());
                assert!(text(&buf).contains('…'));
            }
        }
    }

    #[test]
    fn rendered_activity_tracks_running_frontier_and_agent_tasks_only_when_room() {
        let mut tree = StageTree::new("root".into());
        let mut agent = stage("outer.agent", vec![false], Status::Running);
        agent.kind = RowKind::Stage(StageKind::Agent);
        tree.rows.push(agent);
        let mut task = stage("task", vec![false, false], Status::Running);
        task.kind = RowKind::Task;
        task.key = RowKey::Task {
            path: "outer.agent".into(),
            stage_run_id: "inv".into(),
            task: "task".into(),
        };
        tree.rows.push(task);
        tree.refresh_activity();
        let mut app = App::new();
        app.active_runs
            .insert("root".into(), ActiveRun::new("running"));
        let draw = |tree: &StageTree, app: &App, width| {
            let mut ctx = render_context(app, "0");
            ctx.watch_tree = Some(tree);
            let area = Rect::new(0, 0, width, 5);
            let mut buf = Buffer::empty(area);
            render(area, &mut buf, &ctx);
            buf
        };
        let one = draw(&tree, &app, 140);
        assert!(buffer_row(&one, 0).ends_with("Activity            "));
        assert!(buffer_row(&one, 1).ends_with("outer.agent         "));
        assert!(buffer_row(&one, 2).ends_with("includes Tasks      "));
        assert!(buffer_row(&one, 3).ends_with(&" ".repeat(20)));
        let mut other = stage("other", vec![false], Status::Running);
        other.kind = RowKind::Stage(StageKind::Agent);
        tree.rows.push(other);
        tree.refresh_activity();
        let two = draw(&tree, &app, 140);
        assert!(buffer_row(&two, 1).ends_with("2 branches active   "));
        assert!(buffer_row(&two, 4).ends_with(&" ".repeat(20)));
        app.active_runs
            .insert("root".into(), ActiveRun::new("done"));
        let done = draw(&tree, &app, 140);
        assert!(buffer_row(&done, 1).ends_with(&" ".repeat(20)));
        assert!(buffer_row(&done, 2).ends_with("includes Tasks      "));
        let narrow = draw(&tree, &app, 100);
        assert!(!text(&narrow).contains("Activity"));
        assert!(!text(&narrow).contains("includes Tasks"));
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
