//! Shared table-rendering helpers: display-width-aware truncation and
//! terminal-width-aware LAUNCH-column clamping used by both the CLI
//! (`print_table`) and the TUI (`store_queries::format_listings`).

use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

pub(crate) const COL_GAP: usize = 2;

#[derive(Clone, Copy)]
pub(crate) enum FinalColumn {
    Pad,
    Verbatim,
}

#[derive(Clone, Copy)]
pub(crate) enum ColumnSpec {
    Left(&'static str),
    Right(&'static str),
    ClampedLeft(&'static str),
}

impl ColumnSpec {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Left(label) | Self::Right(label) | Self::ClampedLeft(label) => label,
        }
    }
}

/// Compute widths and clamp the marked final column, then render one line at a time.
pub(crate) fn render_table<'a>(
    columns: &'a [ColumnSpec],
    rows: &'a mut [Vec<String>],
    term_width: Option<usize>,
    final_column: FinalColumn,
) -> impl Iterator<Item = String> + 'a {
    let headers: Vec<_> = columns.iter().map(|column| column.label()).collect();
    let mut widths = compute_display_widths(&headers, rows);
    if matches!(columns.last(), Some(ColumnSpec::ClampedLeft(_))) {
        clamp_launch_column(&mut widths, rows, columns.len() - 1, COL_GAP, term_width);
    }
    let gap = " ".repeat(COL_GAP);
    let last = widths.len().saturating_sub(1);
    let render_row = move |cells: Vec<&str>| {
        cells
            .iter()
            .enumerate()
            .map(|(i, cell)| {
                let width = widths.get(i).copied().unwrap_or(0);
                if matches!(columns.get(i), Some(ColumnSpec::Right(_))) {
                    let padding = width.saturating_sub(UnicodeWidthStr::width(*cell));
                    format!("{}{cell}", " ".repeat(padding))
                } else if i == last && matches!(final_column, FinalColumn::Verbatim) {
                    (*cell).to_owned()
                } else {
                    pad_to_display_width(cell, width)
                }
            })
            .collect::<Vec<_>>()
            .join(&gap)
    };
    std::iter::once(headers)
        .chain(
            rows.iter()
                .map(|row| row.iter().map(String::as_str).collect()),
        )
        .map(render_row)
}

/// Display width of the Unicode ellipsis character (`…`, U+2026).
pub(crate) const ELLIPSIS_DISPLAY_WIDTH: usize = 1;

/// Compute per-column widths as the maximum display width across headers and
/// all rows.
pub(crate) fn compute_display_widths(headers: &[&str], rows: &[Vec<String>]) -> Vec<usize> {
    let mut widths: Vec<usize> = headers.iter().map(|h| UnicodeWidthStr::width(*h)).collect();
    for row in rows {
        for (i, cell) in row.iter().enumerate() {
            if i < widths.len() {
                widths[i] = widths[i].max(UnicodeWidthStr::width(cell.as_str()));
            }
        }
    }
    widths
}

/// Right-pad `s` with spaces so its display width equals `target`.
/// Returns `s` unchanged when it already meets or exceeds `target`.
pub(crate) fn pad_to_display_width(s: &str, target: usize) -> String {
    let current = UnicodeWidthStr::width(s);
    if current >= target {
        return s.to_string();
    }
    let pad = target - current;
    let mut result = String::with_capacity(s.len() + pad);
    result.push_str(s);
    for _ in 0..pad {
        result.push(' ');
    }
    result
}

/// Extract the definition-name prefix from a launch string — the first
/// whitespace-delimited token. This is the part users recognize and use to
/// distinguish definitions.
#[allow(dead_code)]
pub(crate) fn definition_name_prefix(launch: &str) -> &str {
    launch.split_whitespace().next().unwrap_or("")
}

/// Compute a preferred minimum LAUNCH display width from the longest
/// definition-name prefix across all rows. The returned width includes room
/// for the ellipsis so similarly-prefixed definitions stay distinguishable
/// even when truncated.
///
/// Returns `None` when no rows carry a recognizable prefix.
#[allow(dead_code)]
pub(crate) fn compute_min_launch_width_from_rows(
    rows: &[Vec<String>],
    launch_col: usize,
) -> Option<usize> {
    let max_name_width = rows
        .iter()
        .filter_map(|row| row.get(launch_col))
        .map(|cell| definition_name_prefix(cell))
        .map(UnicodeWidthStr::width)
        .max()
        .unwrap_or(0);
    if max_name_width == 0 {
        return None;
    }
    Some(max_name_width + ELLIPSIS_DISPLAY_WIDTH)
}

/// Truncate `s` to fit within `target_width` display columns, appending a
/// single Unicode ellipsis `…` (U+2026) when truncated. Returns the original
/// string unchanged when it already fits.
///
/// When `target_width` is smaller than the ellipsis itself, returns an empty
/// string so the caller never receives a result wider than `target_width`.
pub(crate) fn truncate_to_width(s: &str, target_width: usize) -> String {
    let s_width = UnicodeWidthStr::width(s);
    if s_width <= target_width {
        return s.to_string();
    }
    let ellipsis = "…";
    let ellipsis_width = UnicodeWidthStr::width(ellipsis);
    if target_width < ellipsis_width {
        return String::new();
    }
    let available = target_width - ellipsis_width;
    let mut result = String::with_capacity(s.len());
    let mut current_width = 0usize;
    for ch in s.chars() {
        let ch_width = UnicodeWidthChar::width(ch).unwrap_or(0);
        if current_width + ch_width > available {
            break;
        }
        current_width += ch_width;
        result.push(ch);
    }
    result.push_str(ellipsis);
    result
}

/// Clamp the LAUNCH column width and truncate its cells so the table fits
/// within `term_width` display columns.
///
/// * `widths` — column widths in display columns (from
///   `compute_display_widths`). Updated in-place; after truncation
///   `widths[launch_col]` retains its display-width semantics so callers
///   must use `pad_to_display_width` for alignment.
/// * `rows` — table rows; LAUNCH-column cells may be truncated in-place.
/// * `launch_col` — index of the LAUNCH column in `widths` / `rows`.
/// * `col_gap` — number of display columns between adjacent columns.
/// * `term_width` — available terminal width in display columns. `None`
///   means "not a terminal"; no clamping or truncation is performed.
pub(crate) fn clamp_launch_column(
    widths: &mut [usize],
    rows: &mut [Vec<String>],
    launch_col: usize,
    col_gap: usize,
    term_width: Option<usize>,
) {
    let term_cols = match term_width {
        Some(w) => w,
        None => return,
    };

    if launch_col >= widths.len() {
        return;
    }

    let gap_total = widths.len().saturating_sub(1) * col_gap;
    let total: usize = widths.iter().sum::<usize>() + gap_total;

    if total <= term_cols {
        return;
    }

    let without_launch = total.saturating_sub(widths[launch_col]);
    let available = term_cols.saturating_sub(without_launch);

    if available >= ELLIPSIS_DISPLAY_WIDTH {
        let launch_display = available;

        let mut max_display = 0usize;
        for row in rows.iter_mut() {
            if let Some(cell) = row.get_mut(launch_col) {
                if UnicodeWidthStr::width(cell.as_str()) > launch_display {
                    *cell = truncate_to_width(cell, launch_display);
                }
                max_display = max_display.max(UnicodeWidthStr::width(cell.as_str()));
            }
        }
        widths[launch_col] = max_display;
    } else {
        for row in rows.iter_mut() {
            if let Some(cell) = row.get_mut(launch_col) {
                cell.clear();
            }
        }
        widths[launch_col] = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ColumnSpec::{ClampedLeft, Left, Right};

    #[test]
    fn renderer_preserves_verbatim_final_cells_and_empty_cell_separator() {
        let mut rows = vec![
            vec!["界".into(), "x \t".into()],
            vec!["a".into(), String::new()],
            vec!["b".into(), "long".into()],
        ];
        let mut lines = render_table(
            &[Left("ID"), Left("END ")],
            &mut rows,
            None,
            FinalColumn::Verbatim,
        );
        assert_eq!(lines.next().as_deref(), Some("ID  END "));
        assert_eq!(lines.next().as_deref(), Some("界  x \t"));
        assert_eq!(lines.next().as_deref(), Some("a   "));
        assert_eq!(lines.next().as_deref(), Some("b   long"));
        assert_eq!(lines.next(), None);
    }

    #[test]
    fn renderer_aligns_unicode_and_pads_final_column() {
        let columns = [
            Left("ID"),
            Right("◷"),
            Right("↑"),
            Right("↓"),
            Right("∴"),
            Right("%"),
            Right("Σ↑"),
            Right("↻"),
            Right("$"),
            Left("END"),
        ];
        let mut rows = vec![
            ["界", "1", "22", "3", "44", "5", "66", "7", "界", "x"]
                .map(String::from)
                .to_vec(),
            ["a", "222", "3", "444", "5", "666", "7", "888", "1", "long"]
                .map(String::from)
                .to_vec(),
        ];
        assert_eq!(
            render_table(&columns, &mut rows, None, FinalColumn::Pad).collect::<Vec<_>>(),
            vec![
                ["ID", "  ◷", " ↑", "  ↓", " ∴", "  %", "Σ↑", "  ↻", " $", "END "].join("  "),
                ["界", "  1", "22", "  3", "44", "  5", "66", "  7", "界", "x   "].join("  "),
                ["a ", "222", " 3", "444", " 5", "666", " 7", "888", " 1", "long"].join("  "),
            ]
        );
    }

    #[test]
    fn renderer_renders_headers_without_rows() {
        assert_eq!(
            render_table(
                &[Left("ID"), Left("END")],
                &mut [],
                Some(80),
                FinalColumn::Pad
            )
            .collect::<Vec<_>>(),
            vec!["ID  END"]
        );
    }

    #[test]
    fn renderer_clamps_launch_and_preserves_other_columns() {
        let columns = [Left("ID"), Right("↑"), Right("$"), ClampedLeft("LAUNCH")];
        for policy in [FinalColumn::Pad, FinalColumn::Verbatim] {
            let mut rows = vec![
                ["界", "1", "222", "界界界界界界 --flag"]
                    .map(String::from)
                    .to_vec(),
                ["a", "333", "4", "short"].map(String::from).to_vec(),
            ];
            let lines = render_table(&columns, &mut rows, Some(21), policy).collect::<Vec<_>>();
            let suffix = if matches!(policy, FinalColumn::Pad) {
                "  "
            } else {
                ""
            };
            assert_eq!(
                lines,
                vec![
                    format!(
                        "ID    ↑    $  LAUNCH{pad}",
                        pad = if matches!(policy, FinalColumn::Pad) {
                            " "
                        } else {
                            ""
                        }
                    ),
                    "界    1  222  界界界…".to_owned(),
                    format!("a   333    4  short{suffix}"),
                ]
            );
            assert!(lines
                .iter()
                .all(|line| UnicodeWidthStr::width(line.as_str()) <= 21));
            assert_eq!(rows[0][3], "界界界…");
            assert_eq!(&rows[0][..3], &["界", "1", "222"]);
        }
    }

    #[test]
    fn renderer_does_not_clamp_without_terminal_width() {
        let columns = [Left("ID"), Right("↑"), Right("$"), ClampedLeft("LAUNCH")];
        for policy in [FinalColumn::Pad, FinalColumn::Verbatim] {
            let mut rows = vec![
                ["界", "1", "222", "界界界界界界 --flag"]
                    .map(String::from)
                    .to_vec(),
                ["a", "333", "4", "short"].map(String::from).to_vec(),
            ];
            let original = rows.clone();
            let pad = matches!(policy, FinalColumn::Pad);
            assert_eq!(
                render_table(&columns, &mut rows, None, policy).collect::<Vec<_>>(),
                vec![
                    format!(
                        "ID    ↑    $  LAUNCH{}",
                        if pad { " ".repeat(13) } else { String::new() }
                    ),
                    "界    1  222  界界界界界界 --flag".to_owned(),
                    format!(
                        "a   333    4  short{}",
                        if pad { " ".repeat(14) } else { String::new() }
                    ),
                ]
            );
            assert_eq!(rows, original);
        }
    }

    // ── pad_to_display_width ──

    #[test]
    fn pad_noop_when_already_at_target() {
        assert_eq!(pad_to_display_width("hello", 5), "hello");
        assert_eq!(pad_to_display_width("hello", 3), "hello");
    }

    #[test]
    fn pad_adds_spaces_to_reach_target() {
        let result = pad_to_display_width("hi", 5);
        assert_eq!(UnicodeWidthStr::width(result.as_str()), 5);
        assert!(result.starts_with("hi"), "expected hi prefix: {result}");
        assert!(result.ends_with("   "), "expected 3 spaces: {result:?}");
    }

    // ── definition_name_prefix ──

    #[test]
    fn prefix_extracts_first_token() {
        assert_eq!(definition_name_prefix("gremlins run --verbose"), "gremlins");
        assert_eq!(
            definition_name_prefix("long-definition-name --flag value"),
            "long-definition-name"
        );
    }

    #[test]
    fn prefix_returns_empty_for_blank() {
        assert_eq!(definition_name_prefix(""), "");
        assert_eq!(definition_name_prefix("   "), "");
    }

    #[test]
    fn prefix_single_token() {
        assert_eq!(definition_name_prefix("solo"), "solo");
    }

    // ── compute_min_launch_width_from_rows ──

    #[test]
    fn min_launch_from_definition_prefixes() {
        let rows = vec![
            vec!["short-name --flag".into()],
            vec!["very-long-definition-name --verbose --flag value".into()],
        ];
        let min = compute_min_launch_width_from_rows(&rows, 0);
        // "very-long-definition-name" = 25 + 1 ellipsis = 26
        assert_eq!(min, Some(26));
    }

    #[test]
    fn min_launch_returns_none_for_empty_launch_col() {
        let rows = vec![vec![String::new()]];
        assert_eq!(compute_min_launch_width_from_rows(&rows, 0), None);
    }

    // ── truncate_to_width ──

    #[test]
    fn truncate_noop_when_fits() {
        assert_eq!(truncate_to_width("hello", 5), "hello");
        assert_eq!(truncate_to_width("hello", 10), "hello");
    }

    #[test]
    fn truncate_narrow_target_returns_empty() {
        assert_eq!(truncate_to_width("hello", 0), "");
    }

    #[test]
    fn truncate_exactly_ellipsis_width() {
        let ellipsis_w = UnicodeWidthStr::width("…");
        let result = truncate_to_width("hello", ellipsis_w);
        assert!(
            UnicodeWidthStr::width(result.as_str()) <= ellipsis_w,
            "result wider than target: {result}"
        );
    }

    #[test]
    fn truncate_preserves_wide_characters_that_fit() {
        let result = truncate_to_width("éa world", 3);
        let w = UnicodeWidthStr::width(result.as_str());
        assert!(w <= 3, "result width {w} > 3: {result}");
        assert!(result.starts_with("éa"), "expected éa prefix: {result}");
        assert!(result.ends_with('…'));
    }

    #[test]
    fn truncate_wide_cjk_characters() {
        // Seven 界 (2 cells each) = 14 cells + ellipsis (1) = 15 cells
        let s: String = std::iter::repeat_n('界', 10).collect();
        let result = truncate_to_width(&s, 15);
        assert!(UnicodeWidthStr::width(result.as_str()) <= 15);
        assert!(result.ends_with('…'));
        // Should be 7 界 + ellipsis
        let chars: Vec<char> = result.chars().collect();
        assert_eq!(chars.len(), 8, "expected 7 界 + ellipsis: {result}");
    }

    // ── clamp_launch_column ──

    #[test]
    fn clamp_uses_remaining_width() {
        let mut widths = vec![4, 25];
        let mut rows = vec![vec!["id1".into(), "some-launch-command --flag".into()]];
        clamp_launch_column(&mut widths, &mut rows, 1, COL_GAP, Some(8));
        assert_eq!(rows[0][1], "s…");
        assert_eq!(widths, vec![4, 2]);
    }

    #[test]
    fn clamp_empties_column_when_no_room() {
        let mut widths = vec![4, 6];
        let mut rows = vec![vec!["id1".into(), "launch".into()]];
        clamp_launch_column(&mut widths, &mut rows, 1, COL_GAP, Some(6));
        assert!(rows[0][1].is_empty());
        assert_eq!(widths[1], 0);
    }

    #[test]
    fn clamp_with_wide_chars_in_launch() {
        let mut widths = vec![4, 20];
        let mut rows = vec![vec!["id1".into(), "界".repeat(10)]];
        let original = rows.clone();
        clamp_launch_column(&mut widths, &mut rows, 1, COL_GAP, Some(26));
        assert_eq!(widths, vec![4, 20]);
        assert_eq!(rows, original);

        clamp_launch_column(&mut widths, &mut rows, 1, COL_GAP, Some(16));
        assert_eq!(rows[0][1], "界界界界…");
        assert_eq!(widths, vec![4, 9]);
    }

    #[test]
    fn clamp_skips_when_launch_col_out_of_bounds() {
        let mut widths = vec![4, 6, 5];
        let mut rows = vec![vec!["a".into(), "b".into(), "c".into()]];
        let original_widths = widths.clone();
        let original_rows = rows.clone();

        clamp_launch_column(&mut widths, &mut rows, 5, 2, Some(40));

        assert_eq!(widths, original_widths);
        assert_eq!(rows, original_rows);
    }
}
