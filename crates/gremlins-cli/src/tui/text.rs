//! Terminal-column-aware text utilities shared by TUI views.

/// Truncate a string to at most `max_width` terminal columns.
/// Appends `…` (single-width) when truncation occurs.
pub(super) fn truncate_str(s: &str, max_width: usize) -> String {
    if max_width == 0 {
        return String::new();
    }
    let width = unicode_width::UnicodeWidthStr::width(s);
    if width <= max_width {
        return s.to_string();
    }
    // Leave one column for the ellipsis.
    let mut col = 0usize;
    let mut end = 0usize;
    let limit = max_width.saturating_sub(1);
    for (i, ch) in s.char_indices() {
        let cw = unicode_width::UnicodeWidthChar::width(ch).unwrap_or(0);
        if col + cw > limit {
            break;
        }
        col += cw;
        end = i + ch.len_utf8();
    }
    format!("{}…", &s[..end])
}

#[cfg(test)]
mod tests {
    use super::truncate_str;

    #[test]
    fn truncation_respects_terminal_columns() {
        for (input, width, expected) in [
            ("hello", 0, ""),
            ("hello", 5, "hello"),
            ("hello", 4, "hel…"),
            ("界界", 3, "界…"),
            ("界界", 2, "…"),
            ("界", 1, "…"),
            ("e\u{301}x", 1, "…"),
            ("e\u{301}xy", 2, "e\u{301}…"),
        ] {
            assert_eq!(truncate_str(input, width), expected);
        }
    }
}
