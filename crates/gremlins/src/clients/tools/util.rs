/// Escape newlines/carriage-returns and truncate for compact display.
pub(crate) fn preview_str(s: &str, max_chars: usize) -> String {
    let truncated: String = s.chars().take(max_chars).collect();
    let escaped = truncated.replace('\n', "\\n").replace('\r', "\\r");
    if s.chars().count() > max_chars {
        format!("{escaped}…")
    } else {
        escaped
    }
}

/// Run a blocking closure on the tokio blocking thread pool.
pub(crate) async fn blocking_result(
    f: impl FnOnce() -> Result<String, String> + Send + 'static,
) -> Result<String, String> {
    match tokio::task::spawn_blocking(f).await {
        Ok(result) => result,
        Err(e) => Err(format!("Error: {e}")),
    }
}

/// Parse tool-call arguments from a JSON string.
pub(crate) fn parse_args(args_json: &str) -> Result<serde_json::Value, String> {
    serde_json::from_str(args_json).map_err(|e| format!("Error: invalid arguments: {e}"))
}

/// Extract a required string field from parsed JSON args.
pub(crate) fn req_str<'a>(args: &'a serde_json::Value, key: &str) -> Result<&'a str, String> {
    args.get(key)
        .and_then(|v| v.as_str())
        .ok_or_else(|| format!("Error: missing '{key}'"))
}

/// Append `marker` to a UTF-8-safe prefix of `text`, within `cap` bytes.
/// The marker is always appended, even when the text fits. If the marker
/// alone reaches or exceeds the cap, return only its UTF-8-safe prefix.
pub(crate) fn truncate_with_marker(text: &str, cap: usize, marker: &str) -> String {
    if marker.len() >= cap {
        return truncate_to_bytes(marker, cap);
    }
    let mut out = truncate_to_bytes(text, cap - marker.len());
    out.push_str(marker);
    out
}

/// Return a prefix of `s` that fits within `max_bytes`, at a valid UTF-8
/// character boundary.
pub(crate) fn truncate_to_bytes(s: &str, max_bytes: usize) -> String {
    let mut out = String::with_capacity(max_bytes.min(s.len()));
    let mut used = 0usize;
    for c in s.chars() {
        let cl = c.len_utf8();
        if used + cl > max_bytes {
            break;
        }
        out.push(c);
        used += cl;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::truncate_with_marker;

    #[test]
    fn zero_cap() {
        assert_eq!(truncate_with_marker("text", 0, "marker"), "");
        assert_eq!(truncate_with_marker("text", 0, ""), "");
    }

    #[test]
    fn marker_reaches_or_exceeds_cap() {
        assert_eq!(truncate_with_marker("text", 3, "marker"), "mar");
        assert_eq!(truncate_with_marker("text", 6, "marker"), "marker");
    }

    #[test]
    fn utf8_text_preserves_whole_characters_and_marker() {
        assert_eq!(truncate_with_marker("aé🦀z", 8, "…"), "aé…");
        assert_eq!(truncate_with_marker("aé🦀z", 10, "…"), "aé🦀…");
    }

    #[test]
    fn utf8_marker_is_truncated_only_at_character_boundaries() {
        assert_eq!(truncate_with_marker("text", 2, "…🦀"), "");
        assert_eq!(truncate_with_marker("text", 6, "…🦀"), "…");
        assert_eq!(truncate_with_marker("text", 7, "…🦀"), "…🦀");
    }

    #[test]
    fn short_or_empty_text_still_gets_marker() {
        assert_eq!(truncate_with_marker("hi", 10, "!"), "hi!");
        assert_eq!(truncate_with_marker("", 10, "!"), "!");
        assert_eq!(truncate_with_marker("hi", 3, "!"), "hi!");
    }

    #[test]
    fn empty_marker_only_truncates_text() {
        assert_eq!(truncate_with_marker("aé🦀", 4, ""), "aé");
        assert_eq!(truncate_with_marker("hi", 10, ""), "hi");
    }
}
