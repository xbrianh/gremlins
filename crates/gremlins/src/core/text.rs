//! Byte-bounded text helpers that preserve UTF-8 character boundaries.

/// Clamp `text` to at most `max` bytes, retaining the start of the string.
pub(crate) fn truncate(text: &str, max: usize) -> String {
    if text.len() <= max {
        return text.to_string();
    }
    text[..text.floor_char_boundary(max)].to_string()
}

/// Clamp `text` to the last at most `max` bytes, cutting on a character
/// boundary at the start of the retained window.
///
/// For command output, the tail often contains the failing command rather
/// than the setup messages at the head.
pub(crate) fn truncate_tail(text: &str, max: usize) -> String {
    if text.len() <= max {
        return text.to_string();
    }
    let start = text.ceil_char_boundary(text.len() - max);
    text[start..].to_string()
}

#[cfg(test)]
mod tests {
    use super::{truncate, truncate_tail};

    #[test]
    fn empty_and_zero_limits() {
        for text in ["", "abc", "é🦀"] {
            assert_eq!(truncate(text, 0), "");
            assert_eq!(truncate_tail(text, 0), "");
        }
        assert_eq!(truncate("", usize::MAX), "");
        assert_eq!(truncate_tail("", usize::MAX), "");
    }

    #[test]
    fn exact_and_oversized_limits_preserve_text() {
        let text = "aé🦀z";
        for max in [text.len(), text.len() + 1, usize::MAX] {
            assert_eq!(truncate(text, max), text);
            assert_eq!(truncate_tail(text, max), text);
        }
    }

    #[test]
    fn multibyte_characters_are_never_split() {
        let text = "aé🦀z";
        let heads = ["", "a", "a", "aé", "aé", "aé", "aé", "aé🦀", text];
        let tails = ["", "z", "z", "z", "z", "🦀z", "🦀z", "é🦀z", text];
        for max in 0..=text.len() {
            assert_eq!(truncate(text, max), heads[max]);
            assert_eq!(truncate_tail(text, max), tails[max]);
            assert!(truncate(text, max).len() <= max);
            assert!(truncate_tail(text, max).len() <= max);
        }
    }
}
