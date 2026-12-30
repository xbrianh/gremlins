#[derive(Default)]
pub(super) struct ResponseStream {
    accumulator: String,
    dirty: bool,
    literal: bool,
    /// Rendered response content already emitted to scrollback; excludes layout gaps.
    drained_lines: usize,
    /// Source position through which response content has been committed.
    cursor: Option<crate::tui::markdown::SourceCursor>,
    boundary_blanks_consumed: bool,
}

impl ResponseStream {
    pub(super) fn text(&self) -> &str {
        &self.accumulator
    }

    pub(super) fn is_empty(&self) -> bool {
        self.accumulator.is_empty()
    }

    pub(super) fn is_dirty(&self) -> bool {
        self.dirty
    }

    pub(super) fn is_literal(&self) -> bool {
        self.literal
    }

    pub(super) fn drained_lines(&self) -> usize {
        self.drained_lines
    }

    pub(super) fn cursor(&self) -> Option<crate::tui::markdown::SourceCursor> {
        self.cursor
    }

    pub(super) fn boundary_blanks_consumed(&self) -> bool {
        self.boundary_blanks_consumed
    }

    pub(super) fn set_cursor(
        &mut self,
        cursor: crate::tui::markdown::SourceCursor,
        boundary_blanks_consumed: bool,
    ) {
        self.cursor = Some(cursor);
        self.boundary_blanks_consumed = boundary_blanks_consumed;
    }

    pub(super) fn mark_clean(&mut self) {
        self.dirty = false;
    }

    pub(super) fn mark_dirty(&mut self) {
        self.dirty = true;
    }

    pub(super) fn add_drained_lines(&mut self, lines: usize) {
        self.drained_lines += lines;
        if lines > 0 {
            self.cursor = None;
            self.boundary_blanks_consumed = false;
        }
    }

    pub(super) fn reset_drained_lines(&mut self) {
        self.drained_lines = 0;
        self.cursor = None;
        self.boundary_blanks_consumed = false;
    }

    pub(super) fn set_literal(&mut self) {
        self.literal = true;
    }

    pub(super) fn push(&mut self, text: &str) {
        self.accumulator.push_str(text);
        self.mark_dirty();
    }

    pub(super) fn reconcile(&mut self, text: &str) -> bool {
        let suffix = unstreamed_suffix(&self.accumulator, text);
        if suffix.is_empty() {
            return false;
        }
        if !self.accumulator.is_empty() && suffix.len() == text.len() {
            let separator = if self.accumulator.ends_with("\n\n") || suffix.starts_with("\n\n") {
                ""
            } else if self.accumulator.ends_with('\n') || suffix.starts_with('\n') {
                "\n"
            } else {
                "\n\n"
            };
            self.accumulator.push_str(separator);
        }
        self.accumulator.push_str(suffix);
        self.mark_dirty();
        true
    }

    pub(super) fn take_for_seal(&mut self) -> String {
        self.cursor = None;
        self.boundary_blanks_consumed = false;
        std::mem::take(&mut self.accumulator)
    }

    pub(super) fn reset(&mut self) {
        *self = Self::default();
    }
}

/// Return only the authoritative text not already present in the stream.
fn unstreamed_suffix<'a>(accumulator: &str, text: &'a str) -> &'a str {
    if text.is_empty() || accumulator.ends_with(text) {
        return "";
    }
    let start = accumulator
        .char_indices()
        .map(|(index, _)| index)
        .find(|&start| text.starts_with(&accumulator[start..]))
        .unwrap_or(accumulator.len());
    &text[accumulator.len() - start..]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlap_uses_longest_suffix() {
        for (streamed, final_text, suffix, reconciled) in [
            (
                "prior\nsecond tur",
                "second turn",
                "n",
                "prior\nsecond turn",
            ),
            ("abab", "ababc", "c", "ababc"),
            ("hello", "hello world", " world", "hello world"),
            ("abc", "abc", "", "abc"),
            ("abc", "bcd", "d", "abcd"),
            ("Result:\n", "Ready.", "Ready.", "Result:\n\nReady."),
            ("Result:", "\n\nReady.", "\n\nReady.", "Result:\n\nReady."),
            (
                "Here's what I found:",
                "The timeout is 30 seconds.",
                "The timeout is 30 seconds.",
                "Here's what I found:\n\nThe timeout is 30 seconds.",
            ),
        ] {
            assert_eq!(unstreamed_suffix(streamed, final_text), suffix);
            let mut stream = ResponseStream::default();
            stream.push(streamed);
            assert_eq!(stream.reconcile(final_text), !suffix.is_empty());
            assert_eq!(stream.text(), reconciled);
        }
    }

    #[test]
    fn unicode_overlap_uses_character_boundaries() {
        assert_eq!(unstreamed_suffix("héllo 世界", "世界🙂"), "🙂");
        assert_eq!(unstreamed_suffix("🙂é", "é終"), "終");
        assert_eq!(unstreamed_suffix("é", "ê"), "ê");
    }

    #[test]
    fn reconcile_no_op_preserves_all_state() {
        for dirty in [false, true] {
            let mut stream = ResponseStream::default();
            stream.push("prior\ncomplete");
            stream.set_literal();
            stream.add_drained_lines(3);
            if !dirty {
                stream.mark_clean();
            }
            for text in ["", "complete", "prior\ncomplete"] {
                assert!(!stream.reconcile(text));
                assert_eq!(stream.text(), "prior\ncomplete");
                assert_eq!(stream.is_dirty(), dirty);
                assert!(stream.is_literal());
                assert_eq!(stream.drained_lines(), 3);
            }
        }
    }

    #[test]
    fn push_keeps_drained_lines_and_marks_dirty_even_when_empty() {
        let mut stream = ResponseStream::default();
        stream.add_drained_lines(2);
        stream.add_drained_lines(3);
        stream.push("");
        assert!(stream.is_dirty());
        assert_eq!(stream.drained_lines(), 5);
        stream.mark_clean();
        stream.push("text");
        assert!(stream.is_dirty());
        assert_eq!(stream.text(), "text");
        assert_eq!(stream.drained_lines(), 5);
    }

    #[test]
    fn seal_only_takes_text_until_parent_resets_drained() {
        let mut stream = ResponseStream::default();
        stream.push("sealed");
        stream.set_literal();
        stream.add_drained_lines(2);
        stream.mark_clean();
        assert_eq!(stream.take_for_seal(), "sealed");
        assert!(stream.is_empty());
        assert!(!stream.is_dirty());
        assert!(stream.is_literal());
        assert_eq!(stream.drained_lines(), 2);
        stream.reset_drained_lines();
        assert_eq!(stream.drained_lines(), 0);
        stream.mark_dirty();
        assert_eq!(stream.take_for_seal(), "");
        assert!(stream.is_dirty());
    }

    #[test]
    fn reset_restores_whole_default_state() {
        let mut stream = ResponseStream::default();
        stream.push("text");
        stream.set_literal();
        stream.add_drained_lines(5);
        stream.reset();
        assert!(stream.is_empty());
        assert!(!stream.is_dirty());
        assert!(!stream.is_literal());
        assert_eq!(stream.drained_lines(), 0);
    }
}
