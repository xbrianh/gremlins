#[derive(Default)]
pub(super) struct ResponseStream {
    accumulator: String,
    dirty: bool,
    literal: bool,
    /// Rendered response content already emitted to scrollback; excludes layout gaps.
    drained_lines: usize,
    /// Rendered-text bytes committed within the first retained logical line.
    drained_prefix: usize,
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

    pub(super) fn drained_prefix(&self) -> usize {
        self.drained_prefix
    }

    pub(super) fn add_drained_prefix(&mut self, bytes: usize) {
        self.drained_prefix += bytes;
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
            self.drained_prefix = 0;
        }
    }

    pub(super) fn reset_drained_lines(&mut self) {
        self.drained_lines = 0;
        self.drained_prefix = 0;
    }

    pub(super) fn set_literal(&mut self) {
        self.literal = true;
    }

    pub(super) fn push(&mut self, text: &str) {
        self.accumulator.push_str(text);
        self.mark_dirty();
    }

    pub(super) fn replace(&mut self, text: &str) {
        self.accumulator.clear();
        self.accumulator.push_str(text);
        self.reset_drained_lines();
        self.mark_dirty();
    }

    pub(super) fn reconcile(&mut self, text: &str) -> bool {
        let suffix = unstreamed_suffix(&self.accumulator, text);
        if suffix.is_empty() {
            return false;
        }
        self.accumulator.push_str(suffix);
        self.mark_dirty();
        true
    }

    pub(super) fn take_for_seal(&mut self) -> String {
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
        assert_eq!(unstreamed_suffix("prior\nsecond tur", "second turn"), "n");
        assert_eq!(unstreamed_suffix("abab", "ababc"), "c");
        assert_eq!(unstreamed_suffix("hello", "hello world"), " world");
    }

    #[test]
    fn no_overlap_appends_and_empty_accumulator_accepts_text() {
        assert_eq!(unstreamed_suffix("first", "second"), "second");
        assert_eq!(unstreamed_suffix("", "second"), "second");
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
    fn replace_resets_drained_and_preserves_literal() {
        let mut stream = ResponseStream::default();
        stream.push("old");
        stream.set_literal();
        stream.add_drained_lines(4);
        stream.mark_clean();
        stream.replace("new");
        assert_eq!(stream.text(), "new");
        assert!(stream.is_dirty());
        assert!(stream.is_literal());
        assert_eq!(stream.drained_lines(), 0);
    }

    #[test]
    fn authoritative_suffix_preserves_committed_progress() {
        let mut stream = ResponseStream::default();
        stream.set_literal();
        stream.add_drained_lines(4);
        assert!(stream.reconcile("partial"));
        assert_eq!(stream.drained_lines(), 4);
        stream.mark_clean();
        assert!(stream.reconcile("partial complete"));
        assert_eq!(stream.text(), "partial complete");
        assert_eq!(stream.drained_lines(), 4);
        assert!(stream.is_dirty());
        assert!(stream.is_literal());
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
    fn reconcile_reuses_accumulator_capacity() {
        let mut stream = ResponseStream::default();
        stream.accumulator.reserve(128);
        stream.push("prior\npartial");
        let allocation = stream.accumulator.as_ptr();
        let capacity = stream.accumulator.capacity();

        assert!(stream.reconcile("partial complete"));

        assert_eq!(stream.text(), "prior\npartial complete");
        assert_eq!(stream.accumulator.as_ptr(), allocation);
        assert_eq!(stream.accumulator.capacity(), capacity);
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
