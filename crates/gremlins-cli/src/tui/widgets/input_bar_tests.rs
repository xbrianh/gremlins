use super::*;
use crate::tui::widgets::test_support::*;

#[test]
fn input_bar_view_only_targets_render_local_command_placeholder() {
    for status in [
        ConversationStatus::ReadOnly,
        ConversationStatus::Ended,
        ConversationStatus::Idle,
    ] {
        let mut ctx = input_ctx("", 0);
        ctx.target_is_session_chat = false;
        ctx.conversation_status = status;
        let mut bar = InputBarWidget::new();
        let width = 12;
        {
            let height = bar.desired_height(width, &ctx);
            let lines = InputBarWidget::context_lines(&ctx);
            assert_eq!(height as usize, wrapped_height(&lines, width));
            let area = Rect::new(0, 0, width, height);
            let mut buf = Buffer::empty(area);
            bar.render(area, &mut buf, &ctx);
            assert_eq!(
                rendered_rows(&buf, width, height),
                full_rendered_rows(&lines, width)
            );
            assert_eq!(buf[(2, 0)].style().bg, Some(DEFAULT_THEME.cursor));
            assert_eq!(lines[0].to_string(), ": local commands only (/help)");
            assert_eq!(ctx.input, "");
        }
    }
}

#[test]
fn input_bar_session_chat_and_interactive_agents_keep_composer() {
    // Empty input exposes an accidental command-only placeholder. Draft
    // rendering and cursor geometry are covered separately below.
    for (session_chat, status) in [
        (true, ConversationStatus::ReadOnly),
        (true, ConversationStatus::Ended),
        (true, ConversationStatus::Idle),
        (false, ConversationStatus::Running),
        (false, ConversationStatus::Paused),
    ] {
        let mut ctx = input_ctx("", 0);
        ctx.target_is_session_chat = session_chat;
        ctx.conversation_status = status;
        let area = Rect::new(0, 0, 80, 1);
        let mut buf = Buffer::empty(area);
        InputBarWidget::new().render(area, &mut buf, &ctx);
        assert_eq!(
            rendered_rows(&buf, 80, 1),
            full_rendered_rows(&InputBarWidget::full_lines(""), 80)
        );
        assert_eq!(buf[(0, 0)].symbol(), glyph::CHEVRON);
    }
}

#[test]
fn input_bar_local_commands_preserve_drafts_wrapping_and_cursor() {
    // Command preview, wide-character wrapping, and a scrolled draft.
    for (input, cursor) in [
        ("/help", 5),
        ("draft 😀 text\nsecond line", "draft 😀".len()),
        ("a\nb\nc\nd\ne\nf\ng", 13),
    ] {
        let mut ctx = input_ctx(input, cursor);
        ctx.target_is_session_chat = false;
        ctx.conversation_status = ConversationStatus::ReadOnly;
        ctx.completion_preview = Some(" suffix");
        let mut bar = InputBarWidget::new();
        let width = 10;
        let height = bar.min_height(width, &ctx);
        let area = Rect::new(0, 0, width, height);
        let mut buf = Buffer::empty(area);
        bar.render(area, &mut buf, &ctx);
        let lines = InputBarWidget::context_lines(&ctx);
        assert!(lines[0].to_string().starts_with(": "));
        assert!(!lines[0].to_string().contains("local commands only"));
        let expected = full_rendered_rows(&lines, width);
        assert_eq!(
            rendered_rows(&buf, width, height),
            expected[bar.v_scroll as usize..]
                .iter()
                .take(height as usize)
                .cloned()
                .collect::<Vec<_>>()
        );
        let (row, col) = InputBarWidget::cursor_position(cursor, input, width);
        assert_eq!(
            buf[(col, row - bar.v_scroll)].style().bg,
            Some(DEFAULT_THEME.cursor)
        );
        assert_eq!(ctx.input, input);
        assert_eq!(ctx.cursor, cursor);
    }
}

#[test]
fn cursor_position_uses_display_width_for_wide_chars() {
    // "😀" is 2 cells wide; "é" is 1 cell. Prompt is 2 cells.
    // input = "😀" → cursor at end = col 2 + 2 = 4.
    assert_eq!(InputBarWidget::cursor_position(4, "😀", 10), (0, 4));
    // input = "a😀" → cursor after 'a' (byte 1) = col 2 + 1 = 3.
    assert_eq!(InputBarWidget::cursor_position(1, "a😀", 10), (0, 3));
    // cursor after 😀 (byte 5) = col 2 + 1 + 2 = 5.
    assert_eq!(InputBarWidget::cursor_position(5, "a😀", 10), (0, 5));
}

#[test]
fn cursor_position_wraps_at_width() {
    // width 5, prompt 2 cells. "abcd" is a single word that word-wraps as
    // "> " / "abcd", so every character lands on row 1.
    assert_eq!(InputBarWidget::cursor_position(1, "abcd", 5), (1, 1));
    // Cursor after "abc" (byte 3) but more text follows → before 'd'.
    assert_eq!(InputBarWidget::cursor_position(3, "abcd", 5), (1, 3));
    // "abcd" → cursor at end, just past 'd'.
    assert_eq!(InputBarWidget::cursor_position(4, "abcd", 5), (1, 4));
}

#[test]
fn cursor_position_word_wraps_at_space_boundary() {
    // "hello world" at width 7 wraps as "> hello" / "world" (word wrap),
    // not "> hello" / " world" (linear wrap): the space at the boundary
    // is dropped. The cursor at end of input lands immediately after
    // "world".
    assert_eq!(
        InputBarWidget::cursor_position(11, "hello world", 7),
        (1, 5)
    );
    // At width 5 it wraps to three rows; the cursor parks at the end of
    // the final "world" row.
    assert_eq!(
        InputBarWidget::cursor_position(11, "hello world", 5),
        (2, 4)
    );
}

#[test]
fn cursor_position_on_wrap_space_parks_at_word_end() {
    // Cursor on the space that word-wrap drops (byte 5 in "hello world"
    // at width 7). The space occupies no cell, so the cursor sits at the
    // end of the preceding word "hello", which fills row 0 exactly.
    assert_eq!(InputBarWidget::cursor_position(5, "hello world", 7), (0, 6));
}

#[test]
fn cursor_position_mid_word_after_wrap() {
    // Cursor inside the word that follows a wrap boundary (byte 8 is the
    // 'r' in "world"), which lands on row 1 col 2.
    assert_eq!(InputBarWidget::cursor_position(8, "hello world", 7), (1, 2));
}

#[test]
fn cursor_position_ignores_marker_chars_in_input() {
    // The cursor is located by style, not symbol, so an input that already
    // contains the former marker characters ("😀", U+E000) cannot collide.
    assert_eq!(InputBarWidget::cursor_position(1, "a😀b", 10), (0, 3));
    assert_eq!(InputBarWidget::cursor_position(1, "a\u{E000}b", 10), (0, 3));
}

#[test]
fn cursor_position_parks_at_end_of_full_row() {
    // width 5, prompt 2 cells, input "abc" fills exactly 5 cells.
    // Cursor at end-of-input on a wrap boundary must park on (0, 4),
    // not address a non-existent row 1.
    assert_eq!(InputBarWidget::cursor_position(3, "abc", 5), (0, 4));
}

#[test]
fn cursor_position_zero_width_does_not_panic() {
    assert_eq!(InputBarWidget::cursor_position(0, "", 0), (0, 0));
    assert_eq!(InputBarWidget::cursor_position(3, "abc", 0), (0, 0));
}

#[test]
fn ensure_cursor_visible_scrolls_past_five_rows() {
    let mut bar = InputBarWidget::new();
    // width 5, prompt 2 cells. 30 chars → col 32 → row 6 (col_in_row 2).
    let input = "x".repeat(30);
    bar.ensure_cursor_visible(input.len(), &input, 5, 5);
    // Cursor row 6 must be within [v_scroll, v_scroll + 5).
    assert!(bar.v_scroll <= 6 && 6 < bar.v_scroll + 5);
    assert_eq!(bar.v_scroll, 2);
}

#[test]
fn ensure_cursor_visible_zero_width_does_not_panic() {
    let mut bar = InputBarWidget::new();
    bar.ensure_cursor_visible(0, "", 0, 5);
    bar.ensure_cursor_visible(3, "abc", 0, 5);
}

// ── multi-line input bar ────────────────────────────────────

#[test]
fn full_lines_splits_on_newline_with_chevron_on_first_line_only() {
    let lines = InputBarWidget::full_lines("one\ntwo\nthree");
    assert_eq!(lines.len(), 3);
    assert_eq!(lines[0].to_string(), "» one");
    assert_eq!(lines[1].to_string(), "  two");
    assert_eq!(lines[2].to_string(), "  three");
}

#[test]
fn full_lines_empty_input_yields_chevron_only() {
    let lines = InputBarWidget::full_lines("");
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].to_string(), "» ");
}

#[test]
fn full_lines_trailing_newline_produces_empty_continuation() {
    let lines = InputBarWidget::full_lines("a\n");
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0].to_string(), "» a");
    assert_eq!(lines[1].to_string(), "  ");
}

#[test]
fn wrapped_rows_counts_hard_breaks() {
    let bar = InputBarWidget::new();
    // Two logical lines at a wide width → 2 rows.
    assert_eq!(bar.wrapped_rows(80, "one\ntwo", None), 2);
    // Three logical lines → 3 rows.
    assert_eq!(bar.wrapped_rows(80, "one\ntwo\nthree", None), 3);
}

#[test]
fn cursor_position_on_second_logical_line() {
    // "ab\ncd" at width 10: line 0 = "» ab" (4 cells), line 1 = "  cd"
    // (4 cells). Cursor at end of input (byte 5) → end of line 1.
    assert_eq!(InputBarWidget::cursor_position(5, "ab\ncd", 10), (1, 4));
    // Cursor before 'c' (byte 3) → line 1, col 2 (after the 2-cell indent).
    assert_eq!(InputBarWidget::cursor_position(3, "ab\ncd", 10), (1, 2));
}

#[test]
fn cursor_position_on_newline_parks_at_end_of_prior_line() {
    // Cursor on the '\n' (byte 2 in "ab\ncd") sits at the end of line 0.
    assert_eq!(InputBarWidget::cursor_position(2, "ab\ncd", 10), (0, 4));
}

#[test]
fn cursor_position_word_wraps_within_a_logical_line() {
    // "hello world\nnext" at width 7. Line 0 wraps: "» hello" / "world".
    // Line 1 = "  next". Cursor at end of input lands after "next".
    let input = "hello world\nnext";
    let end = input.len();
    // "  next" is 6 cells, so end of line 1 is col 6, on row 2.
    assert_eq!(InputBarWidget::cursor_position(end, input, 7), (2, 6));
}

#[test]
fn ensure_cursor_visible_scrolls_to_later_logical_line() {
    let mut bar = InputBarWidget::new();
    // 10 logical lines at width 80 → 10 rows. Cursor at end (row 9) must
    // scroll within a 5-row window: v_scroll = 9 - 4 = 5.
    let input = "a\nb\nc\nd\ne\nf\ng\nh\ni\nj";
    bar.ensure_cursor_visible(input.len(), input, 80, 5);
    assert_eq!(bar.v_scroll, 5);
}

#[test]
fn render_multi_line_chevron_only_on_first_row() {
    let mut bar = InputBarWidget::new();
    let area = Rect::new(0, 0, 10, 3);
    let mut buf = Buffer::empty(area);
    let ctx = input_ctx("one\ntwo", 7);
    bar.render(area, &mut buf, &ctx);

    // Row 0 starts with the chevron glyph; row 1 starts with two spaces.
    let row0: String = (0..area.width).map(|x| buf[(x, 0)].symbol()).collect();
    let row1: String = (0..area.width).map(|x| buf[(x, 1)].symbol()).collect();
    assert!(row0.starts_with('»'), "row0 = {row0:?}");
    assert!(row1.starts_with("  "), "row1 = {row1:?}");
    assert!(row0.contains("one"), "row0 = {row0:?}");
    assert!(row1.contains("two"), "row1 = {row1:?}");
}

#[test]
fn render_draws_cursor_only_when_visible() {
    let mut bar = InputBarWidget::new();
    let area = Rect::new(0, 0, 5, 1);
    let mut buf = Buffer::empty(area);
    let ctx = input_ctx("abc", 3); // cursor at end, parked at (0,4)
    bar.render(area, &mut buf, &ctx);
    assert_eq!(buf[(4, 0)].style().bg, Some(DEFAULT_THEME.cursor));
    assert_ne!(buf[(0, 0)].style().bg, Some(DEFAULT_THEME.cursor));
}
