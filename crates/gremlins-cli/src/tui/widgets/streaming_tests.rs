use super::*;
use crate::tui::theme::DEFAULT_THEME;
use crate::tui::widgets::test_support::*;
use ratatui::style::Modifier;

#[test]
fn reasoning_partial_is_visible_in_reasoning_widget() {
    let mut reasoning = StreamingWidget::reasoning(5);
    reasoning.push_text("thinking");
    // The partial reasoning line must be visible before any newline.
    let text: Vec<String> = reasoning
        .rendered_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert!(text.contains(&"thinking".to_string()), "{text:?}");
}

#[test]
fn reasoning_trim_keeps_wrapped_tail() {
    let mut reasoning = StreamingWidget::reasoning(5);
    reasoning.push_text("abcdefghijklmnopqrstuvwxyz\n");
    reasoning.flush();

    reasoning.trim_to(2, 10);

    // The single long line is taller than the 2 visible rows, but the
    // live tail keeps it and scrolls the visible tail one wrapped row at
    // a time instead of dropping the whole logical line.
    assert_eq!(reasoning.rendered_lines().len(), 1);
    assert_eq!(reasoning.desired_rows(10), 2);
}

#[test]
fn reasoning_scrolled_tail_grows_with_streaming_chunks() {
    let mut reasoning = StreamingWidget::reasoning(5);
    for i in 0..5 {
        reasoning.push_text(&format!("reasoning line {i}\n"));
    }
    assert_eq!(reasoning.desired_rows(80), 5);

    reasoning.trim_to(2, 80);
    assert_eq!(reasoning.desired_rows(80), 2);

    // Chunks that arrive after the trim grow the visible tail instead of
    // being hidden behind a stale retained-visible-rows window.
    reasoning.push_text("reasoning line 5\n");
    reasoning.push_text("reasoning line 6\n");
    assert_eq!(reasoning.desired_rows(80), 4);
}

#[test]
fn reasoning_taller_allocation_does_not_resurrect_scrolled_rows() {
    let mut reasoning = StreamingWidget::reasoning(5);
    reasoning.push_text("abcdefghijklmnopqrstuvwxyz\n");
    reasoning.flush();

    reasoning.trim_to(2, 10);
    assert_eq!(reasoning.desired_rows(10), 2);

    // A later taller allocation must not bring back the wrapped rows
    // that already scrolled off the head of this live tail.
    reasoning.trim_to(4, 10);
    assert_eq!(reasoning.desired_rows(10), 2);
}

#[test]
fn reasoning_short_trailing_line_does_not_unscroll_head() {
    let mut reasoning = StreamingWidget::reasoning(5);
    reasoning.push_text("abcdefghijklmnopqrstuvwxyz\n");
    reasoning.push_text("tail\n");

    // The head line wraps to 5 body rows at outer width 10 (6 body
    // columns); the short trailing line is 1 row. With a 2-row
    // allocation the scrolled offset must stay 4 (four rows of the head
    // line hidden), not be clamped against the short tail line back to
    // zero.
    reasoning.trim_to(2, 10);
    assert_eq!(reasoning.desired_rows(10), 2);
    assert_eq!(reasoning.scrolled.get(), 4);
}

#[test]
fn reasoning_wider_viewport_does_not_resurrect_scrolled_head() {
    let mut reasoning = StreamingWidget::reasoning(5);
    reasoning.push_text("abcdefghijklmnopqrstuvwxyz\n");
    reasoning.flush();

    reasoning.trim_to(2, 10);
    assert_eq!(reasoning.desired_rows(10), 2);
    assert_eq!(reasoning.scrolled.get(), 3);

    // At width 80 the whole line fits on a single body row. The three
    // rows hidden at width 10 correspond to a prefix that still occupies
    // one wide row, so the previously hidden characters must not
    // reappear; the tail asks for no visible rows until new content
    // arrives.
    assert_eq!(reasoning.desired_rows(80), 0);
    assert_eq!(reasoning.scrolled.get(), 1);
}

#[test]
fn reasoning_narrower_viewport_does_not_hide_new_wraps() {
    let mut reasoning = StreamingWidget::reasoning(5);
    reasoning.push_text("abcdefghijklmnopqrstuvwxyz\n");
    reasoning.flush();

    // At outer width 10 the body gutter leaves 6 body columns, so the
    // 26-char word wraps to 5 rows.
    assert_eq!(reasoning.desired_rows(10), 5);
    // Nothing has scrolled off yet, so narrowing the body to a single
    // column must ask for all 26 newly wrapped rows rather than
    // clamping to the previous five visible rows.
    assert_eq!(reasoning.desired_rows(5), 26);
}

#[test]
fn reasoning_clear_resets_scrolled_tail() {
    let mut reasoning = StreamingWidget::reasoning(5);
    reasoning.push_text("first\nsecond\nthird\n");
    reasoning.trim_to(1, 80);
    assert_eq!(reasoning.desired_rows(80), 1);

    reasoning.clear();
    assert!(reasoning.is_empty());
    assert_eq!(reasoning.desired_rows(80), 0);

    reasoning.push_text("fresh\n");
    assert_eq!(reasoning.desired_rows(80), 1);
}

#[test]
fn reasoning_is_empty_when_never_fed() {
    let reasoning = StreamingWidget::reasoning(5);
    assert!(reasoning.is_empty());
    assert_eq!(reasoning.desired_rows(80), 0);
}

#[test]
fn reasoning_reports_uncapped_desired_height() {
    let mut reasoning = StreamingWidget::reasoning(5);
    for i in 0..10 {
        reasoning.push_text(&format!("reasoning line {i}\n"));
    }
    // The child component itself is uncapped; the transcript enforces
    // the 5-row band cap during finalize/measurement.
    assert_eq!(reasoning.desired_rows(80), 10);
}

#[test]
fn reasoning_desired_rows_are_wrapped_rows() {
    // The body gutter leaves 6 columns at outer width 10, so a 26-char
    // word wraps to 5 rows.
    let mut reasoning = StreamingWidget::reasoning(5);
    reasoning.push_text("abcdefghijklmnopqrstuvwxyz");
    assert_eq!(reasoning.desired_rows(10), 5);

    // A 52-char word wraps to 9 six-column rows, still reporting its
    // natural wrapped height at the component level even though the
    // transcript band cap is 5 rows.
    let mut reasoning = StreamingWidget::reasoning(5);
    reasoning.push_text("abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz");
    assert_eq!(reasoning.desired_rows(10), 9);
}

#[test]
fn streaming_widget_with_title_renders_title_line() {
    let ctx = input_ctx("", 0);
    let mut widget = StreamingWidget::new(reasoning_stream_line, 5, 10)
        .with_title_prefix("◆ ")
        .with_body_indent(4);
    widget.set_title("LIVE TITLE");
    for i in 0..8 {
        widget.push_text(&format!("line {i}\n"));
    }

    assert_eq!(widget.desired_height(20, &ctx), 6);
    assert!(widget.take_overflow(1, 20, &ctx).is_empty());

    let area = Rect::new(0, 0, 20, 5);
    let mut buf = Buffer::empty(area);
    widget.render(area, &mut buf, &ctx);

    let rows = rendered_rows(&buf, 20, 5);
    assert!(rows[0].contains("◆ LIVE TITLE"), "{rows:?}");
    assert!(rows.iter().any(|r| r.contains("    line 7")), "{rows:?}");
    assert!(!rows.iter().any(|r| r.contains("line 0")), "{rows:?}");
}

#[test]
fn streaming_widget_wrapped_body_indents_continuations_and_keeps_title_at_column_zero() {
    let ctx = input_ctx("", 0);
    let mut widget = StreamingWidget::new(reasoning_stream_line, 10, 10)
        .with_title_prefix("◆ ")
        .with_body_indent(4);
    widget.set_title("TITLE");
    widget.push_text("abcdefghijklmnopqrstuvwxyz\n");

    let width = 10;
    let area = Rect::new(0, 0, width, 8);
    let mut buf = Buffer::empty(area);
    widget.render(area, &mut buf, &ctx);

    let rows = rendered_rows(&buf, width, 8);
    assert_eq!(rows[0].trim_end(), "◆ TITLE", "{rows:?}");

    // Body gutter is 4 cells at width 10, leaving 6 body columns. The
    // 26-char word wraps into five rows, and every body row carries the
    // reserved gutter instead of only the first one.
    assert_eq!(rows[1].trim_end(), "    abcdef", "{rows:?}");
    assert_eq!(rows[2].trim_end(), "    ghijkl", "{rows:?}");
    assert_eq!(rows[3].trim_end(), "    mnopqr", "{rows:?}");
    assert_eq!(rows[4].trim_end(), "    stuvwx", "{rows:?}");
    assert_eq!(rows[5].trim_end(), "    yz", "{rows:?}");
}

#[test]
fn streaming_widget_left_margin_offsets_title_and_body() {
    let ctx = input_ctx("", 0);
    let mut widget = StreamingWidget::reasoning(5).with_left_margin(1);
    widget.set_title("TITLE");
    widget.push_text("abcdef\n");

    let width = 12;
    let area = Rect::new(0, 0, width, 3);
    let mut buf = Buffer::empty(area);
    widget.render(area, &mut buf, &ctx);

    let rows = rendered_rows(&buf, width, 3);
    // A one-cell left margin matches the transcript's own inset: the
    // title starts at column 1 and the four-cell body gutter follows it,
    // so the committed FIFO tail painted at the transcript's x+1 inset
    // lines up with the live band.
    assert_eq!(rows[0].trim_end(), " ◈ TITLE", "{rows:?}");
    assert_eq!(rows[1].trim_end(), "     abcdef", "{rows:?}");
}

#[test]
fn reasoning_title_uses_chrome_gold_style_distinct_from_tool_headers() {
    let ctx = input_ctx("", 0);

    // Reasoning headers render the glyph in chrome and the label in gold
    // bold, making them stronger than the nickel italic reasoning body.
    let mut reasoning = StreamingWidget::reasoning(5).with_left_margin(1);
    reasoning.set_title("clanking");
    let area = Rect::new(0, 0, 12, 1);
    let mut buf = Buffer::empty(area);
    reasoning.render(area, &mut buf, &ctx);

    assert_eq!(buf[(1, 0)].symbol(), "◈");
    assert_eq!(buf[(1, 0)].style().fg, Some(DEFAULT_THEME.chrome));
    assert_eq!(buf[(3, 0)].style().fg, Some(DEFAULT_THEME.heading_primary));
    assert!(buf[(3, 0)].style().add_modifier.contains(Modifier::BOLD));

    // The shared `◆` tool-header path remains nickel italic, not gold
    // bold, even when the same title text is rendered through it.
    let mut tool_like = StreamingWidget::new(reasoning_stream_line, 5, 10)
        .with_title_prefix("◆ ")
        .render_title_when_empty();
    tool_like.set_title("clanking");
    let mut tool_buf = Buffer::empty(area);
    tool_like.render(area, &mut tool_buf, &ctx);

    assert_eq!(tool_buf[(0, 0)].symbol(), "◆");
    assert_eq!(tool_buf[(0, 0)].style().fg, Some(DEFAULT_THEME.chrome));
    assert_eq!(tool_buf[(2, 0)].style().fg, Some(DEFAULT_THEME.subtle));
    assert!(tool_buf[(2, 0)]
        .style()
        .add_modifier
        .contains(Modifier::ITALIC));
    assert!(!tool_buf[(2, 0)]
        .style()
        .add_modifier
        .contains(Modifier::BOLD));
}

#[test]
fn empty_tool_stream_collapses_live_despite_commit_title() {
    let ctx = input_ctx("", 0);
    let tool = StreamingWidget::tool(10).with_title("grep foo");

    assert!(tool.is_empty());
    assert_eq!(tool.min_height(20, &ctx), 0);
    assert_eq!(tool.desired_height(20, &ctx), 0);
    assert_eq!(tool.max_height(20, &ctx), 0);
}

#[test]
fn streaming_widget_title_collapses_when_idle() {
    let ctx = input_ctx("", 0);
    let mut widget = StreamingWidget::new(reasoning_stream_line, 5, 10).with_title_prefix("◆ ");
    widget.set_title("LIVE");

    assert!(widget.is_empty());
    assert_eq!(widget.min_height(20, &ctx), 0);
    assert_eq!(widget.desired_height(20, &ctx), 0);
    assert_eq!(widget.max_height(20, &ctx), 0);
}

#[test]
fn streaming_widget_wrapping_title_paints_stream_after_measured_title_rows() {
    let ctx = input_ctx("", 0);
    let mut widget = StreamingWidget::new(reasoning_stream_line, 5, 10).with_title_prefix("◆ ");
    widget.set_title("THIS TITLE WRAPS");
    widget.push_text("one\ntwo\nthree\n");

    let width = 10;
    let title_rows = widget.title_rows(width, &ctx) as usize;
    assert!(
        title_rows > 1,
        "expected wrapping title, got {title_rows} row"
    );

    let area = Rect::new(0, 0, width, (title_rows + 3) as u16);
    let mut buf = Buffer::empty(area);
    widget.render(area, &mut buf, &ctx);

    let rows = rendered_rows(&buf, width, (title_rows + 3) as u16);
    assert!(
        rows[..title_rows].iter().any(|r| r.contains("TITLE")),
        "{rows:?}"
    );
    assert!(
        !rows[..title_rows].iter().any(|r| r.contains("one")),
        "{rows:?}"
    );
    assert!(
        rows[title_rows..].iter().any(|r| r.contains("one")),
        "{rows:?}"
    );
}
