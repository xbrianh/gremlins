use super::*;

#[test]
fn strip_ansi_drops_trailing_incomplete_escape() {
    assert_eq!(strip_ansi("ok\u{1b}[31mred\u{1b}["), "okred");
}

#[test]
fn strip_ansi_drops_carriage_returns_and_other_controls_but_keeps_tab() {
    assert_eq!(strip_ansi("a\r b\u{1}c\td"), "a bc\td");
}
