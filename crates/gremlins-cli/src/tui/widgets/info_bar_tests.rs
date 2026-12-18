use super::*;
use crate::tui::render_context::ConversationIdentity;
use crate::tui::widgets::test_support::*;
use unicode_width::UnicodeWidthStr;

fn example_identity() -> ConversationIdentity {
    ConversationIdentity {
        run_id: "run-123".into(),
        definition: Some("pipeline".into()),
        stage: Some("build".into()),
        stage_run_id: Some("stage-456".into()),
    }
}

#[test]
fn identity_formats_optional_descriptions_without_dangling_separators() {
    let mut identity = example_identity();
    assert_eq!(
        identity.fitted_label(200),
        "Gremlin: pipeline · run-123 / build · stage-456"
    );
    identity.definition = Some("   ".into());
    identity.stage = Some(String::new());
    assert_eq!(identity.fitted_label(200), "Gremlin: run-123 / stage-456");
    identity.stage_run_id = None;
    assert_eq!(identity.fitted_label(200), "Gremlin: run-123");
    identity.stage = Some("build".into());
    assert_eq!(identity.fitted_label(200), "Gremlin: run-123 / build");
}

#[test]
fn identity_fitting_preserves_both_ids_before_clipping() {
    let mut identity = example_identity();
    identity.definition = Some("界😀".repeat(50));
    identity.stage = Some("長い工程".repeat(50));
    let minimal = "Gremlin: run-123 / stage-456";
    let minimum_width = Line::from(minimal).width();
    for width in [minimum_width, minimum_width + 5, 60] {
        let label = identity.fitted_label(width);
        assert!(label.contains("run-123"), "{label}");
        assert!(label.contains("stage-456"), "{label}");
        assert!(Line::from(label.as_str()).width() <= width, "{label}");
    }
    assert_eq!(identity.fitted_label(minimum_width), minimal);
    assert_eq!(identity.fitted_label(1), minimal);
}

#[test]
fn identity_fitting_handles_zero_width_stage_on_narrow_terminals() {
    let identity = ConversationIdentity {
        run_id: "run".into(),
        stage: Some("\u{0301}".into()),
        stage_run_id: Some("invocation".into()),
        ..Default::default()
    };
    assert_eq!(identity.fitted_label(1), "Gremlin: run / invocation");
}

#[test]
fn identity_fitting_keeps_graphemes_intact() {
    let mut identity = ConversationIdentity {
        run_id: "run".into(),
        definition: Some("👩‍💻e\u{0301}".repeat(3)),
        ..Default::default()
    };
    assert_eq!(identity.fitted_label(17), "Gremlin: 👩‍💻 · run");
    identity.definition = Some("e\u{0301}".repeat(10_000));
    assert_eq!(identity.fitted_label(16), "Gremlin: e\u{0301} · run");
}

#[test]
fn info_bar_uses_precomputed_running_indicator() {
    let mut ctx = input_ctx("", 0);
    ctx.identity.run_id = "界 · run".into();
    let area = Rect::new(0, 0, 160, 1);
    for running in [false, true] {
        ctx.has_running_runs = running;
        let mut buf = Buffer::empty(area);
        InfoBarWidget.render(area, &mut buf, &ctx);
        let label = "0 running";
        let column = (0..=area.width - label.len() as u16)
            .find(|&x| {
                label
                    .chars()
                    .enumerate()
                    .all(|(offset, ch)| buf[(x + offset as u16, 0)].symbol() == ch.to_string())
            })
            .expect("running count is visible");
        let expected = if running {
            DEFAULT_THEME.success
        } else {
            DEFAULT_THEME.code_border
        };
        assert_eq!(buf[(column, 0)].fg, expected);
    }
}

#[test]
fn info_bar_keeps_follow_indicator_when_shortcuts_do_not_fit() {
    let mut ctx = input_ctx("", 0);
    ctx.identity.run_id = "run".into();
    ctx.following_log = Some("followed-run");
    let expected = "Gremlin: run  status: idle  project:   0 running  following: followed-run";
    let width = expected.width() as u16;
    let area = Rect::new(0, 0, width, 1);
    let mut buf = Buffer::empty(area);
    InfoBarWidget.render(area, &mut buf, &ctx);
    assert_eq!(rendered_rows(&buf, width, 1)[0], expected);
}

#[test]
fn info_bar_drops_trailing_info_before_shortening_identity() {
    let mut ctx = input_ctx("", 0);
    ctx.identity = example_identity();
    ctx.chat_model = Some("model-name");
    let label = ctx.identity.fitted_label(200);
    let width = Line::from(label.as_str()).width() as u16;
    let area = Rect::new(0, 0, width, 1);
    let mut buf = Buffer::empty(area);
    InfoBarWidget.render(area, &mut buf, &ctx);
    assert_eq!(rendered_rows(&buf, width, 1)[0], label);

    ctx.identity.definition = Some("very long definition ".repeat(20));
    ctx.identity.stage = Some("very long stage ".repeat(20));
    InfoBarWidget.render(area, &mut buf, &ctx);
    let row = &rendered_rows(&buf, width, 1)[0];
    assert!(row.contains("run-123"), "{row}");
    assert!(row.contains("stage-456"), "{row}");
    assert!(!row.contains("status:"), "{row}");
}

#[test]
fn info_bar_wide_chat_and_watch_share_identity_and_stay_one_row() {
    let mut ctx = input_ctx("", 0);
    ctx.identity = example_identity();
    ctx.chat_model = Some("chat-model");
    ctx.following_log = Some("followed-run");
    ctx.project_name = "project-name";
    let area = Rect::new(0, 0, 250, 3);
    for watch in [false, true] {
        ctx.watch_screen = watch;
        let mut bar = InfoBarWidget;
        assert_eq!(bar.min_height(area.width, &ctx), 1);
        assert_eq!(bar.desired_height(area.width, &ctx), 1);
        assert_eq!(bar.max_height(area.width, &ctx), 1);
        let mut buf = Buffer::empty(area);
        bar.render(area, &mut buf, &ctx);
        let rows = rendered_rows(&buf, area.width, area.height);
        let row = &rows[0];
        assert!(row.starts_with("Gremlin: pipeline · run-123 / build · stage-456"));
        assert!(row.contains("status:"));
        assert!(row.contains("project-name"));
        assert!(row.contains("0 running"));
        for hint in [
            "model:",
            "chat-model",
            "following:",
            "Ctrl+G",
            "Tab",
            "/help",
        ] {
            assert_eq!(row.contains(hint), !watch, "{row}");
        }
        assert!(rows[1..].iter().all(|row| row.trim().is_empty()));
    }
    for width in [0, 1, 8] {
        let area = Rect::new(0, 0, width, 2);
        let mut buf = Buffer::empty(area);
        InfoBarWidget.render(area, &mut buf, &ctx);
        assert!(rendered_rows(&buf, width, 2)[1].trim().is_empty());
    }
}

#[test]
fn info_bar_renders_each_selected_conversation_status() {
    let area = Rect::new(0, 0, 160, 1);
    let mut ctx = input_ctx("", 0);
    ctx.target_is_session_chat = false;
    ctx.identity.run_id = "run".into();
    ctx.identity.stage = Some("agent".into());
    ctx.chat_model = Some("session_chat-only-model");
    let mut buf = Buffer::empty(area);
    for status in [
        ConversationStatus::ReadOnly,
        ConversationStatus::Running,
        ConversationStatus::Paused,
        ConversationStatus::Ended,
        ConversationStatus::Idle,
    ] {
        ctx.conversation_status = status;
        InfoBarWidget.render(area, &mut buf, &ctx);
        let row = &rendered_rows(&buf, area.width, 1)[0];
        assert!(
            row.contains(&format!("status: {}", status.label())),
            "{row}"
        );
        assert!(row.starts_with("Gremlin: run / agent"), "{row}");
        assert!(!row.contains("session_chat-only-model"), "{row}");
    }
}

#[test]
fn info_bar_shows_nonzero_background_count() {
    let mut ctx = input_ctx("", 0);
    let area = Rect::new(0, 0, 200, 1);
    let mut buf = Buffer::empty(area);
    for count in [3, 0] {
        ctx.background_count = count;
        InfoBarWidget.render(area, &mut buf, &ctx);
        let row = &rendered_rows(&buf, area.width, 1)[0];
        assert_eq!(
            row.contains("0 running  3 in background"),
            count == 3,
            "{row}"
        );
        assert_eq!(row.contains("in background"), count != 0, "{row}");
    }
}

#[test]
fn info_bar_shows_model_only_when_chat_model_is_some() {
    let width = 80;
    let height = 1;
    let area = Rect::new(0, 0, width, height);

    let mut with_model = input_ctx("", 0);
    with_model.chat_model = Some("openai/gpt-4o");
    let mut buf = Buffer::empty(area);
    InfoBarWidget.render(area, &mut buf, &with_model);
    let row = &rendered_rows(&buf, width, height)[0];
    assert!(row.contains("model:"), "expected model segment: {row:?}");
    assert!(
        row.contains("openai/gpt-4o"),
        "expected model value: {row:?}"
    );

    let without_model = input_ctx("", 0);
    let mut buf = Buffer::empty(area);
    InfoBarWidget.render(area, &mut buf, &without_model);
    let row = &rendered_rows(&buf, width, height)[0];
    assert!(
        !row.contains("model:"),
        "model segment must be omitted when None: {row:?}"
    );
}
