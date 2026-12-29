use super::{
    app::{App, ConversationStatus, Target},
    screen::LiveArea,
    screen_app,
    session_chat_events::{apply_session_chat_event, apply_session_chat_identity},
    SessionChatInterrupt,
};
use gremlins::events::EventKind;
use ratatui::backend::TestBackend;
use serde_json::json;

fn identity_draft(app: &mut App, text: &str, cursor: usize) {
    app.replace_input(text);
    app.input_cursor = cursor;
}

fn identity_running_turn(
    app: &mut App,
    live: &mut LiveArea<TestBackend>,
    target: &Target,
    turn: &str,
) {
    app.conversations.begin_session_chat_turn(turn.into());
    live.set_target_active_request(target, true);
}

fn identity_target(id: &str) -> Target {
    Target::from_run(id)
}

fn identity_live_area(app: &App) -> LiveArea<TestBackend> {
    let mut live = LiveArea::with_backend(TestBackend::new(80, 24), 80, 24);

    live.bind_target(&app.selected_target);
    live
}

fn identity_rendered(app: &App, live: &mut LiveArea<TestBackend>) -> String {
    screen_app::compose(live, app, None).unwrap();
    let buffer = live.backend().buffer();
    let area = buffer.area;
    (area.y..area.bottom())
        .map(|y| {
            (area.x..area.right())
                .map(|x| buffer[(x, y)].symbol())
                .collect::<String>()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn identity_event(
    app: &mut App,
    live: &mut LiveArea<TestBackend>,
    event: EventKind,
    turn: Option<&str>,
) {
    apply_session_chat_event(
        app,
        live,
        &mut SessionChatInterrupt::default(),
        event,
        turn.map(str::to_owned),
        None,
        None,
    )
    .unwrap();
}

#[test]
fn reserved_identity_and_acknowledgments_preserve_turn_ownership() {
    for completed in [false, true] {
        let mut app = App::new("test-project".to_owned());
        let id = app.chat_run_id();
        assert!(!id.is_empty());
        let original = identity_target(id);
        assert_eq!(app.selected_target, original);
        assert_eq!(app.session_chat_target(), original);
        assert_eq!(app.conversations.session_chat_target(), &original);
        assert!(app.is_session_chat(&original));
        let mut live = identity_live_area(&app);
        assert_eq!(
            app.conversation_status(&original, |target| live.target_active_request(target)),
            ConversationStatus::Idle
        );
        app.conversations.begin_session_chat_turn("latest".into());
        if completed {
            app.conversations.retire_session_chat_turn();
        }
        for turn in ["old", "", "latest"] {
            apply_session_chat_identity(
                &mut app,
                &mut live,
                &json!({"type":"session_chat_run_identity", "turn":turn, "id":"replacement"}),
            );
            assert_eq!(
                app.session_chat_target(),
                if turn == "latest" {
                    identity_target("replacement")
                } else {
                    original.clone()
                }
            );
            assert_eq!(
                app.conversations.session_chat_turn(),
                (!completed).then_some("latest")
            );
            assert_eq!(app.conversations.latest_session_chat_turn(), Some("latest"));
        }
    }
}

#[test]
fn aggregate_inline_watch_routes_child_frames_by_subscription() {
    let mut app = App::new("test-project".to_owned());
    let mut live = identity_live_area(&app);
    app.watch_following = Some("pipeline-root".into());
    live.show_runs();
    let frame = json!({"type":"transport_error", "run_id":"child-run", "reason":"child failure"});
    crate::tui::apply_watch_frame(&mut app, &mut live, &frame, 8, &Some(9));
    assert!(app.watch_follow_error.is_none());
    crate::tui::apply_watch_frame(&mut app, &mut live, &frame, 9, &Some(9));
    assert_eq!(app.watch_follow_error.as_deref(), Some("child failure"));
}

#[test]
fn stale_completion_and_failure_preserve_current_turn_then_failure_retires_it() {
    let mut app = App::new("test-project".to_owned());
    let target = app.session_chat_target();
    let mut live = identity_live_area(&app);
    app.conversations.begin_session_chat_turn("earlier".into());
    app.conversations.retire_session_chat_turn();
    identity_running_turn(&mut app, &mut live, &target, "current");
    live.submit_prompt("current prompt".into());
    live.with_target_transcript(&app.session_chat_target(), |transcript, _| {
        transcript.push_response("current response");
    });
    for event in [
        EventKind::Done {
            text: "stale completion".into(),
            summary: "stale summary".into(),
        },
        EventKind::Error {
            message: "failed stale".into(),
            turn: None,
        },
    ] {
        identity_event(&mut app, &mut live, event, Some("earlier"));
        assert_eq!(app.conversations.session_chat_turn(), Some("current"));
        assert!(live.target_active_request(&app.selected_target));
        assert_eq!(
            app.conversation_status(&target, |target| live.target_active_request(target)),
            ConversationStatus::Running
        );
        assert!(live.target_has_current_turn(&target));
        let text = identity_rendered(&app, &mut live);
        assert!(text.contains("current prompt") && text.contains("current response"));
        for rejected in ["stale completion", "stale summary", "failed stale"] {
            assert!(!text.contains(rejected));
        }
    }
    identity_event(
        &mut app,
        &mut live,
        EventKind::Error {
            message: "failed current".into(),
            turn: None,
        },
        Some("current"),
    );
    assert!(app.conversations.session_chat_turn().is_none());
    assert!(identity_rendered(&app, &mut live).contains("failed current"));
    identity_event(
        &mut app,
        &mut live,
        EventKind::TurnStarted {
            stage_run_id: "stage".into(),
        },
        Some("current"),
    );
    assert!(app.conversations.session_chat_turn().is_none());
}

#[test]
fn reset_preserves_background_attachment() {
    let mut app = App::new("test-project".to_owned());
    let mut live = identity_live_area(&app);
    let mut attachment = crate::tui::Attachment {
        target: Some(identity_target("background")),
        subscription: Some(42),
        ..Default::default()
    };
    assert!(crate::tui::initiate_session_reset(
        &mut app,
        &mut live,
        &mut attachment
    ));
    assert_eq!(attachment.subscription, Some(42));
    assert_eq!(attachment.target, Some(identity_target("background")));
    assert_eq!(attachment.generation, 0);
}

#[test]
fn migration_collisions_preserve_drafts_and_rekey_only_session_state() {
    for selected in ["source", "destination", "other"] {
        let mut app = App::new("test-project".to_owned());
        let source = app.session_chat_target();
        let destination = identity_target("replacement");
        let mut live = identity_live_area(&app);
        identity_running_turn(&mut app, &mut live, &source, "turn");
        live.set_target_chat_model(&app.selected_target, Some("source-model".into()));
        identity_draft(&mut app, "source draft", 3);
        live.push_transcript_line("source transcript".into());
        screen_app::select_conversation(&mut live, &mut app, destination.clone());
        live.set_target_chat_model(&app.selected_target, Some("destination-model".into()));
        identity_draft(&mut app, "destination draft", 5);
        live.push_transcript_line("destination transcript".into());
        assert!(!live.target_active_request(&app.selected_target));
        match selected {
            "source" => screen_app::select_conversation(&mut live, &mut app, source.clone()),
            "other" => {
                screen_app::select_conversation(&mut live, &mut app, identity_target("other"));
                identity_draft(&mut app, "other draft", 2);
            }
            _ => {}
        }
        let follows_session = selected != "destination";
        app.watch_selection = Some(if follows_session {
            app.chat_run_id().to_owned()
        } else {
            "other".into()
        });
        apply_session_chat_identity(
            &mut app,
            &mut live,
            &json!({"type":"session_chat_run_identity", "generation":7, "turn":"turn", "id":"replacement"}),
        );
        assert_eq!(
            app.watch_selection.as_deref(),
            Some(if follows_session {
                "replacement"
            } else {
                "other"
            })
        );
        assert_eq!(app.session_chat_target(), destination);
        assert_eq!(app.chat_run_id(), "replacement");
        assert_eq!(app.conversations.session_chat_turn(), Some("turn"));
        assert_eq!(
            app.conversation_status(&destination, |target| live.target_active_request(target)),
            ConversationStatus::Running
        );
        assert_eq!(
            app.selected_target,
            if selected == "other" {
                identity_target("other")
            } else {
                destination.clone()
            }
        );
        assert_eq!(
            app.input.text(),
            if selected == "other" {
                "other draft"
            } else {
                "destination draft"
            }
        );
        assert_eq!(app.input_cursor, if selected == "other" { 2 } else { 5 });
        screen_app::select_conversation(&mut live, &mut app, destination.clone());
        for _ in 0..2 {
            assert_eq!(app.input.text(), "destination draft");
            assert_eq!(app.input_cursor, 5);
            assert!(live.target_active_request(&app.selected_target));
            assert_eq!(
                live.target_chat_model(&app.selected_target),
                Some("source-model")
            );
            let text = identity_rendered(&app, &mut live);
            assert!(text.contains("source transcript"));
            assert!(!text.contains("destination transcript"));
            screen_app::select_conversation(&mut live, &mut app, identity_target("other"));
            screen_app::select_conversation(&mut live, &mut app, destination.clone());
        }
        screen_app::select_conversation(&mut live, &mut app, source);
        assert!(app.input.is_empty());
        assert_eq!(app.input_cursor, 0);
        assert!(!identity_rendered(&app, &mut live).contains("source transcript"));
    }
}

#[test]
fn parked_chat_model_reply_is_restored_on_conversation_selection() {
    let mut app = App::new("test-project".to_owned());
    let session = app.session_chat_target();
    let other = identity_target("other");
    let mut live = identity_live_area(&app);
    live.set_target_chat_model(&app.selected_target, Some("old-model".into()));
    screen_app::select_conversation(&mut live, &mut app, other.clone());
    live.set_target_chat_model(&app.selected_target, Some("other-model".into()));
    identity_draft(&mut app, "other draft", 4);
    live.set_target_chat_model(&session, Some("queried-model".into()));
    assert_eq!(app.selected_target, other);
    assert_eq!(
        live.target_chat_model(&app.selected_target),
        Some("other-model")
    );
    assert_eq!(app.input.text(), "other draft");
    screen_app::select_conversation(&mut live, &mut app, session.clone());
    assert_eq!(
        live.target_chat_model(&app.selected_target),
        Some("queried-model")
    );
    screen_app::select_conversation(&mut live, &mut app, other);
    assert_eq!(
        live.target_chat_model(&app.selected_target),
        Some("other-model")
    );
    assert_eq!(app.input.text(), "other draft");
    assert_eq!(app.input_cursor, 4);
    live.set_target_chat_model(&session, None);
    screen_app::select_conversation(&mut live, &mut app, session);
    assert_eq!(live.target_chat_model(&app.selected_target), None);
}
