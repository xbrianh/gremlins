use super::{
    app::{App, ConversationStatus, Target},
    screen::LiveArea,
    screen_app,
    session_chat_events::{apply_session_chat_event, apply_session_chat_identity},
    SessionChatInterrupt,
};
use gremlins_magic_bus::EventKind;
use ratatui::backend::TestBackend;
use serde_json::json;

fn run(id: &str) -> Target {
    Target::Run { run_id: id.into() }
}

fn live_area(app: &App) -> LiveArea<TestBackend> {
    let mut live = LiveArea::with_backend(TestBackend::new(80, 24), 80, 24);
    screen_app::sync_app_state(&mut live, app);
    live
}

fn rendered(app: &App, live: &mut LiveArea<TestBackend>) -> String {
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

#[test]
fn reserved_identity_and_acknowledgments_preserve_turn_ownership() {
    for completed in [false, true] {
        let mut app = App::new();
        let id = app.chat_run_id.as_deref().expect("preinstall identity");
        assert!(!id.is_empty());
        let original = run(id);
        assert_eq!(app.selected_target, original);
        assert_eq!(app.session_chat_target(), original);
        assert_eq!(app.conversations.session_chat_target(), &original);
        assert!(app.is_session_chat(&original));
        assert_eq!(app.conversation_status(&original), ConversationStatus::Idle);
        let mut live = live_area(&app);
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
                    run("replacement")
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
    let mut app = App::new();
    let mut live = live_area(&app);
    app.watch_following = Some("pipeline-root".into());
    live.show_runs();
    let frame = json!({"type":"transport_error", "run_id":"child-run", "reason":"child failure"});
    super::apply_watch_frame(&mut app, &mut live, &frame, 8, &Some(9));
    assert!(app.watch_follow_error.is_none());
    super::apply_watch_frame(&mut app, &mut live, &frame, 9, &Some(9));
    assert_eq!(app.watch_follow_error.as_deref(), Some("child failure"));
}

#[test]
fn stale_completion_and_failure_preserve_current_turn_then_failure_retires_it() {
    let mut app = App::new();
    let target = app.session_chat_target();
    let mut live = live_area(&app);
    app.conversations.begin_session_chat_turn("earlier".into());
    app.conversations.retire_session_chat_turn();
    app.conversations.begin_session_chat_turn("current".into());
    app.set_conversation_status(target.clone(), ConversationStatus::Running);
    app.active_request = true;
    live.submit_prompt("current prompt".into());
    live.push_response("current response");
    for event in [
        EventKind::Done {
            text: "stale completion".into(),
            summary: "stale summary".into(),
            usage: None,
        },
        EventKind::Error {
            message: "failed stale".into(),
            turn: None,
        },
    ] {
        apply_session_chat_event(
            &mut app,
            &mut live,
            &mut SessionChatInterrupt::default(),
            event,
            Some("earlier".into()),
            None,
        )
        .unwrap();
        assert_eq!(app.conversations.session_chat_turn(), Some("current"));
        assert!(app.active_request);
        assert_eq!(
            app.conversation_status(&target),
            ConversationStatus::Running
        );
        assert!(live.target_has_current_turn(&target));
        let text = rendered(&app, &mut live);
        assert!(text.contains("current prompt") && text.contains("current response"));
        for rejected in ["stale completion", "stale summary", "failed stale"] {
            assert!(!text.contains(rejected));
        }
    }
    apply_session_chat_event(
        &mut app,
        &mut live,
        &mut SessionChatInterrupt::default(),
        EventKind::Error {
            message: "failed current".into(),
            turn: None,
        },
        Some("current".into()),
        None,
    )
    .unwrap();
    assert!(app.conversations.session_chat_turn().is_none());
    assert!(rendered(&app, &mut live).contains("failed current"));
    apply_session_chat_event(
        &mut app,
        &mut live,
        &mut SessionChatInterrupt::default(),
        EventKind::TurnStarted {
            stage_run_id: "stage".into(),
        },
        Some("current".into()),
        None,
    )
    .unwrap();
    assert!(app.conversations.session_chat_turn().is_none());
}

#[test]
fn turnless_gaps_preserve_parked_state_and_reject_retired_routes() {
    for (active, routed) in [(false, false), (true, false), (false, true)] {
        let mut app = App::new();
        app.set_chat_run_id("retired".into());
        app.set_chat_run_id("current".into());
        app.select_composer(app.session_chat_target());
        let mut live = live_area(&app);
        let target = app.session_chat_target();
        if active {
            app.conversations.begin_session_chat_turn("current".into());
            app.set_conversation_status(target.clone(), ConversationStatus::Running);
            app.active_request = true;
            live.submit_prompt("current prompt".into());
            live.push_response("current response");
        }
        let status = app.conversation_status(&target);
        screen_app::select_conversation(&mut live, &mut app, run("other"));
        app.replace_input("other draft");
        app.input_cursor = 2;
        for id in if routed {
            vec!["retired", "current"]
        } else {
            vec!["current"]
        } {
            let event = EventKind::SystemWarning {
                message: crate::daemon_client::chat::DISCONTINUITY_NOTICE.into(),
                turn: None,
            };
            if routed {
                super::apply_routed_chat_event(
                    &mut app,
                    &mut live,
                    &mut SessionChatInterrupt::default(),
                    event,
                    None,
                    Some(crate::daemon_client::ChatRoute::Discontinuity { run_id: id.into() }),
                )
                .unwrap();
            } else {
                apply_session_chat_event(
                    &mut app,
                    &mut live,
                    &mut SessionChatInterrupt::default(),
                    event,
                    None,
                    None,
                )
                .unwrap();
            }
            assert_eq!(app.selected_target, run("other"));
            assert_eq!(app.input.text(), "other draft");
            assert_eq!(app.input_cursor, 2);
            if routed && id == "retired" {
                screen_app::select_conversation(&mut live, &mut app, target.clone());
                assert!(!rendered(&app, &mut live)
                    .contains(crate::daemon_client::chat::DISCONTINUITY_NOTICE));
                screen_app::select_conversation(&mut live, &mut app, run("other"));
                assert_eq!(app.selected_target, run("other"));
                assert_eq!(app.input.text(), "other draft");
                assert_eq!(app.input_cursor, 2);
            }
            assert!(!rendered(&app, &mut live)
                .contains(crate::daemon_client::chat::DISCONTINUITY_NOTICE));
            assert_eq!(
                app.conversations.session_chat_turn(),
                active.then_some("current")
            );
            assert_eq!(app.conversation_status(&target), status);
            assert_eq!(live.target_has_current_turn(&target), active);
        }
        screen_app::select_conversation(&mut live, &mut app, run("retired"));
        assert!(
            !rendered(&app, &mut live).contains(crate::daemon_client::chat::DISCONTINUITY_NOTICE)
        );
        screen_app::select_conversation(&mut live, &mut app, target);
        let text = rendered(&app, &mut live);
        assert!(text.contains(crate::daemon_client::chat::DISCONTINUITY_NOTICE));
        if active {
            assert!(app.active_request);
            assert!(text.contains("current response"));
        }
    }
}

#[test]
fn reset_preserves_background_attachment() {
    let mut app = App::new();
    let mut live = live_area(&app);
    let mut attachment = super::Attachment {
        target: Some(run("background")),
        subscription: Some(42),
        ..Default::default()
    };
    assert!(super::initiate_session_reset(
        &mut app,
        &mut live,
        &mut attachment
    ));
    assert_eq!(attachment.subscription, Some(42));
    assert_eq!(attachment.target, Some(run("background")));
    assert_eq!(attachment.generation, 0);
}

#[test]
fn migration_collisions_preserve_drafts_and_rekey_only_session_state() {
    for selected in ["source", "destination", "other"] {
        let mut app = App::new();
        let source = app.session_chat_target();
        let destination = run("replacement");
        let mut live = live_area(&app);
        app.conversations.begin_session_chat_turn("turn".into());
        app.set_conversation_status(source.clone(), ConversationStatus::Running);
        app.active_request = true;
        app.chat_model = Some("source-model".into());
        app.replace_input("source draft");
        app.input_cursor = 3;
        live.push_transcript_line("source transcript".into());
        screen_app::select_conversation(&mut live, &mut app, destination.clone());
        app.chat_model = Some("destination-model".into());
        app.replace_input("destination draft");
        app.input_cursor = 5;
        live.push_transcript_line("destination transcript".into());
        assert!(!app.active_request);
        match selected {
            "source" => screen_app::select_conversation(&mut live, &mut app, source.clone()),
            "other" => {
                screen_app::select_conversation(&mut live, &mut app, run("other"));
                app.replace_input("other draft");
                app.input_cursor = 2;
            }
            _ => {}
        }
        let follows_session = selected != "destination";
        app.watch_selection = Some(if follows_session {
            app.chat_run_id.clone().unwrap()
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
        assert_eq!(app.chat_run_id.as_deref(), Some("replacement"));
        assert_eq!(app.conversations.session_chat_turn(), Some("turn"));
        assert_eq!(
            app.conversation_status(&destination),
            ConversationStatus::Running
        );
        assert_eq!(
            app.selected_target,
            if selected == "other" {
                run("other")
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
            assert!(app.active_request);
            assert_eq!(app.chat_model.as_deref(), Some("source-model"));
            let text = rendered(&app, &mut live);
            assert!(text.contains("source transcript"));
            assert!(!text.contains("destination transcript"));
            screen_app::select_conversation(&mut live, &mut app, run("other"));
            screen_app::select_conversation(&mut live, &mut app, destination.clone());
        }
        screen_app::select_conversation(&mut live, &mut app, source);
        assert!(app.input.is_empty());
        assert_eq!(app.input_cursor, 0);
        assert!(!rendered(&app, &mut live).contains("source transcript"));
    }
}

#[test]
fn parked_chat_model_reply_is_restored_on_conversation_selection() {
    let mut app = App::new();
    let session = app.session_chat_target();
    let other = run("other");
    let mut live = live_area(&app);
    app.chat_model = Some("old-model".into());
    screen_app::select_conversation(&mut live, &mut app, other.clone());
    app.chat_model = Some("other-model".into());
    app.replace_input("other draft");
    app.input_cursor = 4;
    live.set_target_chat_model(&session, Some("queried-model".into()));
    assert_eq!(app.selected_target, other);
    assert_eq!(app.chat_model.as_deref(), Some("other-model"));
    assert_eq!(app.input.text(), "other draft");
    screen_app::select_conversation(&mut live, &mut app, session.clone());
    assert_eq!(app.chat_model.as_deref(), Some("queried-model"));
    screen_app::select_conversation(&mut live, &mut app, other);
    assert_eq!(app.chat_model.as_deref(), Some("other-model"));
    assert_eq!(app.input.text(), "other draft");
    assert_eq!(app.input_cursor, 4);
    live.set_target_chat_model(&session, None);
    screen_app::select_conversation(&mut live, &mut app, session);
    assert_eq!(app.chat_model, None);
}
