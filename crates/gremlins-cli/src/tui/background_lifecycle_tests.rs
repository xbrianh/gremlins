use super::{
    app::{App, Target},
    apply_routed_chat_event, background, initiate_session_reset, install_reset_reply,
    screen::LiveArea,
    screen_app, Attachment, SessionChatInterrupt,
};
use crate::daemon_client::{chat::forward_frame, SessionRequest};
use ratatui::backend::TestBackend;
use serde_json::{json, Value};

fn fixture() -> (App, LiveArea<TestBackend>) {
    let mut app = App::new();
    app.set_chat_run_id("home".into());
    app.selected_target = app.session_chat_target();
    let mut live = LiveArea::with_backend(TestBackend::new(100, 24), 100, 24);
    screen_app::sync_app_state(&mut live, &app);
    let tag = refresh(&mut app);
    background::reply(&mut app, &mut live, &tag, Ok(commands("home", 3)));
    assert!(background::take_refresh_request(&mut app).is_none());
    (app, live)
}

fn refresh(app: &mut App) -> Value {
    let (tag, request) = background::take_refresh_request(app).expect("automatic list request");
    assert!(matches!(request, SessionRequest::Background { action, id: None } if action == "list"));
    tag
}

fn commands(run: &str, count: usize) -> Value {
    let commands: Vec<_> = (0..count)
        .map(|id| json!({"id":id.to_string(), "state":"running", "command":"silent-list-output"}))
        .collect();
    json!({"run_id":run, "commands":commands})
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

fn route(app: &mut App, live: &mut LiveArea<TestBackend>, run: &str, frame: Value) {
    let (event, turn, route, context) = forward_frame(frame, run).unwrap();
    apply_routed_chat_event(
        app,
        live,
        &mut SessionChatInterrupt::default(),
        event,
        turn,
        route,
        context,
    )
    .unwrap();
}

#[tokio::test]
async fn background_wake_submission_keeps_selected_draft_and_routes_home() {
    let (session, _writer) = crate::daemon_client::DaemonSession::with_withheld_chat_events();
    let session = std::sync::Arc::new(session);
    let (mut app, mut live) = fixture();
    let other = Target::from_run("other");
    live.select_conversation(&mut app, other.clone());
    app.replace_input("unsent operator draft");
    app.input_cursor = 7;
    super::send_chat_submission(&mut live, &mut app, &session, None).unwrap();
    assert_eq!(app.selected_target, other);
    assert_eq!(app.input.text(), "unsent operator draft");
    assert_eq!(app.input_cursor, 7);
    assert!(app.input_history.is_empty());
    assert!(!app.active_request);
    assert!(live.target_has_current_turn(&app.session_chat_target()));
    assert!(!live.target_has_current_turn(&other));
    assert!(!rendered(&app, &mut live).contains("background commands finished"));
    let home = app.session_chat_target();
    live.select_conversation(&mut app, home);
    assert!(rendered(&app, &mut live).contains("» background commands finished"));
}

#[tokio::test]
async fn background_wake_no_turn_preserves_prior_transcript() {
    let (session, _writer) = crate::daemon_client::DaemonSession::with_withheld_chat_events();
    let session = std::sync::Arc::new(session);
    let (mut app, mut live) = fixture();
    live.with_target_transcript(&app.session_chat_target(), |transcript, _| {
        transcript.push_transcript_line("prior transcript".into());
    });
    super::send_chat_submission(&mut live, &mut app, &session, None).unwrap();
    let token = app
        .conversations
        .session_chat_turn()
        .expect("wake token")
        .to_owned();
    assert!(live.target_has_current_turn(&app.session_chat_target()));
    assert!(rendered(&app, &mut live).contains("» background commands finished"));
    super::handle_chat_reply(
        &mut app,
        &mut live,
        &mut SessionChatInterrupt::default(),
        Some(token),
        true,
        Ok(json!({"type":"ok","started":false})),
    )
    .unwrap();
    assert!(app.conversations.session_chat_turn().is_none());
    assert!(!live.target_has_current_turn(&app.session_chat_target()));
    let text = rendered(&app, &mut live);
    assert!(text.contains("prior transcript"));
    assert!(!text.contains("background commands finished"));
    assert!(!app.active_request);
    assert_eq!(
        app.conversation_status(&app.session_chat_target()),
        super::ConversationStatus::Idle
    );
}

#[tokio::test]
async fn background_wake_decisions() {
    #[derive(Clone, Copy, Debug)]
    enum Step {
        Send,
        SubmitWake,
        Exit,
        Stopped,
        Done,
        Interrupted,
        Cancelled,
        HardCancel,
        EmptyWakeReply,
        TaskDone,
        Reset,
        Wake(bool),
    }
    use Step::*;
    let cases: &[(&str, &[Step])] = &[
        ("idle exit", &[Exit, Wake(true), Wake(false)]),
        (
            "mid-turn exit",
            &[Send, Exit, Wake(false), Done, Wake(true), Wake(false)],
        ),
        (
            "coalesced exits",
            &[Send, Exit, Exit, Wake(false), Done, Wake(true), Wake(false)],
        ),
        (
            "interrupted",
            &[
                Send,
                Interrupted,
                Exit,
                Wake(false),
                Send,
                Wake(false),
                Done,
                Wake(false),
            ],
        ),
        (
            "hard cancel with completed turn permits wake",
            &[
                Send,
                Exit,
                HardCancel,
                TaskDone,
                Wake(false),
                Done,
                Wake(true),
                Wake(false),
                Send,
                Done,
                Wake(false),
            ],
        ),
        (
            "hard cancel with interrupted turn holds wake",
            &[
                Send,
                Exit,
                HardCancel,
                Interrupted,
                Wake(false),
                Send,
                Done,
                Wake(false),
            ],
        ),
        (
            "hard cancel with cancelled turn permits wake",
            &[
                Send,
                Exit,
                HardCancel,
                Cancelled,
                Wake(true),
                Wake(false),
                Send,
                Done,
                Wake(false),
            ],
        ),
        (
            "hard cancel with empty wake reply permits next wake",
            &[
                SubmitWake,
                Exit,
                HardCancel,
                EmptyWakeReply,
                Wake(true),
                Wake(false),
                Send,
                Done,
                Wake(false),
            ],
        ),
        ("stopped", &[Stopped, Wake(false)]),
        ("reset clears due", &[Exit, Reset, Wake(false)]),
    ];
    for (name, steps) in cases {
        let (session, _writer) = crate::daemon_client::DaemonSession::with_withheld_chat_events();
        let session = std::sync::Arc::new(session);
        let (mut app, mut live) = fixture();
        let mut retired_token = None;
        for (seq, step) in steps.iter().enumerate() {
            match step {
                Send => {
                    super::send_chat_input(&mut live, &mut app, &session, "operator message".into())
                        .unwrap()
                }
                SubmitWake => {
                    super::send_chat_submission(&mut live, &mut app, &session, None).unwrap();
                }
                Exit | Stopped => route(
                    &mut app,
                    &mut live,
                    "home",
                    json!({"ts":0,"seq":seq,"corr_id":"r:home","event":{
                        "type":"background_exited","id":format!("job-{seq}"),"command":"true",
                        "state":if matches!(step, Stopped) { "stopped" } else { "exit 0" },
                        "duration_secs":1.0}}),
                ),
                TaskDone => {
                    let turn = app
                        .conversations
                        .session_chat_turn()
                        .map(str::to_owned)
                        .or_else(|| retired_token.clone())
                        .unwrap();
                    let corr = gremlins::events::CorrId::new()
                        .with_run("home")
                        .with_turn_token(&turn)
                        .with_task("1.child");
                    route(
                        &mut app,
                        &mut live,
                        "home",
                        json!({"ts":0,"seq":seq,"corr_id":corr.to_string(),"event":{
                            "type":"done","text":"task answer","summary":"task finished"}}),
                    );
                    assert_eq!(
                        app.conversations.session_chat_turn(),
                        if retired_token.is_some() {
                            None
                        } else {
                            Some(turn.as_str())
                        },
                        "{name}"
                    );
                }
                HardCancel => {
                    retired_token = app.conversations.session_chat_turn().map(str::to_owned);
                    assert!(retired_token.is_some(), "{name}");
                    super::hard_cancel_active_turn(&mut app, &mut live, &session);
                    assert!(app.conversations.session_chat_turn().is_none(), "{name}");
                }
                EmptyWakeReply => {
                    super::handle_chat_reply(
                        &mut app,
                        &mut live,
                        &mut SessionChatInterrupt::default(),
                        retired_token.clone(),
                        true,
                        Ok(json!({"type":"ok","started":false})),
                    )
                    .unwrap();
                    assert!(app.conversations.session_chat_turn().is_none(), "{name}");
                }
                Done | Interrupted | Cancelled => {
                    let turn = app
                        .conversations
                        .session_chat_turn()
                        .map(str::to_owned)
                        .or_else(|| retired_token.clone())
                        .expect("active or retired token");
                    let event = if matches!(step, Done) {
                        json!({"type":"done","text":"answer","summary":"finished"})
                    } else {
                        json!({"type":"ended","reason":if matches!(step, Cancelled) { "cancelled" } else { "interrupted" }})
                    };
                    route(
                        &mut app,
                        &mut live,
                        "home",
                        json!({"ts":0,"seq":seq,"corr_id":gremlins::events::CorrId::new().with_run("home").with_turn_token(&turn).to_string(),"event":event}),
                    );
                    assert!(app.conversations.session_chat_turn().is_none(), "{name}");
                    if retired_token.as_deref() == Some(turn.as_str()) {
                        assert!(
                            !live.target_has_current_turn(&app.session_chat_target()),
                            "{name}"
                        );
                    }
                }
                Reset => {
                    assert!(initiate_session_reset(
                        &mut app,
                        &mut live,
                        &mut Attachment::default()
                    ));
                    assert!(install_reset_reply(
                        &mut app,
                        &mut live,
                        "replacement".into(),
                        Ok(())
                    ));
                }
                Wake(expected) => assert_eq!(
                    background::take_wake(&mut app),
                    *expected,
                    "{name}: step {seq}"
                ),
            }
        }
    }
}

#[test]
fn background_lifecycle_discontinuity_refreshes_only_current_run() {
    for (run, accepted) in [("home", true), ("retired", false)] {
        let (mut app, mut live) = fixture();
        let other = Target::from_run("other");
        live.select_conversation(&mut app, other.clone());
        app.conversations.begin_session_chat_turn("active".into());
        route(
            &mut app,
            &mut live,
            run,
            json!({"type":"lagged", "message":"display-gap"}),
        );
        assert_eq!(app.selected_target, other);
        assert_eq!(app.conversations.session_chat_turn(), Some("active"));
        assert_eq!(app.background.count(), 3);
        let text = rendered(&app, &mut live);
        assert!(text.contains("3 in background"), "{text}");
        assert!(!text.contains("display-gap"), "{text}");
        if accepted {
            let tag = refresh(&mut app);
            assert!(background::take_refresh_request(&mut app).is_none());
            background::reply(&mut app, &mut live, &tag, Ok(commands("home", 1)));
            let text = rendered(&app, &mut live);
            assert!(text.contains("1 in background"), "{text}");
            assert!(!text.contains("silent-list-output"), "{text}");
        } else {
            assert!(background::take_refresh_request(&mut app).is_none());
        }
        let home = app.session_chat_target();
        live.select_conversation(&mut app, home);
        let text = rendered(&app, &mut live);
        assert_eq!(text.contains("display-gap"), accepted, "{text}");
    }
}

#[test]
fn background_lifecycle_turnless_notifications_use_routed_event_path() {
    for exited in [false, true] {
        for run in ["retired", "home"] {
            let (mut app, mut live) = fixture();
            let other = Target::from_run("other");
            live.select_conversation(&mut app, other.clone());
            let event = if exited {
                json!({"type":"background_exited", "id":"job", "command":"sleep 10",
                    "state":"exit 0", "duration_secs":1.25})
            } else {
                json!({"type":"background_started", "id":"job", "command":"sleep 10"})
            };
            route(
                &mut app,
                &mut live,
                run,
                json!({"ts":0, "seq":1, "corr_id":format!("r:{run}"), "event":event}),
            );
            assert_eq!(app.selected_target, other);
            assert_eq!(app.background.count(), 3);
            assert_eq!(app.conversations.session_chat_turn(), None);
            let expected = if exited {
                "background command finished: sleep 10 (exit 0)"
            } else {
                "background: job sleep 10"
            };
            let text = rendered(&app, &mut live);
            assert!(!text.contains(expected), "{text}");
            assert!(text.contains("3 in background"), "{text}");
            if run == "home" {
                let tag = refresh(&mut app);
                assert!(background::take_refresh_request(&mut app).is_none());
                background::reply(&mut app, &mut live, &tag, Ok(commands("home", 2)));
                assert!(rendered(&app, &mut live).contains("2 in background"));
            } else {
                assert!(background::take_refresh_request(&mut app).is_none());
            }
            let home = app.session_chat_target();
            live.select_conversation(&mut app, home);
            let text = rendered(&app, &mut live);
            assert_eq!(text.contains(expected), run == "home", "{text}");
            assert!(!text.contains("silent-list-output"), "{text}");
        }
    }
}

#[test]
fn background_lifecycle_reset_reply_clears_count_refreshes_and_rejects_old_list() {
    for success in [true, false] {
        for switch_selection in [false, true] {
            let (mut app, mut live) = fixture();
            route(
                &mut app,
                &mut live,
                "home",
                json!({"type":"lagged", "message":"before-reset"}),
            );
            let mut old = refresh(&mut app);
            old["visible"] = json!(true);
            assert!(initiate_session_reset(
                &mut app,
                &mut live,
                &mut Attachment::default()
            ));
            assert_eq!(app.background.count(), 0);
            assert!(!rendered(&app, &mut live).contains("in background"));
            assert!(background::take_refresh_request(&mut app).is_none());
            background::reply(&mut app, &mut live, &old, Ok(commands("home", 4)));
            background::reply(&mut app, &mut live, &old, Err("stale-error".into()));
            assert!(!rendered(&app, &mut live).contains("stale-error"));
            if switch_selection {
                live.select_conversation(&mut app, Target::from_run("other"));
            }
            let result = if success {
                Ok(())
            } else {
                Err("reset-failed".into())
            };
            assert_eq!(
                install_reset_reply(&mut app, &mut live, "replacement".into(), result),
                success
            );
            assert!(!app.session_recreating);
            if success && !switch_selection {
                assert_eq!(app.selected_target, Target::from_run("replacement"));
                let text = rendered(&app, &mut live);
                assert_eq!(text.matches("type /help for commands").count(), 1, "{text}");
            }
            let surviving = if success { "replacement" } else { "home" };
            assert_eq!(app.session_chat_target(), Target::from_run(surviving));
            if switch_selection {
                assert_eq!(app.selected_target, Target::from_run("other"));
            }
            assert_eq!(app.background.count(), 0);
            let tag = refresh(&mut app);
            assert_eq!(tag["run_id"], surviving);
            background::reply(&mut app, &mut live, &tag, Ok(commands(surviving, 2)));
            assert!(background::take_refresh_request(&mut app).is_none());
            if success {
                background::reply(&mut app, &mut live, &old, Ok(commands("home", 4)));
                background::reply(&mut app, &mut live, &old, Err("stale-error".into()));
            }
            assert_eq!(app.background.count(), 2);
            if success {
                live.select_conversation(&mut app, Target::from_run("home"));
                let text = rendered(&app, &mut live);
                assert!(!text.contains("silent-list-output"), "{text}");
                assert!(!text.contains("stale-error"), "{text}");
            }
            let text = rendered(&app, &mut live);
            assert!(text.contains("2 in background"), "{text}");
            let home = app.session_chat_target();
            live.select_conversation(&mut app, home);
            let text = rendered(&app, &mut live);
            assert!(!text.contains("silent-list-output"), "{text}");
            assert!(!text.contains("stale-error"), "{text}");
            assert_eq!(text.contains("reset-failed"), !success, "{text}");
            if success {
                assert_eq!(text.matches("type /help for commands").count(), 1, "{text}");
            }
        }
    }
}
