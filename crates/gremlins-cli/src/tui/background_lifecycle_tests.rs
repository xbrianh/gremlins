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
        }
    }
}
