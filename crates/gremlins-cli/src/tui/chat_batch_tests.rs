use super::*;
use crate::daemon_client::SessionEvent;
use gremlins::events::EventKind;
use ratatui::backend::TestBackend;

#[test]
fn queued_home_output_preserves_transcript_order() {
    let mut app = App::new();
    let original = app.session_chat_target();
    app.conversations.begin_session_chat_turn("current".into());
    app.set_conversation_status(original, ConversationStatus::Running);
    app.active_request = true;
    let mut live = LiveArea::with_backend(TestBackend::new(48, 10), 48, 10);
    screen_app::sync_app_state(&mut live, &app);
    live.submit_prompt("catch up".into());
    let mut interrupt = SessionChatInterrupt::default();
    let (tx, mut rx) = mpsc::channel(256);
    let chat = |event| SessionEvent::Chat((event, Some("current".into()), None, None));
    let markers: Vec<_> = (0..140).map(|i| format!("marker-{i:03}")).collect();
    let response = markers.iter().map(|s| format!("{s}\n")).collect::<String>();
    for (index, marker) in markers.iter().enumerate() {
        if index == 70 {
            tx.try_send(SessionEvent::Raw(serde_json::json!({
                "type": "session_chat_run_identity", "turn": "current", "id": "registered"
            })))
            .unwrap();
        }
        tx.try_send(chat(EventKind::StreamChunk {
            text: format!("{marker}\n"),
        }))
        .unwrap();
    }
    tx.try_send(chat(EventKind::Done {
        text: response,
        summary: String::new(),
    }))
    .unwrap();

    let mut pending = None;
    while app.active_request {
        let event = pending.take().unwrap_or_else(|| rx.try_recv().unwrap());
        match event {
            SessionEvent::Chat(_) => {
                pending =
                    apply_chat_batch(&mut app, &mut live, &mut interrupt, event, &mut rx).unwrap();
                screen_app::compose(&mut live, &app, None).unwrap();
            }
            SessionEvent::Raw(raw) => {
                let rendered = transcript_text(&live);
                assert!(rendered.contains("marker-069"));
                assert!(!rendered.contains("marker-070"));
                apply_session_chat_identity(&mut app, &mut live, &raw);
                screen_app::compose(&mut live, &app, None).unwrap();
            }
            _ => panic!("unexpected session event"),
        }
    }
    assert_eq!(app.session_chat_target(), Target::from_run("registered"));
    assert_eq!(app.conversations.session_chat_turn(), None);
    assert_eq!(
        app.conversation_status(&app.session_chat_target()),
        ConversationStatus::Idle
    );
    assert!(!live.target_has_current_turn(&app.session_chat_target()));
    assert!(!live.has_active_reasoning());
    let rendered = transcript_text(&live);
    let mut previous = 0;
    for marker in markers {
        assert_eq!(rendered.matches(&marker).count(), 1, "{marker}: {rendered}");
        let position = rendered.find(&marker).unwrap();
        assert!(position >= previous, "out of order: {marker}");
        previous = position + marker.len();
    }
}

fn transcript_text(live: &LiveArea<TestBackend>) -> String {
    [live.backend().scrollback(), live.backend().buffer()]
        .into_iter()
        .flat_map(|buffer| {
            (buffer.area.y..buffer.area.bottom()).map(move |y| {
                (buffer.area.x..buffer.area.right())
                    .map(|x| buffer[(x, y)].symbol())
                    .collect::<String>()
            })
        })
        .collect::<Vec<_>>()
        .join("\n")
}
