    #[tokio::test]
    async fn home_submission_paints_clanking_before_daemon_events() {
        use super::{screen::LiveArea, send_chat_input};
        use crate::daemon_client::DaemonSession;
        use ratatui::backend::TestBackend;
        use std::sync::Arc;

        let (session, _withheld_write) = DaemonSession::with_withheld_chat_events();
        let session = Arc::new(session);
        let mut app = App::new("test-project".to_owned());
        app.set_chat_run_id(session.chat_run_id().await);
        let mut live = LiveArea::with_backend(TestBackend::new(120, 24), 120, 24);
        let target = app.session_chat_target();
        screen_app::select_conversation(&mut live, &mut app, target);

        send_chat_input(&mut live, &mut app, &session, "first Home prompt".into()).unwrap();

        // Read the frame painted by submission itself: composing again would
        // hide a regression where only the later Running state adds the title.
        let buffer = live.backend().buffer();
        let frame = (0..24)
            .map(|y| {
                (0..120)
                    .map(|x| buffer[(x, y)].symbol())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(frame.contains("first Home prompt"), "{frame}");
        assert_eq!(frame.matches("clanking").count(), 1, "{frame}");
        let header = frame
            .lines()
            .find(|line| line.contains("clanking"))
            .unwrap();
        let header = header.trim();
        assert!(header.starts_with("◈ "), "{frame}");
        assert!(
            crate::tui::motif::glyph::SPINNER
                .iter()
                .any(|spinner| header.starts_with(&format!("◈ {spinner}"))),
            "{frame}"
        );
        assert!(header.contains("clanking · waiting for model"), "{frame}");
        assert!(live.has_active_reasoning());
        assert!(!frame.contains("clawnked"), "{frame}");
    }

    #[tokio::test]
    async fn home_submission_replaces_completed_counters_before_reasoning() {
        use super::{
            screen::LiveArea, send_chat_input, session_chat_events::apply_session_chat_event,
        };
        use crate::daemon_client::DaemonSession;
        use ratatui::backend::TestBackend;
        use std::sync::Arc;

        use super::attachment_tests::rendered_attachment;

        let (session, _requests) = DaemonSession::with_captured_chat_requests();
        let session = Arc::new(session);
        let mut app = App::new("test-project".to_owned());
        app.set_chat_run_id(session.chat_run_id().await);
        let mut live = LiveArea::with_backend(TestBackend::new(120, 24), 120, 24);
        let target = app.session_chat_target();
        screen_app::select_conversation(&mut live, &mut app, target.clone());
        let completed = "↑80 · ↓21 · ∴3 · Cached input % 20% · Σ↑100 · ↻2";
        live.with_target_transcript(&target, |_, reasoning| {
            let at = chrono::Utc::now();
            reasoning.turn_complete(
                &[],
                Some(gremlins::events::UsageStats {
                    prompt_tokens: Some(100),
                    cached_input_tokens: Some(20),
                    completion_tokens: Some(21),
                    reasoning_tokens: Some(3),
                    turns: 2,
                    ..Default::default()
                }),
                at,
            );
            reasoning.complete(at);
        });
        let previous = rendered_attachment(&mut live, &app);
        assert!(previous.contains(completed), "{previous}");

        send_chat_input(&mut live, &mut app, &session, "next question".into()).unwrap();
        let submitted = rendered_attachment(&mut live, &app);
        assert!(submitted.contains("next question"), "{submitted}");
        let headers = submitted
            .lines()
            .filter(|line| line.contains("clank") || line.contains("clawnk"))
            .map(str::trim)
            .collect::<Vec<_>>();
        assert_eq!(headers.len(), 1, "{submitted}");
        assert!(headers[0].contains("clanking · waiting for model"));
        assert!(headers[0].contains("↑- · ↓- · ∴-"));

        let turn = app.conversations.session_chat_turn().unwrap().to_owned();
        apply_session_chat_event(
            &mut app,
            &mut live,
            &mut Default::default(),
            gremlins::events::EventKind::ReasoningChunk {
                text: "new turn reasoning".into(),
            },
            Some(turn),
            None,
            None,
        )
        .unwrap();
        let reasoning = rendered_attachment(&mut live, &app);
        let headers = reasoning
            .lines()
            .filter(|line| line.contains("clank") || line.contains("clawnk"))
            .map(str::trim)
            .collect::<Vec<_>>();
        assert_eq!(headers.len(), 1, "{reasoning}");
        assert!(headers[0].contains("clanking · thinking"));
        assert_eq!(
            reasoning.matches("new turn reasoning").count(),
            1,
            "{reasoning}"
        );
        assert!(
            reasoning.find("◈ ").unwrap() < reasoning.find("new turn reasoning").unwrap(),
            "{reasoning}"
        );
        assert!(headers[0].contains("↓~"), "{reasoning}");
        assert!(!headers[0].contains("↑80"), "{reasoning}");
    }
