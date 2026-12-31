    #[test]
    fn finish_turn_places_completed_header_between_answer_and_input() {
        let (mut live_area, mut app) = chat_test_area(160, 12);
        live_area.submit_prompt("hi".into());
        let stats = "↑400 · ↓50 · ∴10 · Cached input % 60% · Σ↑1.0k · ↻3";
        let expected = format!("clawnked · <1s · {stats}");
        let at = chrono::Utc::now();
        live_area.with_target_transcript(&app.session_chat_target(), |transcript, reasoning| {
            reasoning.turn_complete(
                &[],
                Some(gremlins::events::UsageStats {
                    prompt_tokens: Some(1000),
                    cached_input_tokens: Some(600),
                    completion_tokens: Some(50),
                    reasoning_tokens: Some(10),
                    turns: 3,
                    ..Default::default()
                }),
                at,
            );
            reasoning.reasoning("thinking\n", at);
            reasoning.flush();
            transcript.push_response("answer");
        });
        let target = app.session_chat_target();
        super::super::apply_attachment_frame(
            &mut app,
            &mut live_area,
            &mut super::super::Attachment::default(),
            super::super::AttachmentFrame {
                target: target.clone(),
                value: serde_json::json!({
                    "ts": (at + chrono::Duration::milliseconds(100)).timestamp_millis(),
                    "seq": 1,
                    "corr_id": target.to_string(),
                    "event": {"type": "done", "text": "answer", "summary": ""},
                }),
            },
        );

        compose(&mut live_area, &app, None).unwrap();
        let visible = dump_buffer(live_area.backend().buffer());
        let lines: Vec<&str> = visible.lines().collect();
        let prompt = lines.iter().position(|l| l.contains("» hi"));
        let header = lines
            .iter()
            .position(|l| l.trim() == format!("◈ {expected}"));
        let input = lines.iter().position(|l| l.trim() == "»");
        let response = lines.iter().position(|l| l.contains("answer"));
        assert_eq!(
            visible.matches("◈ clawnked").count(),
            1,
            "exactly one live reasoning header should carry clawnked.\nBuffer:\n{visible}"
        );
        let (Some(prompt), Some(header), Some(response), Some(input)) =
            (prompt, header, response, input)
        else {
            panic!(
                "prompt, clawnked header, and response should all be visible.\nBuffer:\n{visible}"
            );
        };
        assert!(
            prompt < response && response < header && header + 1 == input,
            "visible order must be prompt → response → live clawnked header.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn first_reasoning_chunk_shows_body_and_one_header_updated_by_turn_complete() {
        let (mut live_area, mut app) = prompted_chat_test_area();
        app.conversations.begin_session_chat_turn("turn".into());
        super::super::session_chat_events::apply_session_chat_event(
            &mut app,
            &mut live_area,
            &mut Default::default(),
            serde_json::from_value(
                serde_json::json!({"type":"reasoning_chunk","text":"checking dependencies\n"}),
            )
            .unwrap(),
            Some("turn".into()),
            None,
            None,
        )
        .unwrap();

        compose(&mut live_area, &app, None).unwrap();
        let visible = dump_buffer(live_area.backend().buffer());
        let mut rows = visible.lines();
        let header = rows.find(|row| row.contains('◈')).expect("reasoning header");
        assert!(header.contains("clanking · thinking"), "{visible}");
        assert!(
            rows.next()
                .is_some_and(|row| row.contains("checking dependencies")),
            "first reasoning body should paint immediately below its header.\nBuffer:\n{visible}"
        );
        assert_eq!(
            visible.matches('◈').count(),
            1,
            "the header should render the reasoning glyph exactly once.\nBuffer:\n{visible}"
        );

        super::super::session_chat_events::apply_session_chat_event(
            &mut app,
            &mut live_area,
            &mut Default::default(),
            serde_json::from_value(serde_json::json!(
                {
                    "type": "turn_complete",
                    "turn": 1,
                    "text": "",
                    "tool_calls": [],
                    "stats": {
                        "turn": 1,
                        "prompt_tokens": 100,
                        "completion_tokens": 50,
                        "reasoning_tokens": 30,
                        "cached_input_tokens": 40
                    },
                    "totals": {"turns":99, "prompt_tokens":9999},
                    "invocation_totals": {
                        "turns": 1,
                        "prompt_tokens": 100,
                        "cached_input_tokens": 0
                    }
                }
            ))
            .unwrap(),
            Some("turn".into()),
            None,
            None,
        )
        .unwrap();
        compose(&mut live_area, &app, None).unwrap();
        let visible = dump_buffer(live_area.backend().buffer());
        let header = visible
            .lines()
            .find(|row| row.contains('◈'))
            .expect("reasoning header");
        assert!(
            header.contains("↑100"),
            "TurnComplete invocation totals should update the reasoning header.\nBuffer:\n{visible}"
        );
        assert_eq!(
            visible.matches('◈').count(),
            1,
            "the stats header should render the reasoning glyph exactly once.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn session_chat_keeps_prompt_totals_after_done_and_late_ended() {
        let (mut live, mut app) = chat_test_area(160, 16);
        app.set_chat_run_id("chat".into());
        app.selected_target = app.session_chat_target();
        live.bind_target(&app.selected_target);
        app.conversations.begin_session_chat_turn("operator".into());
        live.submit_prompt("question".into());
        let totals = serde_json::json!({
            "turns": 2, "prompt_tokens": 1000, "cached_input_tokens": 600,
            "completion_tokens": 50, "reasoning_tokens": 10
        });
        let running = "↑400 · ↓50 · ∴10 · Cached input % 60% · Σ↑1.0k · ↻2";
        let completed = "◈ clawnked · <1s · ↑400 · ↓50 · ∴10 · Cached input % 60% · Σ↑1.0k · ↻2";
        super::super::session_chat_events::apply_session_chat_event(
            &mut app,
            &mut live,
            &mut Default::default(),
            serde_json::from_value(serde_json::json!({
                "type": "turn_complete", "turn": 2, "text": "answer", "tool_calls": [],
                "stats": {"turn": 2, "prompt_tokens": 99, "completion_tokens": 88},
                "totals": {"turns":99, "prompt_tokens":9999},
                "invocation_totals": totals
            }))
            .unwrap(),
            Some("operator".into()),
            None,
            None,
        )
        .unwrap();
        let visible = composed_text(&mut live, &app);
        assert!(
            visible.lines().any(|line| line.contains(running)),
            "{visible}"
        );
        assert!(super::super::session_chat_events::apply_session_chat_event(
            &mut app,
            &mut live,
            &mut Default::default(),
            serde_json::from_value(serde_json::json!({"type":"done","text":"answer","summary":""}))
                .unwrap(),
            Some("operator".into()),
            None,
            None,
        )
        .unwrap());
        let visible = composed_text(&mut live, &app);
        assert!(
            visible.lines().any(|line| line.trim() == completed),
            "{visible}"
        );
        assert_eq!(app.conversations.session_chat_turn(), None);
        assert!(!live.is_animating());
        live.with_target_transcript(&app.selected_target, |transcript, reasoning| {
            assert!(!reasoning.active());
            transcript.push_tool_output_chunk(
                "live", "Bash(command=\"inspect\")", "working\n", chrono::Utc::now(),
            );
        });
        assert!(live.is_animating());

        // Done retires ownership, so a late Ended must be ignored, not reset the band.
        assert!(
            !super::super::session_chat_events::apply_session_chat_event(
                &mut app,
                &mut live,
                &mut Default::default(),
                serde_json::from_value(serde_json::json!({"type":"ended","reason":"interrupted"}))
                    .unwrap(),
                Some("operator".into()),
                None,
                None,
            )
            .unwrap()
        );
        let visible = composed_text(&mut live, &app);
        assert!(
            visible.lines().any(|line| line.trim() == completed),
            "{visible}"
        );
    }

    #[test]
    fn short_reasoning_band_keeps_newest_lines() {
        let cols: u16 = 80;
        let rows: u16 = 6;
        let (mut live_area, app) = chat_test_area(cols, rows);

        live_area.submit_prompt("hi".to_string());
        // A title header plus more reasoning than the short band can show.
        // The stats title is sticky: streaming the next agent-loop turn's
        // reasoning leaves it in place, so the short-band layout math still
        // has a header row.
        live_area.with_target_transcript(&app.session_chat_target(), |_, reasoning| {
            reasoning.start(chrono::Utc::now());
            for i in 0..6 {
                reasoning.reasoning(&format!("reasoning line {i}\n"), chrono::Utc::now());
            }
        });

        compose(&mut live_area, &app, None).unwrap();

        let visible = dump_buffer(live_area.backend().buffer());
        // The reasoning band carries the live header, so with 4
        // transcript rows (1 reserved for the prompt + 3 for the reasoning
        // band) only two body rows remain after the header. The band must
        // still keep the newest reasoning lines, not the head, and later
        // taller frames must not resurrect lines trimmed from this shorter
        // band.
        assert!(
            visible.contains("clanking · thinking"),
            "reasoning header should stay visible in the short band.\nBuffer:\n{visible}"
        );
        for i in 4..6 {
            assert!(
                visible.contains(&format!("reasoning line {i}")),
                "reasoning line {i} should be visible in the short-band tail.\nBuffer:\n{visible}"
            );
        }
        for i in 0..4 {
            assert!(
                !visible.contains(&format!("reasoning line {i}")),
                "reasoning line {i} should be trimmed by the short band.\nBuffer:\n{visible}"
            );
        }
    }

    #[test]
    fn finish_turn_commits_tall_response_to_scrollback() {
        let cols: u16 = 40;
        let rows: u16 = 8;
        let (mut live_area, mut app) = chat_test_area(cols, rows);

        live_area.push_transcript_line("banner".to_string());
        live_area.submit_prompt("hi".to_string());
        live_area.with_target_transcript(&app.session_chat_target(), |_, reasoning| {
            reasoning.start(chrono::Utc::now());
            reasoning.reasoning("thinking...", chrono::Utc::now());
            reasoning.flush();
        });
        live_area.push_tool("Done");
        live_area.push_tool("grep");

        // A response far taller than the viewport.
        let body: String = (0..40)
            .map(|i| format!("response line {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        live_area.with_target_transcript(&app.session_chat_target(), |transcript, _| {
            transcript.push_response(&body);
        });

        // Turn end: commit the transcript response. Tool lines are now part
        // of the transcript FIFO and overflow with it.
        { let target = app.session_chat_target(); super::super::apply_attachment_frame(&mut app, &mut live_area, &mut super::super::Attachment::default(), super::super::AttachmentFrame { target: target.clone(), value: serde_json::json!({"ts":1,"seq":1,"corr_id":target.to_string(),"event": {"type": "done", "text": body, "summary": "final summary line"}}) }); };
        live_area.push_transcript_line("42 tokens".to_string());

        compose(&mut live_area, &app, None).unwrap();

        // The tail (including the summary) must be present in the rendered
        // frame or the scrollback log, not dropped.
        let visible = dump_buffer(live_area.backend().buffer());
        let history = backend_scrollback(live_area.backend()).join("\n");
        assert!(history.contains("response line"), "{history}");
        let combined = format!("{history}\n{visible}");
        assert!(
            combined.contains("final summary line"),
            "summary should not be dropped.\nCombined:\n{combined}"
        );

        // Tool lines persist as transcript content in scrollback.
        assert!(
            combined.contains("Done") && combined.contains("grep"),
            "tool lines should survive as transcript content.\nCombined:\n{combined}"
        );
        // The completed band stays live and never enters terminal history.
        let bands: Vec<_> = combined
            .lines()
            .filter(|line| {
                line.contains("clanking")
                    || line.contains("clawnked")
                    || line.contains("thinking...")
            })
            .map(str::trim)
            .collect();
        assert_eq!(bands.len(), 1);
        assert!(bands[0].starts_with("◈ clawnked · "));
        let prompt = combined.find("» hi").expect("prompt present");
        let tool = combined.find("◇ Done").expect("tool present");
        let summary = combined
            .find("final summary line")
            .expect("summary present");
        let tokens = combined
            .find("42 tokens")
            .expect("post-turn system line present");
        assert!(
            prompt < tool && tool < summary && summary < tokens,
            "visible order must be prompt → tools → response → system line.\nCombined:\n{combined}"
        );
    }
