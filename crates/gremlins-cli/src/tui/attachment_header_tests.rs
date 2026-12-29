    #[test]
    fn sequential_aggregate_completion_keeps_only_latest_header() {
        let (mut app, mut live, mut attachment, _) = passive_fixture();
        let a_header = "◈ clawnked · <1s · ↑80 · ↓21 · ∴3 · Cached input % 20% · Σ↑100 · ↻2";
        let b_header = "◈ clawnked · <1s · ↑270 · ↓42 · ∴6 · Cached input % 10% · Σ↑300 · ↻5";
        for (invocation, answer, turns, prompt, cached, completion, reasoning, calls) in [
            ("a", "alpha answer", 2, 100, 20, 21, 3, vec!["Read(alpha)"]),
            (
                "b",
                "beta answer",
                5,
                300,
                30,
                42,
                6,
                vec!["Read(beta)", "Read(gamma)"],
            ),
        ] {
            passive_frame(
                &mut app,
                &mut live,
                &mut attachment,
                record(
                    invocation,
                    serde_json::json!({"type":"stream_chunk", "text":answer}),
                ),
            );
            if invocation == "b" {
                let streaming = rendered_attachment(&mut live, &app);
                assert!(!streaming.contains("clawnked"), "{streaming}");
                assert!(!streaming.contains("↑80"), "{streaming}");
                for text in ["alpha answer", "beta answer"] {
                    assert_eq!(streaming.matches(text).count(), 1, "{streaming}");
                }
            }
            for event in [
                serde_json::json!({
                    "type":"turn_complete", "turn":turns, "text":answer, "tool_calls":calls,
                    "totals": {"turns":99, "prompt_tokens":9999},
                    "invocation_totals":{"turns":turns, "prompt_tokens":prompt,
                        "cached_input_tokens":cached, "completion_tokens":completion,
                        "reasoning_tokens":reasoning}
                }),
                serde_json::json!({"type":"done", "text":answer, "summary":""}),
            ] {
                passive_frame(
                    &mut app,
                    &mut live,
                    &mut attachment,
                    record(invocation, event),
                );
            }
            let finished = rendered_attachment(&mut live, &app);
            let headers = finished
                .lines()
                .filter(|line| line.contains("clawnked"))
                .map(str::trim)
                .collect::<Vec<_>>();
            assert_eq!(
                headers,
                vec![if invocation == "a" {
                    a_header
                } else {
                    b_header
                }],
                "{finished}"
            );
            if invocation == "b" {
                for text in [
                    "alpha answer",
                    "beta answer",
                    "Read(alpha)",
                    "Read(beta)",
                    "Read(gamma)",
                ] {
                    assert_eq!(finished.matches(text).count(), 1, "{finished}");
                    assert!(
                        finished.find(text).unwrap() < finished.find(b_header).unwrap(),
                        "{finished}"
                    );
                }
                assert!(!finished.contains("↑80"), "{finished}");
            }
        }
        screen_app::select_conversation(
            &mut live,
            &mut app,
            Target::invocation("run", "review", "a"),
        );
        let exact = rendered_attachment(&mut live, &app);
        let headers = exact
            .lines()
            .filter(|line| line.contains("clawnked"))
            .map(str::trim)
            .collect::<Vec<_>>();
        assert_eq!(headers, vec![a_header], "{exact}");
        assert_eq!(exact.matches("alpha answer").count(), 1, "{exact}");
        assert!(!exact.contains("beta answer"), "{exact}");
        assert!(!exact.contains("↑270"), "{exact}");
    }

    #[test]
    fn parallel_aggregate_completion_follows_terminal_event_order() {
        let (mut app, mut live, mut attachment, _) = passive_fixture();
        let a_running = "↑80 · ↓21 · ∴3";
        let a_header = "◈ clawnked · <1s · ↑80 · ↓21 · ∴3 · Cached input % 20% · Σ↑100 · ↻2";
        let b_header = "◈ clawnked · <1s · ↑270 · ↓42 · ∴6 · Cached input % 10% · Σ↑300 · ↻5";
        for (invocation, answer, turns, prompt, cached, completion, reasoning) in [
            ("a", "alpha answer", 2, 100, 20, 21, 3),
            ("b", "beta answer", 5, 300, 30, 42, 6),
        ] {
            for event in [
                serde_json::json!({"type":"stream_chunk", "text":answer}),
                serde_json::json!({
                    "type":"turn_complete", "turn":turns, "text":answer, "tool_calls":[],
                    "totals": {"turns":99, "prompt_tokens":9999},
                    "invocation_totals":{"turns":turns, "prompt_tokens":prompt,
                        "cached_input_tokens":cached, "completion_tokens":completion,
                        "reasoning_tokens":reasoning}
                }),
            ] {
                passive_frame(
                    &mut app,
                    &mut live,
                    &mut attachment,
                    record(invocation, event),
                );
            }
        }
        passive_frame(
            &mut app,
            &mut live,
            &mut attachment,
            record(
                "b",
                serde_json::json!({"type":"done", "text":"beta answer", "summary":""}),
            ),
        );
        let mixed = rendered_attachment(&mut live, &app);
        assert!(
            mixed
                .lines()
                .any(|line| line.contains("clanking · waiting for model")
                    && line.contains(a_running)),
            "{mixed}"
        );
        assert!(mixed.lines().any(|line| line.trim() == b_header), "{mixed}");
        for invocation in ["a", "b"] {
            // B's duplicate terminal event must not revive its superseded completion.
            passive_frame(
                &mut app,
                &mut live,
                &mut attachment,
                record(
                    invocation,
                    serde_json::json!({"type":"ended", "reason":"finished"}),
                ),
            );
        }
        let finished = rendered_attachment(&mut live, &app);
        let headers = finished
            .lines()
            .filter(|line| line.contains("clawnked"))
            .map(str::trim)
            .collect::<Vec<_>>();
        assert_eq!(headers, vec![a_header], "{finished}");
        for answer in ["alpha answer", "beta answer"] {
            assert_eq!(finished.matches(answer).count(), 1, "{finished}");
            assert!(
                finished.find(answer).unwrap() < finished.find(a_header).unwrap(),
                "{finished}"
            );
        }
        screen_app::select_conversation(
            &mut live,
            &mut app,
            Target::invocation("run", "review", "b"),
        );
        let exact = rendered_attachment(&mut live, &app);
        let headers = exact
            .lines()
            .filter(|line| line.contains("clawnked"))
            .map(str::trim)
            .collect::<Vec<_>>();
        assert_eq!(headers, vec![b_header], "{exact}");
    }

    #[test]
    fn execution_reasoning_totals_stay_in_band_after_completion() {
        for terminal in ["done", "ended"] {
            let (mut app, mut live, mut attachment, _) = passive_fixture();
            let target = Target::invocation("run", "review", "execution");
            screen_app::select_conversation(&mut live, &mut app, target.clone());
            for (index, value) in [
                serde_json::json!({"type":"operator_message", "text":"prompt"}),
                serde_json::json!({"type":"reasoning_chunk", "text":"discarded reasoning"}),
                serde_json::json!({"type":"stream_reset"}),
                serde_json::json!({"type":"reasoning_chunk", "text":"private reasoning"}),
                serde_json::json!({
                    "type":"turn_complete", "turn":9, "text":"answer", "tool_calls":[],
                    "stats":{"turn":9, "prompt_tokens":999},
                    "totals": {"turns":99, "prompt_tokens":9999},
                    "invocation_totals":{"turns":2, "prompt_tokens":1000, "cached_input_tokens":600,
                        "completion_tokens":50, "reasoning_tokens":10}
                }),
            ]
            .into_iter()
            .enumerate()
            {
                let mut frame = record("execution", value);
                frame["ts"] = serde_json::json!(index as u64 * 1000);
                { let target = target.clone(); apply_attachment_frame(&mut app, &mut live, &mut attachment, AttachmentFrame { target, value: frame.clone() }); };
                if frame["event"]["type"] == "stream_reset" {
                    let reset = rendered_attachment(&mut live, &app);
                    assert!(reset.contains("waiting for model"), "{reset}");
                    assert!(!reset.contains("discarded reasoning"), "{reset}");
                    assert!(!reset.contains("↓~"), "{reset}");
                    assert!(!reset.contains("∴~"), "{reset}");
                }
            }
            let running = rendered_attachment(&mut live, &app);
            assert!(running.contains("clanking"), "{running}");
            assert!(running.contains("↑400 · ↓50 · ∴10"), "{running}");

            let mut terminal_frame = record(
                "execution",
                serde_json::json!({"type":terminal, "text":"answer", "summary":"", "reason":"interrupted"}),
            );
            terminal_frame["ts"] = serde_json::json!(6000);
            { let target = target.clone(); apply_attachment_frame(&mut app, &mut live, &mut attachment, AttachmentFrame { target, value: terminal_frame }); };
            let finished = rendered_attachment(&mut live, &app);
            assert_eq!(finished.matches("clawnked").count(), 1, "{finished}");
            assert!(
                finished.contains("clawnked · 5s · ↑400 · ↓50 · ∴10"),
                "{finished}"
            );
            assert!(!finished.contains("discarded reasoning"), "{finished}");
            assert!(finished.contains("answer"), "{finished}");
        }
    }

    #[test]
    fn execution_frames_dispatch_progress_tools_and_completion() {
        let (mut app, mut live, mut attachment, _) = passive_fixture();
        let target = Target::invocation("run", "review", "execution");
        screen_app::select_conversation(&mut live, &mut app, target.clone());
        attachment.target = Some(target.clone());
        passive_frame(
            &mut app,
            &mut live,
            &mut attachment,
            record(
                "execution",
                serde_json::json!({
                    "type":"stream_chunk", "text":"progress body\n"
                }),
            ),
        );
        let progress = rendered_attachment(&mut live, &app);
        assert!(progress.contains("progress body"), "{progress}");
        for value in [
            serde_json::json!({"type":"tool_output_chunk", "id":"call-1", "name":"Bash", "call":"Bash(echo hello)", "text":"tool tail"}),
            serde_json::json!({"type":"tool_result", "id":"call-1", "name":"Bash", "call":"Bash(echo hello)", "output":"not the title", "status":"succeeded"}),
            serde_json::json!({"type":"stream_chunk", "text":"answer body"}),
            serde_json::json!({"type":"turn_complete", "text":"answer body", "tool_calls":["Bash(echo hello)"], "turn":1}),
            serde_json::json!({"type":"done", "text":"answer body", "summary":"distinct summary"}),
        ] {
            { let target = target.clone(); apply_attachment_frame(&mut app, &mut live, &mut attachment, AttachmentFrame { target, value: record("execution", value) }); };
        }
        for text in [
            "answer body",
            "distinct summary",
            "Bash(echo hello)",
            "tool tail",
        ] {
            assert_count(&mut live, &app, text, 1);
        }
        let finished = rendered_attachment(&mut live, &app);
        assert!(!finished.contains("not the title"));
        let title = finished
            .lines()
            .find(|line| line.contains("clawnked"))
            .unwrap();
        assert_eq!(
            title.trim(),
            "◈ clawnked · <1s · ↑- · ↓- · ∴- · Cached input % - · Σ↑- · ↻-",
            "{finished}"
        );
    }
