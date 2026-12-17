use super::*;
use crate::tui::widgets::test_support::*;
use gremlins::events::{CorrId, EventContext, EventKind};

// Shared prompt/answer/title setup formerly repeated by the reasoning commit,
// exactly-once, short-display, and FIFO-isolation tests.
fn reasoning_turn(body: &[String]) -> (TranscriptWidget, StreamingWidget) {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("answer");
    let mut reasoning = StreamingWidget::reasoning(TranscriptWidget::STREAM_MAX_ROWS);
    reasoning.set_title("turn 1 stats");
    for chunk in body {
        reasoning.push_text(chunk);
    }
    reasoning.flush();
    (transcript, reasoning)
}

fn transcript_rows(transcript: &TranscriptWidget) -> Vec<String> {
    transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(ToString::to_string)
        .collect()
}

#[test]
fn exec_output_records_render_literal_rows_including_empty_records() {
    let mut transcript = TranscriptWidget::new();
    for (text, stderr) in [
        ("", false),
        ("# heading", false),
        ("**literal**", false),
        ("", false),
        ("", false),
        ("failure", true),
        ("", true),
        ("", false),
    ] {
        transcript.push_exec_output_record(text, stderr);
        transcript.rebuild_response();
    }
    assert_eq!(
        transcript.response_accumulator(),
        "\n# heading\n**literal**\n\n\nstderr: failure\nstderr: \n\n"
    );
    let rows: Vec<_> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(ToString::to_string)
        .collect();
    assert_eq!(
        rows,
        [
            "",
            "# heading",
            "**literal**",
            "",
            "",
            "stderr: failure",
            "stderr: ",
            ""
        ]
    );
}

#[test]
fn exec_output_rendering_mode_resets_between_turns() {
    for reset in [
        TranscriptWidget::finish_turn,
        TranscriptWidget::clear_current_turn,
        TranscriptWidget::clear_scrollable,
        |widget: &mut TranscriptWidget| widget.submit_prompt("next".to_owned()),
    ] {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("exec".to_owned());
        transcript.push_exec_output_record("**literal**", false);
        reset(&mut transcript);
        transcript.push_response("**markdown**");
        transcript.rebuild_response();
        assert_eq!(
            transcript
                .scrollable
                .visible_lines()
                .last()
                .unwrap()
                .to_string(),
            "markdown"
        );
    }
}

#[test]
fn reconcile_response_cases() {
    for (name, chunks, authoritative, expected) in [
        (
            "fills_dropped_suffix_without_touching_prior_turns",
            vec!["first turn\n", "second tur"],
            "second turn complete",
            "first turn\nsecond turn complete",
        ),
        (
            "keeps_complete_streamed_text",
            vec!["first turn\nsecond turn complete"],
            "second turn complete",
            "first turn\nsecond turn complete",
        ),
        (
            "appends_when_buffer_is_empty",
            vec![],
            "complete turn",
            "complete turn",
        ),
        (
            "ignores_empty_authoritative_text",
            vec!["streamed"],
            "",
            "streamed",
        ),
        (
            "handles_multibyte_char_boundaries",
            vec!["héllo wörld"],
            "wörld done",
            "héllo wörld done",
        ),
    ] {
        let mut transcript = TranscriptWidget::new();
        for chunk in chunks {
            transcript.push_response(chunk);
        }
        transcript.reconcile_response(authoritative);
        assert_eq!(transcript.response_accumulator(), expected, "{name}");
    }
}

#[test]
fn submit_prompt_cases() {
    for (name, prompt, expected, pinned, single) in [
        (
            "pins_turn_and_renders_markdown",
            "**bold** prompt",
            vec!["▍» bold prompt".to_string()],
            true,
            true,
        ),
        (
            "preserves_hard_line_breaks",
            "one\ntwo",
            vec!["▍» one".into(), "   two".into()],
            false,
            false,
        ),
        (
            "preserves_blank_lines",
            "one\n\ntwo",
            vec!["▍» one".into(), "   ".into(), "   two".into()],
            false,
            false,
        ),
        (
            "leading_newline_starts_on_first_rendered_line",
            "\none",
            vec!["▍» one".into()],
            false,
            false,
        ),
        (
            "renders_fenced_code_with_a_gutter",
            "```\nlet x = 1;\n\nlet y = 2;\n```",
            vec![
                "▍» │ let x = 1;".into(),
                "   │ ".into(),
                "   │ let y = 2;".into(),
            ],
            false,
            false,
        ),
        ("empty_shows_marker", "", vec!["▍» ".into()], false, true),
        (
            "whitespace_only_shows_marker",
            "   ",
            vec!["▍» ".into()],
            false,
            true,
        ),
    ] {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt(prompt.to_string());
        if pinned {
            assert!(transcript.has_current_turn(), "{name}");
        }
        let text = transcript_rows(&transcript);
        if single {
            assert_eq!(text.len(), 1, "{name}");
            assert_eq!(text[0], expected[0], "{name}");
        }
        assert_eq!(text, expected, "{name}");
    }
}

#[test]
fn clear_current_turn_cases() {
    for (name, check_separator, overflow) in [
        ("truncates_to_turn_start", false, false),
        ("removes_rule_separator", true, false),
        (
            "still_truncates_to_recorded_start_after_overflow",
            false,
            true,
        ),
    ] {
        let mut transcript = TranscriptWidget::new();
        if overflow {
            transcript.submit_prompt("first".to_string());
            transcript.push_response("first response");
            transcript.finish_turn();
            transcript.push_transcript_line("completed system note".to_string());
            transcript.submit_prompt("current".to_string());
            transcript.push_response("current response");
            LiveAreaWidget::finalize(&mut transcript, 80);
            let drained = transcript.take_overflow(5, 80, &input_ctx("", 0));
            assert!(!drained.is_empty(), "{name}");
        } else {
            transcript.push_transcript_line("prior".to_string());
            transcript.submit_prompt("hi".to_string());
            transcript.push_response("response");
        }
        transcript.clear_current_turn();
        assert!(!transcript.has_current_turn(), "{name}");
        let text = transcript_rows(&transcript);
        if overflow {
            assert!(!text.contains(&"▍» current".to_string()), "{name}");
            assert!(
                text.contains(&"completed system note".to_string()),
                "{name}: completed content before turn start must survive: {text:?}"
            );
        } else {
            assert_eq!(text, vec!["prior"], "{name}");
        }
        if check_separator {
            assert!(
                !text
                    .iter()
                    .any(|l| l.chars().all(|c| c == '─') && !l.is_empty()),
                "{name}"
            );
        }
    }
}

#[test]
fn finish_turn_keeps_tool_lines_in_transcript_between_prompt_and_response() {
    let mut transcript = TranscriptWidget::new();
    let mut reasoning = StreamingWidget::reasoning(5);

    transcript.submit_prompt("hi".to_string());
    reasoning.push_text("thinking\n");
    transcript.push_tool_line("Done");
    transcript.push_response("**answer**");
    transcript.finish_turn();

    assert!(!transcript.has_current_turn());
    let transcript_text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    // Tool line sits between the prompt and the response, in order.
    assert_eq!(transcript_text, vec!["▍» hi", "", "◇ Done", "", "answer"]);
    assert!(!transcript_text.contains(&"thinking".to_string()));

    let reasoning_text: Vec<String> = reasoning
        .rendered_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert_eq!(reasoning_text, vec!["thinking"]);
}

#[test]
fn tool_line_cases() {
    for (name, overflow, clamp) in [
        (
            "inserted_above_streaming_response_survives_rebuild",
            false,
            false,
        ),
        (
            "never_inserts_before_pinned_prompt_after_overflow",
            true,
            false,
        ),
        (
            "stays_below_prompt_when_response_marker_clamps_to_turn_start",
            false,
            true,
        ),
    ] {
        let mut transcript = TranscriptWidget::new();
        if overflow {
            transcript.push_transcript_line("prior".to_string());
        }
        transcript.submit_prompt("hi".to_string());
        let mut drained = Vec::new();
        if clamp {
            transcript.turn_start = Some(0);
            transcript.response_start = Some(0);
        } else {
            transcript.push_response(if overflow { "resp" } else { "streamed" });
            LiveAreaWidget::finalize(&mut transcript, 80);
        }
        if overflow {
            drained = transcript
                .take_overflow(1, 80, &input_ctx("", 0))
                .iter()
                .map(ToString::to_string)
                .collect();
            assert!(
                drained.contains(&"▍» hi".to_string()),
                "{name}: {drained:?}"
            );
        }
        transcript.push_tool_line("grep");
        if !overflow && !clamp {
            transcript.reconcile_response("streamed complete");
            transcript.finish_turn();
        }
        let text = transcript_rows(&transcript);
        if clamp {
            assert_eq!(
                text,
                vec!["▍» hi", "", "◇ grep"],
                "{name}: tool must not precede FIFO prompt"
            );
        } else if overflow {
            drained.extend(text);
            let prompt = drained.iter().position(|l| l == "▍» hi").unwrap();
            let tool = drained.iter().position(|l| l == "◇ grep").unwrap();
            let response = drained.iter().position(|l| l == "resp").unwrap();
            assert!(tool > prompt, "{name}: tool precedes prompt: {drained:?}");
            assert!(
                tool < response,
                "{name}: tool must precede streaming response: {drained:?}"
            );
        } else {
            assert!(text.contains(&"◇ grep".to_string()), "{name}: {text:?}");
            assert!(
                text.iter().any(|l| l.contains("streamed complete")),
                "{name}: {text:?}"
            );
            assert_eq!(text[0], "▍» hi", "{name}");
            assert_eq!(text[1], "", "{name}");
            assert_eq!(text[2], "◇ grep", "{name}");
        }
    }
}

#[test]
fn transcript_insertion_cases() {
    for (name, prior, active, single, compare_single, block, expected) in [
        (
            "line_inserted_before_pinned_turn",
            false,
            true,
            true,
            false,
            vec!["system note"],
            vec!["system note", "▍» hi"],
        ),
        (
            "block_no_active_turn_is_contiguous",
            false,
            false,
            false,
            false,
            vec!["line one", "line two", "line three"],
            vec!["line one", "line two", "line three"],
        ),
        (
            "block_no_active_turn_pads_once_before_block",
            true,
            false,
            false,
            false,
            vec!["line one", "line two"],
            vec!["prior", "", "", "line one", "line two"],
        ),
        (
            "block_inserted_before_pinned_turn",
            false,
            true,
            false,
            false,
            vec!["block one", "block two"],
            vec!["block one", "block two", "▍» hi"],
        ),
        (
            "block_inserted_before_pinned_turn_with_prior_content",
            true,
            true,
            false,
            false,
            vec!["block one", "block two"],
            vec![
                "prior",
                "────────────────────────────────────────",
                "block one",
                "block two",
                "",
                "▍» hi",
            ],
        ),
        (
            "block_single_line_matches_single_line_insertion",
            true,
            true,
            false,
            true,
            vec!["system note"],
            vec![],
        ),
    ] {
        let mut transcript = TranscriptWidget::new();
        if prior {
            transcript.push_transcript_line("prior".to_string());
        }
        if active {
            transcript.submit_prompt("hi".to_string());
            transcript.push_response("resp");
        }
        if single {
            transcript.push_transcript_line(block[0].to_string());
        } else {
            transcript.push_transcript_block(block.iter().map(|s| s.to_string()).collect());
        }
        let text = transcript_rows(&transcript);
        if single {
            assert_eq!(text[0], "system note", "{name}");
            assert!(text.contains(&"▍» hi".to_string()), "{name}");
        }
        if compare_single {
            let mut single = TranscriptWidget::new();
            single.push_transcript_line("prior".to_string());
            single.submit_prompt("hi".to_string());
            single.push_response("resp");
            single.push_transcript_line("system note".to_string());
            assert_eq!(text, transcript_rows(&single), "{name}");
        } else {
            assert_eq!(text, expected, "{name}");
        }
    }
}

#[test]
fn take_overflow_drains_wrapped_head_lines_unconditionally() {
    let mut transcript = TranscriptWidget::new();
    // A long prior line that wraps to many rows.
    transcript.push_transcript_line("abcdefghijklmnopqrstuvwxyz".to_string());
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("resp");
    LiveAreaWidget::finalize(&mut transcript, 10);

    // Width 10: the prior line wraps to 3 rows. With 1 available row,
    // the wrapped-aware overflow drain rolls through the head (long
    // prior, separator, prompt) until only one wrapped row remains: the
    // response tail.
    let overflow = transcript.take_overflow(1, 10, &input_ctx("", 0));
    let overflow_text: Vec<String> = overflow.iter().map(|l| l.to_string()).collect();
    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert_eq!(
        overflow_text,
        vec![
            "abcdefghijklmnopqrstuvwxyz".to_string(),
            motif::glint_rule(9).to_string(),
            "▍» hi".to_string(),
            "".to_string()
        ]
    );
    assert_eq!(text, vec!["resp"]);
}

#[test]
fn take_overflow_keeps_a_tall_prompt_intact_until_a_response_arrives() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("abcdefghijklmnopqrstuvwxyz".to_string());
    LiveAreaWidget::finalize(&mut transcript, 10);

    assert!(transcript
        .take_overflow(1, 10, &input_ctx("", 0))
        .is_empty());

    transcript.push_response("ready");
    LiveAreaWidget::finalize(&mut transcript, 10);
    let overflow = transcript.take_overflow(1, 10, &input_ctx("", 0));
    assert_eq!(overflow[0].to_string(), "▍» abcdefghijklmnopqrstuvwxyz");
}

#[test]
fn take_overflow_splits_a_tall_streaming_response_without_replaying_it() {
    let mut transcript = TranscriptWidget::new();
    transcript.push_response("abcdefghijklmnopqrstuvwxyz");
    LiveAreaWidget::finalize(&mut transcript, 10);

    let overflow = transcript.take_overflow(1, 10, &input_ctx("", 0));
    let text: String = overflow.iter().map(|line| line.to_string()).collect();
    assert_eq!(text, "abcdefghijklmnopqr");
    assert!(transcript
        .take_overflow(1, 10, &input_ctx("", 0))
        .is_empty());

    transcript.push_response("!");
    LiveAreaWidget::finalize(&mut transcript, 10);
    assert!(transcript
        .take_overflow(1, 10, &input_ctx("", 0))
        .is_empty());
}

#[test]
fn streaming_response_accumulates_across_frames() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());

    // Stream the response word-by-word, finalizing after each chunk the
    // way `compose` does every frame. Each chunk must append to the
    // previously-rendered text, not replace it.
    for word in ["hello", " ", "world", " ", "again"] {
        transcript.push_response(word);
        LiveAreaWidget::finalize(&mut transcript, 80);
    }

    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert!(
        text.iter().any(|l| l.contains("hello world again")),
        "streamed words must accumulate into one response line: {text:?}"
    );
}

#[test]
fn streaming_response_does_not_reemit_drained_lines() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());

    // A tall streamed response. List items render as distinct logical
    // lines, so re-emission into overflow is observable.
    transcript.push_response("- one\n- two\n- three\n- four");
    LiveAreaWidget::finalize(&mut transcript, 80);
    let first: Vec<String> = transcript
        .take_overflow(1, 80, &input_ctx("", 0))
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert!(!first.is_empty());

    // Stream another chunk. The rebuild must append to the retained tail
    // and skip the lines already committed to scrollback.
    transcript.push_response("\n- five");
    LiveAreaWidget::finalize(&mut transcript, 80);
    let second: Vec<String> = transcript
        .take_overflow(1, 80, &input_ctx("", 0))
        .iter()
        .map(|l| l.to_string())
        .collect();

    for line in &first {
        assert!(
            !second.contains(line),
            "line committed to scrollback was emitted again: {line:?}\nfirst={first:?}\nsecond={second:?}"
        );
    }

    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert!(
        text.iter().any(|l| l.contains("five")),
        "the newly streamed chunk must stay visible: {text:?}"
    );
}

#[test]
fn finalize_rebuilds_dirty_response_before_measuring() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("short");
    // Reconcile to a much longer response, leaving the region dirty.
    transcript.reconcile_response("a much longer response body that wraps");

    // Finalize rebuilds the dirty response into the FIFO before
    // measurement/overflow.
    LiveAreaWidget::finalize(&mut transcript, 10);
    let overflow = transcript.take_overflow(2, 10, &input_ctx("", 0));
    let text = overflow
        .iter()
        .chain(transcript.scrollable.visible_lines())
        .map(|line| line.to_string())
        .collect::<Vec<_>>()
        .join(" ");
    assert!(
        text.contains("longer response"),
        "dirty response must be rebuilt before overflow split: {text:?}"
    );
}

#[test]
fn reconcile_response_after_tool_cases() {
    for (name, before, streamed, after, commit) in [
        (
            "preserves_unstreamed_response",
            "Let me read the three docs.",
            "",
            "Do X first, then Y.",
            true,
        ),
        (
            "preserves_complete_stream",
            "Let me read the three docs.",
            "Do X first, then Y.",
            "Do X first, then Y.",
            true,
        ),
        (
            "completes_partial_stream",
            "Let me read the three docs.",
            "Do X fi",
            "Do X first, then Y.",
            true,
        ),
        ("preserves_multibyte_stream", "ab", "é", "é done", false),
    ] {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("prompt".to_string());
        transcript.push_response(before);
        if commit {
            transcript.reconcile_response(before);
        }
        transcript.push_tool_output_chunk("id1", "Bash", "out");
        if commit {
            transcript.commit_tool_result("id1", "Bash");
        }
        if !streamed.is_empty() {
            transcript.push_response(streamed);
        }
        transcript.reconcile_response(after);
        assert_eq!(transcript.response_accumulator(), after, "{name}");
        if commit {
            transcript.finish_turn();
            let text = transcript_rows(&transcript).join("\n");
            assert_eq!(text.matches(before).count(), 1, "{name}: {text}");
            assert_eq!(text.matches(after).count(), 1, "{name}: {text}");
            let tool = text
                .find("◇ Bash")
                .unwrap_or_else(|| panic!("{name}: missing tool: {text}"));
            assert!(text.find(before).unwrap() < tool, "{name}: {text}");
            assert!(tool < text.find(after).unwrap(), "{name}: {text}");
        }
    }
}

#[test]
fn committed_stream_tail_indents_wrapped_body_rows_and_title_starts_at_column_zero() {
    let mut transcript = TranscriptWidget::new();
    transcript.last_width = 11;

    let mut tool = StreamingWidget::tool(10).with_title("TITLE");
    tool.push_text("abcdefghijklmnopqrstuvwxyz\n");
    transcript.commit_tool_stream_block(tool);

    let rows = transcript_rows(&transcript);
    assert_eq!(rows[0].trim_end(), "◇ TITLE", "{rows:?}");
    assert_eq!(rows[1].trim_end(), "    abcdef", "{rows:?}");
    assert_eq!(rows[2].trim_end(), "    ghijkl", "{rows:?}");
    assert_eq!(rows[3].trim_end(), "    mnopqr", "{rows:?}");
    assert_eq!(rows[4].trim_end(), "    stuvwx", "{rows:?}");
    assert_eq!(rows[5].trim_end(), "    yz", "{rows:?}");
}

#[test]
fn committed_empty_tool_stream_keeps_call_title() {
    let mut transcript = TranscriptWidget::new();
    transcript.last_width = 20;

    let tool = StreamingWidget::tool(10).with_title("grep foo");
    transcript.commit_tool_stream_block(tool);

    let rows = transcript_rows(&transcript);
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].trim_end(), "◇ grep foo", "{rows:?}");
}

// Kept separate from reasoning_commit_cases: this exercises live height,
// buffer rendering, and title_line exposure before committing an empty body.
#[test]
fn empty_reasoning_stats_title_renders_live_and_exposes_title() {
    let ctx = input_ctx("", 0);
    let mut reasoning = StreamingWidget::reasoning(5);
    reasoning.set_title("turn 1 stats");

    assert!(reasoning.is_empty());
    assert_eq!(reasoning.min_height(20, &ctx), 1);
    assert_eq!(reasoning.desired_height(20, &ctx), 1);
    assert_eq!(reasoning.max_height(20, &ctx), 1);

    let area = Rect::new(0, 0, 20, 1);
    let mut buf = Buffer::empty(area);
    reasoning.render(area, &mut buf, &ctx);

    let rows = rendered_rows(&buf, 20, 1);
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].trim_end(), "◈ turn 1 stats", "{rows:?}");

    let title = reasoning.title_line().expect("title should be exposed");
    let rows = full_rendered_rows(&[title], 20);
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].trim_end(), "◈ turn 1 stats", "{rows:?}");

    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("answer");
    transcript.finish_turn();
    transcript.commit_reasoning_title(reasoning);

    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert_eq!(
        text,
        vec![
            "▍» hi".to_string(),
            "".to_string(),
            "answer".to_string(),
            "".to_string(),
            "◈ turn 1 stats".to_string(),
        ]
    );
}

#[test]
fn transcript_tool_desired_height_caps_at_stream_max_rows() {
    let ctx = input_ctx("", 0);
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("answer");
    for i in 0..8 {
        transcript.push_tool_output_chunk("b1", "bash", &format!("tool {i}\n"));
    }

    let cols = 40;
    LiveAreaWidget::finalize(&mut transcript, cols);

    // The tool stream has 8 lines pushed but its body is capped at
    // STREAM_MAX_ROWS (5). With the title "◆ bash", desired height is
    // 1 (title) + 5 (body cap) = 6.
    let tool_rows = transcript.tools_desired_height(cols - 1, &ctx);
    assert_eq!(tool_rows, 6);
}

#[test]
fn transcript_render_orders_fifo_then_live_tools() {
    let ctx = input_ctx("", 0);
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.commit_tool_result("g1", "grep");
    transcript.commit_tool_result("r1", "read");
    transcript.push_response("answer");
    transcript.push_tool_output_chunk("b1", "bash one", "");
    transcript.push_tool_output_chunk("b2", "bash two", "");

    let render = |transcript: &mut TranscriptWidget, cols, height| {
        LiveAreaWidget::finalize(transcript, cols);
        let area = Rect::new(0, 0, cols, height);
        let mut buf = Buffer::empty(area);
        LiveAreaWidget::render(transcript, area, &mut buf, &ctx);
        rendered_rows(&buf, cols, height)
            .into_iter()
            .map(|row| row.strip_prefix(' ').unwrap_or(&row).trim_end().to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        render(&mut transcript, 40, 10),
        vec![
            "▍» hi",
            "",
            "◇ grep",
            "◇ read",
            "",
            "answer",
            "",
            "◆ bash one",
            "",
            "◆ bash two",
        ]
    );

    transcript.reconcile_tool_result("b1", "bash one", "stdout line\n");
    let expected = vec![
        "▍» hi",
        "",
        "◇ grep",
        "◇ read",
        "",
        "answer",
        "",
        "◇ bash one",
        "    stdout line",
        "",
        "◆ bash two",
    ];
    assert_eq!(render(&mut transcript, 40, 11), expected);

    LiveAreaWidget::finalize(&mut transcript, 24);
    let mut combined: Vec<String> = transcript
        .take_overflow(6, 24, &ctx)
        .iter()
        .map(ToString::to_string)
        .collect();
    assert!(!combined.is_empty());
    let drained = combined.len();
    combined.extend(render(
        &mut transcript,
        24,
        (expected.len() - drained) as u16,
    ));
    let resized = combined.clone();
    let expected_live = expected.clone();
    assert_eq!(
        render(&mut transcript, 40, (expected.len() - drained) as u16),
        expected[drained..],
        "restoring width must not replay drained gaps"
    );
    let fifo = transcript_rows(&transcript);
    transcript.clear_tool_output();
    assert_eq!(render(&mut transcript, 40, fifo.len() as u16), fifo);
    transcript.push_tool_output_chunk("b2", "bash two", "");

    transcript.reconcile_tool_calls(&["bash one".into(), "bash two".into()]);
    transcript.finish_turn();
    let mut reasoning = StreamingWidget::reasoning(TranscriptWidget::STREAM_MAX_ROWS);
    reasoning.set_title("turn 1 stats");
    transcript.commit_reasoning_title(reasoning);
    let mut finished = combined[..drained].to_vec();
    finished.extend(transcript_rows(&transcript));
    let mut expected = expected.into_iter().map(String::from).collect::<Vec<_>>();
    *expected.last_mut().unwrap() = "◇ bash two".into();
    expected.extend(["".into(), "◈ turn 1 stats".into()]);
    assert_eq!(finished, expected);
    assert_eq!(
        resized, expected_live,
        "resize must preserve every row exactly once"
    );

    // A completed tool creates a new boundary even after the prompt's gap
    // has reached scrollback. Only response content participates in replay.
    let mut streaming = TranscriptWidget::new();
    streaming.submit_prompt("hi".into());
    streaming.push_tool_output_chunk("silent", "bash", "");
    for chunk in ["alpha  \n", "beta  \n", "gamma"] {
        streaming.push_response(chunk);
    }
    LiveAreaWidget::finalize(&mut streaming, 40);
    let mut history: Vec<String> = streaming
        .take_overflow(4, 40, &ctx)
        .iter()
        .map(ToString::to_string)
        .collect();
    assert_eq!(history, ["▍» hi", ""]);
    streaming.reconcile_tool_result("silent", "bash", "one\n");
    let retained = ["◇ bash", "    one", "", "alpha", "beta", "gamma"];
    assert_eq!(render(&mut streaming, 40, 6), retained);
    assert_eq!(render(&mut streaming, 20, 6), retained);
    assert_eq!(render(&mut streaming, 40, 6), retained);
    let mut combined = history.clone();
    combined.extend(render(&mut streaming, 40, 6));
    assert_eq!(
        combined,
        ["▍» hi", "", "◇ bash", "    one", "", "alpha", "beta", "gamma"]
    );

    history.extend(
        streaming
            .take_overflow(2, 40, &ctx)
            .iter()
            .map(ToString::to_string),
    );
    assert_eq!(render(&mut streaming, 20, 2), ["beta", "gamma"]);
    assert_eq!(render(&mut streaming, 40, 2), ["beta", "gamma"]);
    // A non-live completion seals the remaining prose before its own block.
    streaming.reconcile_tool_result("last", "read", "done\n");
    streaming.finish_turn();
    let tail = ["beta", "gamma", "", "◇ read", "    done"];
    assert_eq!(render(&mut streaming, 40, 5), tail);
    history.extend(
        streaming
            .take_overflow(1, 40, &ctx)
            .iter()
            .map(ToString::to_string),
    );
    history.extend(render(&mut streaming, 40, 1));
    assert_eq!(
        history,
        [
            "▍» hi", "", "◇ bash", "    one", "", "alpha", "beta", "gamma", "", "◇ read",
            "    done"
        ]
    );
    assert_eq!(streaming.desired_height(40, &ctx), 1);
    assert!(streaming.take_overflow(1, 40, &ctx).is_empty());
    assert_eq!(render(&mut streaming, 40, 1), ["    done"]);

    for (output, blank) in [("one\n\n", true), ("one\n   ", true), ("one\n", false)] {
        let mut live = TranscriptWidget::new();
        live.push_tool_output_chunk("a", "first", output);
        live.push_tool_output_chunk("b", "second", "");
        LiveAreaWidget::finalize(&mut live, 40);
        let content = live.tools_desired_height(39, &ctx);
        let desired = content + u16::from(!blank);
        assert_eq!(live.desired_height(40, &ctx), desired, "{output:?}");
        let rows = render(&mut live, 40, desired);
        assert_eq!(rows.last().unwrap(), "◆ second");
        assert_eq!(rows.iter().filter(|row| row.is_empty()).count(), 1);
        assert!(live.take_overflow(desired, 40, &ctx).is_empty());
    }

    let mut live = TranscriptWidget::new();
    live.submit_prompt("hi".into());
    live.push_tool_output_chunk("a", "first", "one\n\n");
    live.push_tool_output_chunk("b", "second", "");
    assert_eq!(
        render(&mut live, 40, 6),
        ["▍» hi", "", "◆ first", "    one", "", "◆ second"]
    );
    assert_eq!(live.desired_height(40, &ctx), 6);
    assert!(live.take_overflow(6, 40, &ctx).is_empty());

    // Between live calls, the displayed tail determines the gap.
    for cols in [12, 40, 12] {
        let mut live = TranscriptWidget::new();
        live.push_tool_output_chunk("a", "first", "abc                    ");
        live.push_tool_output_chunk("b", "second", "");
        LiveAreaWidget::finalize(&mut live, cols);
        let content = live.tools_desired_height(cols - 1, &ctx);
        let tail_blank = cols == 12;
        assert_eq!(
            live.desired_height(cols, &ctx),
            content + u16::from(!tail_blank)
        );
        let rows = render(&mut live, cols, content + u16::from(!tail_blank));
        assert_eq!(rows.last().unwrap(), "◆ second");
    }
}

// ── embedded live tool slot ─────────────────────────────────

#[test]
fn same_name_tools_keep_identity_and_live_completed_styles_across_resize() {
    use crate::tui::theme::DEFAULT_THEME;
    use ratatui::style::Modifier;

    let ctx = input_ctx("", 0);
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".into());
    let calls = ["Bash(command=one)", "Bash(command=two)"];
    for _ in 0..2 {
        transcript.push_tool_output_chunk("c1", calls[0], "");
        transcript.push_tool_output_chunk("c2", calls[1], "");
    }
    transcript.push_tool_output_chunk("c1", calls[0], "output\n");

    for completed in [false, true] {
        if completed {
            transcript.reconcile_tool_result("c1", calls[0], "output\n");
        }
        for width in [60, 28] {
            LiveAreaWidget::finalize(&mut transcript, width);
            let area = Rect::new(0, 0, width, 12);
            let mut buf = Buffer::empty(area);
            transcript.render(area, &mut buf, &ctx);
            let rows = rendered_rows(&buf, width, 12);
            for (index, title) in calls.iter().enumerate() {
                let done = completed && index == 0;
                let glyph = if done { "◇" } else { "◆" };
                let row = rows.iter().position(|row| row.contains(title)).unwrap();
                assert!(rows[row].contains(glyph), "{rows:?}");
                assert_eq!(rows.iter().filter(|row| row.contains(title)).count(), 1);
                let glyph_x = rows[row]
                    .chars()
                    .position(|c| c.to_string() == glyph)
                    .unwrap() as u16;
                assert_eq!(
                    buf[(glyph_x, row as u16)].fg,
                    if done {
                        DEFAULT_THEME.subtle
                    } else {
                        DEFAULT_THEME.chrome
                    }
                );
                for x in glyph_x + 2..glyph_x + 2 + title.len() as u16 {
                    let cell = &buf[(x, row as u16)];
                    assert_eq!(
                        cell.fg,
                        if done {
                            DEFAULT_THEME.subtle
                        } else {
                            DEFAULT_THEME.text
                        }
                    );
                    assert_eq!(cell.modifier.contains(Modifier::ITALIC), done);
                    assert!(!cell.modifier.contains(Modifier::BOLD));
                }
            }
        }
    }

    transcript.reconcile_tool_result("c2", calls[1], "");
    for _ in 0..2 {
        for (id, title) in [("c1", calls[0]), ("c2", calls[1])] {
            transcript.push_tool_output_chunk(id, title, "late");
            transcript.reconcile_tool_result(id, title, "duplicate");
        }
    }
    transcript.reconcile_tool_calls(&calls.map(String::from));
    transcript.finish_turn();
    assert!(transcript.tools.is_empty());
    assert_eq!(
        transcript_rows(&transcript),
        vec![
            "▍» hi",
            "",
            "◇ Bash(command=one)",
            "    output",
            "",
            "◇ Bash(command=two)"
        ]
    );
    for line in transcript.scrollable.visible_lines() {
        if line.to_string().starts_with("◇ ") {
            assert_eq!(line.spans[0].style.fg, Some(DEFAULT_THEME.subtle));
            assert_eq!(line.spans[1].style.fg, Some(DEFAULT_THEME.subtle));
            assert!(line.spans[1].style.add_modifier.contains(Modifier::ITALIC));
        }
    }
}

#[test]
fn tool_slot_cases() {
    for (name, chunks, trim, clear, expected) in [
        (
            "buffers_completed_lines_and_trailing_partial",
            vec!["first\nsecond".to_string()],
            None,
            false,
            vec!["first", "second"],
        ),
        (
            "trims_head_to_visible_height",
            (0..8).map(|i| format!("line {i}\n")).collect(),
            Some(3),
            false,
            vec!["line 5", "line 6", "line 7"],
        ),
        (
            "clear_resets_tail",
            vec!["one\ntwo\nthree\n".to_string()],
            Some(1),
            true,
            vec!["fresh"],
        ),
        (
            "strips_ansi_escape_sequences",
            vec!["\u{1b}[31mred\u{1b}[0m normal\n".to_string()],
            None,
            false,
            vec!["red normal"],
        ),
    ] {
        let mut live = StreamingWidget::tool(5);
        for chunk in chunks {
            live.push_text(&chunk);
        }
        if let Some(rows) = trim {
            if !clear {
                assert_eq!(live.desired_rows(80), 8, "{name}");
            }
            live.trim_to(rows, 80);
            assert_eq!(live.desired_rows(80), rows, "{name}");
        }
        if clear {
            live.clear();
            assert!(live.is_empty(), "{name}");
            assert_eq!(live.desired_rows(80), 0, "{name}");
            live.push_text("fresh\n");
            assert_eq!(live.desired_rows(80), 1, "{name}");
        }
        let lines: Vec<String> = live
            .rendered_lines()
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(lines, expected, "{name}");
    }
}

#[test]
fn authoritative_tool_result_replaces_missing_partial_or_complete_chunks_once() {
    let output = "zero\none\ntwo\nthree\nfour\nfive\nsix";
    // Missing live state and replacement of a trimmed, incorrect partial are
    // distinct boundaries; complete/stale histories use the same replacement path.
    for (name, history) in [
        ("missing", None),
        ("trimmed_incorrect_partial", Some("zero\ntw stale")),
    ] {
        let mut transcript = TranscriptWidget::new();
        transcript.push_response("before");
        if let Some(history) = history {
            transcript.push_tool_output_chunk("c1", "Bash(run)", history);
            transcript.tools.get_mut("c1").unwrap().trim_to(1, 80);
        }
        transcript.reconcile_tool_result("c1", "Bash(run)", output);
        transcript.reconcile_tool_result("c1", "Bash(run)", "duplicate");
        transcript.push_tool_output_chunk("c1", "Bash(run)", "late chunk");
        assert!(transcript.apply_task_event(
            &CorrId::new().with_task("1.abcd").with_launch("c1"),
            &EventContext {
                task_kind: Some("Scout".into()),
                ..Default::default()
            },
            &EventKind::StreamChunk {
                text: "late".into()
            },
        ));
        assert!(transcript.tools.is_empty());
        assert!(transcript.tool_calls_by_id.is_empty());
        transcript.reconcile_tool_calls(&["Bash(run)".into()]);
        transcript.push_response("after");
        transcript.finish_turn();
        let lines: Vec<String> = transcript_rows(&transcript);
        assert_eq!(
            lines,
            vec![
                "before",
                "",
                "◇ Bash(run)",
                "    two",
                "    three",
                "    four",
                "    five",
                "    six",
                "",
                "after"
            ],
            "{name}: history: {history:?}"
        );
    }
}

#[test]
fn empty_authoritative_tool_result_preserves_chunk_history() {
    let mut transcript = TranscriptWidget::new();
    transcript.push_tool_output_chunk("c1", "Bash(run)", "retained partial");
    transcript.reconcile_tool_result("c1", "Bash(run)", "");
    transcript.reconcile_tool_result("c2", "Read(file)", "");
    let lines: Vec<String> = transcript_rows(&transcript);
    assert_eq!(
        lines,
        vec!["◇ Bash(run)", "    retained partial", "", "◇ Read(file)"]
    );
}

#[test]
fn autonomous_tool_commit_preserves_response_order_and_later_turn_boundary() {
    let mut transcript = TranscriptWidget::new();
    transcript.push_response("before");
    transcript.push_tool_output_chunk("c1", "Bash(run)", "output");
    transcript.commit_tool_result("c1", "Bash(run)");
    transcript.push_response("after");
    assert!(!transcript.has_current_turn());
    assert!(transcript.tools.is_empty());
    transcript.finish_turn();

    let lines: Vec<String> = transcript_rows(&transcript);
    assert_eq!(
        lines,
        vec!["before", "", "◇ Bash(run)", "    output", "", "after"]
    );
    transcript.submit_prompt("later correction".into());
    transcript.clear_current_turn();
    assert_eq!(transcript_rows(&transcript), lines);
}

#[test]
fn autonomous_pending_tools_reconcile_without_prompt() {
    let mut transcript = TranscriptWidget::new();
    transcript.push_tool_output_chunk("c1", "Bash(run)", "retained output");
    transcript.reconcile_tool_calls(&["Bash(run)".into(), "Read(file)".into()]);
    assert!(!transcript.has_current_turn());
    transcript.finish_turn();
    let lines: Vec<String> = transcript_rows(&transcript);
    assert_eq!(
        lines,
        vec!["◇ Bash(run)", "    retained output", "", "◇ Read(file)"]
    );
    assert!(transcript.tools.is_empty());
}

#[test]
fn stream_commit_tail_cases() {
    for (name, short_display, completions) in [
        ("title_plus_five_row_tail_exactly_once", false, 2),
        ("retained_five_row_tail_after_short_display", true, 1),
    ] {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        transcript.push_response("answer");
        transcript.reconcile_tool_calls(&["Bash(command=\"run\")".to_string()]);
        for i in 0..8 {
            transcript.push_tool_output_chunk(
                "c1",
                "Bash(command=\"run\")",
                &format!("line {i}\n"),
            );
        }
        if short_display {
            let stream = transcript.tools.get_mut("c1").unwrap();
            let area = Rect::new(0, 0, 40, 3);
            let mut buf = Buffer::empty(area);
            LiveAreaWidget::render(stream, area, &mut buf, &input_ctx("", 0));
        }
        for _ in 0..completions {
            transcript.commit_tool_result("c1", "Bash(command=\"run\")");
        }
        transcript.finish_turn();
        let text = transcript_rows(&transcript);
        assert_eq!(
            text.iter()
                .filter(|l| *l == "◇ Bash(command=\"run\")")
                .count(),
            1,
            "{name}: exactly one title: {text:?}"
        );
        let title = text
            .iter()
            .position(|l| l == "◇ Bash(command=\"run\")")
            .unwrap();
        let answer = text.iter().position(|l| l == "answer").unwrap();
        assert_eq!(text[0], "▍» hi", "{name}");
        assert!(
            answer < title,
            "{name}: sealed response precedes tool: {text:?}"
        );
        assert_eq!(text[title + 1], "    line 3", "{name}");
        assert!(text.contains(&"    line 7".to_string()), "{name}: {text:?}");
        assert!(text.contains(&"    line 3".to_string()), "{name}: {text:?}");
        assert!(
            !text.contains(&"    line 0".to_string()),
            "{name}: {text:?}"
        );
        if short_display {
            assert!(
                !text.contains(&"    line 2".to_string()),
                "{name}: {text:?}"
            );
        }
    }
}

#[test]
fn dropped_tool_result_is_reconciled_at_finish_turn() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("answer");
    let calls = vec!["Bash(command=\"run\")".to_string()];
    transcript.reconcile_tool_calls(&calls);
    for i in 0..8 {
        transcript.push_tool_output_chunk("c1", "Bash(command=\"run\")", &format!("line {i}\n"));
    }

    // No ToolResult event: the safety net in `finish_turn` must commit
    // the stream rather than silently dropping the call.
    transcript.finish_turn();

    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert_eq!(
        text.iter()
            .filter(|l| *l == "◇ Bash(command=\"run\")")
            .count(),
        1,
        "{text:?}"
    );
    let title = text
        .iter()
        .position(|l| l == "◇ Bash(command=\"run\")")
        .unwrap();
    assert_eq!(text[title + 1], "    line 3");
    assert!(text.contains(&"    line 7".to_string()), "{text:?}");
    assert!(!text.contains(&"    line 0".to_string()), "{text:?}");
}

#[test]
fn turn_complete_after_commit_does_not_duplicate_tool() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("answer");

    // ToolResult arrives before the TurnComplete that seeds the list.
    transcript.commit_tool_result("g1", "Grep(pattern=\"fn main\")");
    let calls = vec!["Grep(pattern=\"fn main\")".to_string()];
    transcript.reconcile_tool_calls(&calls);
    transcript.finish_turn();

    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert_eq!(
        text.iter()
            .filter(|l| *l == "◇ Grep(pattern=\"fn main\")")
            .count(),
        1,
        "{text:?}"
    );
}

#[test]
fn later_turn_complete_merges_pending_calls() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("answer");

    let first = vec![
        "Grep(pattern=\"fn main\")".to_string(),
        "Bash(command=\"one\")".to_string(),
    ];
    transcript.reconcile_tool_calls(&first);
    transcript.commit_tool_result("g1", "Grep(pattern=\"fn main\")");

    // A later agent-loop iteration must not wipe the still-uncommitted
    // Bash call from the first iteration.
    let second = vec!["Glob(pattern=\"*.rs\")".to_string()];
    transcript.reconcile_tool_calls(&second);
    transcript.finish_turn();

    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert_eq!(
        text.iter()
            .filter(|l| *l == "◇ Grep(pattern=\"fn main\")")
            .count(),
        1,
        "{text:?}"
    );
    assert_eq!(
        text.iter()
            .filter(|l| *l == "◇ Bash(command=\"one\")")
            .count(),
        1,
        "{text:?}"
    );
    assert_eq!(
        text.iter()
            .filter(|l| *l == "◇ Glob(pattern=\"*.rs\")")
            .count(),
        1,
        "{text:?}"
    );
}

#[test]
fn reasoning_commit_cases() {
    for (name, bodies, short_display, commit, inspect_live) in [
        (
            "title_commits_after_response",
            vec![
                vec!["thinking\n".to_string()],
                (0..8).map(|i| format!("thinking {i}\n")).collect(),
            ],
            false,
            true,
            false,
        ),
        (
            "commit_is_title_only_after_short_display",
            vec![(0..8).map(|i| format!("thinking {i}\n")).collect()],
            true,
            true,
            false,
        ),
        (
            "empty_reasoning_commits_no_title",
            vec![vec![]],
            false,
            false,
            false,
        ),
        (
            "body_stays_out_of_fifo_after_commit",
            vec![vec!["thinking\n".to_string()]],
            false,
            true,
            true,
        ),
    ] {
        for body in bodies {
            let (mut transcript, mut reasoning) = reasoning_turn(&body);
            if short_display {
                let area = Rect::new(0, 0, 40, 3);
                let mut buf = Buffer::empty(area);
                LiveAreaWidget::render(&mut reasoning, area, &mut buf, &input_ctx("", 0));
            }
            if inspect_live {
                LiveAreaWidget::finalize(&mut transcript, 80);
                let text = transcript_rows(&transcript);
                assert!(
                    !text.iter().any(|l| l.contains("thinking")),
                    "{name}: {text:?}"
                );
                assert!(
                    !text.iter().any(|l| l.contains("turn 1 stats")),
                    "{name}: {text:?}"
                );
                let live: Vec<String> = reasoning
                    .rendered_lines()
                    .iter()
                    .map(ToString::to_string)
                    .collect();
                assert_eq!(live, vec!["thinking"], "{name}");
            }
            transcript.finish_turn();
            if commit {
                transcript.commit_reasoning_title(reasoning);
            }
            let text = transcript_rows(&transcript);
            if !commit {
                assert_eq!(text, vec!["▍» hi", "", "answer"], "{name}");
                assert!(
                    !text.iter().any(|l| l.contains(glyph::REASONING)),
                    "{name}: empty reasoning must not commit a header: {text:?}"
                );
                continue;
            }
            assert_eq!(
                text,
                vec!["▍» hi", "", "answer", "", "◈ turn 1 stats"],
                "{name}"
            );
            assert_eq!(
                text.iter().filter(|l| *l == "◈ turn 1 stats").count(),
                1,
                "{name}: exactly one header: {text:?}"
            );
        }
    }
}

// Kept separate: the tool event arrives before the answer, unlike the
// prompt/answer setup used by reasoning_commit_cases.
#[test]
fn finish_turn_orders_prompt_tools_response_reasoning_title() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    let mut reasoning = StreamingWidget::reasoning(TranscriptWidget::STREAM_MAX_ROWS);
    reasoning.set_title("turn 1 stats");
    reasoning.push_text("thinking\n");
    reasoning.flush();
    transcript.commit_tool_result("g1", "grep");
    transcript.commit_tool_result("r1", "read");
    transcript.push_response("answer");
    transcript.reconcile_tool_result("b1", "bash", "output\n");
    transcript.finish_turn();
    transcript.commit_reasoning_title(reasoning);

    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert_eq!(
        text,
        vec![
            "▍» hi".to_string(),
            "".to_string(),
            "◇ grep".to_string(),
            "◇ read".to_string(),
            "".to_string(),
            "answer".to_string(),
            "".to_string(),
            "◇ bash".to_string(),
            "    output".to_string(),
            "".to_string(),
            "◈ turn 1 stats".to_string(),
        ]
    );
}

#[test]
fn all_tools_commit_uniformly_including_read_and_edit() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("answer");
    let calls = vec![
        "Grep(pattern=\"fn main\")".to_string(),
        "Read(file_path=\"x\")".to_string(),
        "Edit(file_path=\"y\")".to_string(),
    ];
    transcript.reconcile_tool_calls(&calls);
    transcript.commit_tool_result("g1", "Grep(pattern=\"fn main\")");
    transcript.finish_turn();

    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert_eq!(
        text.iter()
            .filter(|l| *l == "◇ Grep(pattern=\"fn main\")")
            .count(),
        1,
        "{text:?}"
    );
    // Read is no longer filtered — all tools participate uniformly.
    assert_eq!(
        text.iter()
            .filter(|l| *l == "◇ Read(file_path=\"x\")")
            .count(),
        1,
        "Read must now appear in the transcript: {text:?}"
    );
    assert_eq!(
        text.iter()
            .filter(|l| *l == "◇ Edit(file_path=\"y\")")
            .count(),
        1,
        "Edit must now appear in the transcript: {text:?}"
    );
}

#[test]
fn non_streaming_tool_seals_accumulated_text_before_inserting_block() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("pre-tool text");
    // Non-streaming: commit_tool_result with no prior chunk.
    transcript.commit_tool_result("r1", "Read(file_path=\"x\")");
    transcript.push_response("post-tool text");
    let calls = vec!["Read(file_path=\"x\")".to_string()];
    transcript.reconcile_tool_calls(&calls);
    transcript.finish_turn();

    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    let pre = text.iter().position(|l| l.contains("pre-tool")).unwrap();
    let read = text
        .iter()
        .position(|l| l == "◇ Read(file_path=\"x\")")
        .unwrap();
    let post = text.iter().position(|l| l.contains("post-tool")).unwrap();
    assert!(
        pre < read && read < post,
        "pre-tool text must appear before the ◇ Read block: {text:?}"
    );
}

#[test]
fn silent_live_tool_renders_in_one_row_with_empty_fifo() {
    let ctx = input_ctx("", 0);
    let mut transcript = TranscriptWidget::new();
    transcript.push_tool_output_chunk("t1", "Bash(command=\"one\")", "");

    let area = Rect::new(0, 0, 40, 1);
    assert!(LiveAreaWidget::take_overflow(&mut transcript, 1, 40, &ctx).is_empty());

    let mut buf = Buffer::empty(area);
    LiveAreaWidget::render(&mut transcript, area, &mut buf, &ctx);
    let rows = rendered_rows(&buf, 40, 1);
    assert_eq!(rows[0].trim(), "◆ Bash(command=\"one\")");
}

#[test]
fn multi_tool_render_clamped_to_area_keeps_fifo_row() {
    let ctx = input_ctx("", 0);
    let calls = ["Bash(command=\"one\")", "Bash(command=\"two\")"];
    for cols in [40, 16] {
        // Each viewport starts fresh because rendering trims the live body tail.
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        transcript.push_tool_output_chunk("t1", calls[0], "");
        transcript.push_tool_output_chunk("t2", calls[1], "");
        for i in 0..5 {
            transcript.push_tool_output_chunk("t1", calls[0], &format!("one {i}\n"));
        }
        LiveAreaWidget::finalize(&mut transcript, cols);

        let area = Rect::new(0, 0, cols, 7);
        let mut buf = Buffer::empty(area);
        LiveAreaWidget::render(&mut transcript, area, &mut buf, &ctx);
        let visible = rendered_rows(&buf, cols, 7);
        assert_eq!(
            visible.iter().filter(|row| row.contains("▍» hi")).count(),
            1,
            "prompt must survive once: {visible:?}"
        );
        // Joining rows checks the complete titles even when they wrap.
        let text: String = visible
            .iter()
            .flat_map(|row| row.chars().filter(|c| !c.is_whitespace()))
            .collect();
        for title in calls {
            assert_eq!(text.matches(&format!("◆{title}")).count(), 1, "{visible:?}");
            if cols == 40 {
                assert_eq!(visible.iter().filter(|row| row.contains(title)).count(), 1);
            } else {
                assert!(
                    !visible.iter().any(|row| row.contains(title)),
                    "{visible:?}"
                );
            }
        }
        if cols == 40 {
            assert!(
                visible.iter().any(|row| row.contains("one 4")),
                "{visible:?}"
            );
            assert!(
                !visible.iter().any(|row| row.contains("one 0")),
                "{visible:?}"
            );
        }

        // Measuring other widths must not re-anchor or trim the live stream.
        let before = transcript.tools["t1"].rendered_lines();
        let desired = transcript.desired_height(cols, &ctx);
        let _ = transcript.desired_height(9, &ctx);
        assert_eq!(transcript.desired_height(cols, &ctx), desired);
        assert_eq!(transcript.tools["t1"].rendered_lines(), before);

        // Even with only six rows, the sole FIFO prompt must not be drained.
        let overflow = transcript.take_overflow(6, cols, &ctx);
        let overflow_texts: Vec<String> = overflow.iter().map(|l| l.to_string()).collect();
        assert!(
            overflow_texts.is_empty(),
            "only FIFO line (prompt) must not be drained: {overflow_texts:?}"
        );
    }

    for height in [3, 4, 5] {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".into());
        transcript.push_tool_output_chunk("a", "first", "body\n\n");
        transcript.push_tool_output_chunk("b", "second", "");
        LiveAreaWidget::finalize(&mut transcript, 40);
        assert!(transcript.take_overflow(height, 40, &ctx).is_empty());
        let area = Rect::new(0, 0, 40, height);
        let mut buf = Buffer::empty(area);
        LiveAreaWidget::render(&mut transcript, area, &mut buf, &ctx);
        let rows = rendered_rows(&buf, 40, height);
        assert!(rows[0].contains("▍» hi"), "{rows:?}");
        assert!(rows.iter().any(|row| row.contains("◆ first")), "{rows:?}");
        assert!(rows.last().unwrap().contains("◆ second"), "{rows:?}");
    }
}

#[test]
fn concurrent_stream_commits_are_separate_blocks_in_result_order() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("answer");
    let calls = vec![
        "Bash(command=\"one\")".to_string(),
        "Bash(command=\"two\")".to_string(),
    ];
    transcript.reconcile_tool_calls(&calls);

    transcript.push_tool_output_chunk("c2", "Bash(command=\"two\")", "two-body\n");
    transcript.commit_tool_result("c2", "Bash(command=\"two\")");
    transcript.push_tool_output_chunk("c1", "Bash(command=\"one\")", "one-body\n");
    transcript.commit_tool_result("c1", "Bash(command=\"one\")");
    transcript.finish_turn();

    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    let two = text
        .iter()
        .position(|l| l == "◇ Bash(command=\"two\")")
        .unwrap();
    let one = text
        .iter()
        .position(|l| l == "◇ Bash(command=\"one\")")
        .unwrap();
    assert!(
        two < one,
        "commit order follows tool-result order: {text:?}"
    );
    assert_eq!(text[two + 1], "    two-body");
    assert_eq!(text[one + 1], "    one-body");
}
