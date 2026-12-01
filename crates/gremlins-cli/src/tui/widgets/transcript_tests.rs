use super::*;
use crate::tui::widgets::test_support::*;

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
fn reconcile_response_fills_dropped_suffix_without_touching_prior_turns() {
    let mut transcript = TranscriptWidget::new();
    transcript.push_response("first turn\n");
    transcript.push_response("second tur");

    transcript.reconcile_response("second turn complete");

    assert_eq!(
        transcript.response_accumulator(),
        "first turn\nsecond turn complete"
    );
}

#[test]
fn reconcile_response_keeps_complete_streamed_text() {
    let mut transcript = TranscriptWidget::new();
    transcript.push_response("first turn\nsecond turn complete");

    transcript.reconcile_response("second turn complete");

    assert_eq!(
        transcript.response_accumulator(),
        "first turn\nsecond turn complete"
    );
}

#[test]
fn reconcile_response_appends_when_buffer_is_empty() {
    let mut transcript = TranscriptWidget::new();

    transcript.reconcile_response("complete turn");

    assert_eq!(transcript.response_accumulator(), "complete turn");
}

#[test]
fn reconcile_response_ignores_empty_authoritative_text() {
    let mut transcript = TranscriptWidget::new();
    transcript.push_response("streamed");

    transcript.reconcile_response("");

    assert_eq!(transcript.response_accumulator(), "streamed");
}

#[test]
fn submit_prompt_pins_turn_and_renders_markdown() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("**bold** prompt".to_string());
    assert!(transcript.has_current_turn());
    let lines = transcript.scrollable.visible_lines();
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].to_string(), "▍» bold prompt");
}

#[test]
fn submit_prompt_preserves_hard_line_breaks() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("one\ntwo".to_string());
    let lines = transcript.scrollable.visible_lines();
    let text: Vec<String> = lines.iter().map(|l| l.to_string()).collect();
    assert_eq!(text, vec!["▍» one", "   two"]);
}

#[test]
fn submit_prompt_preserves_blank_lines() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("one\n\ntwo".to_string());
    let lines = transcript.scrollable.visible_lines();
    let text: Vec<String> = lines.iter().map(|l| l.to_string()).collect();
    assert_eq!(text, vec!["▍» one", "   ", "   two"]);
}

#[test]
fn submit_prompt_leading_newline_starts_on_first_rendered_line() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("\none".to_string());
    let lines = transcript.scrollable.visible_lines();
    let text: Vec<String> = lines.iter().map(|l| l.to_string()).collect();
    assert_eq!(text, vec!["▍» one"]);
}

#[test]
fn submit_prompt_renders_fenced_code_block_as_one_bordered_block() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("```\nlet x = 1;\n```".to_string());
    let lines = transcript.scrollable.visible_lines();
    let text: Vec<String> = lines.iter().map(|l| l.to_string()).collect();

    let fence_width = 11; // content width of " let x = 1;"
    let top = motif::groove_rule(fence_width, ("◤", "◥")).to_string();
    let bottom = motif::groove_rule_with_fill(fence_width, ("◣", "◢"), "▁").to_string();
    assert_eq!(
        text,
        vec![
            format!("▍» {top}"),
            "    let x = 1;".to_string(),
            format!("   {bottom}"),
        ]
    );
}

#[test]
fn submit_prompt_empty_or_whitespace_only_shows_marker() {
    for prompt in ["", "   "] {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt(prompt.to_string());
        let lines = transcript.scrollable.visible_lines();
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0].to_string(), "▍» ");
    }
}

#[test]
fn clear_current_turn_truncates_to_turn_start() {
    let mut transcript = TranscriptWidget::new();
    transcript.push_transcript_line("prior".to_string());
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("response");
    transcript.clear_current_turn();
    assert!(!transcript.has_current_turn());
    let lines = transcript.scrollable.visible_lines();
    let text: Vec<String> = lines.iter().map(|l| l.to_string()).collect();
    assert_eq!(text, vec!["prior"]);
}

#[test]
fn clear_current_turn_removes_rule_separator() {
    let mut transcript = TranscriptWidget::new();
    transcript.push_transcript_line("prior".to_string());
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("response");
    transcript.clear_current_turn();
    assert!(!transcript.has_current_turn());
    let lines = transcript.scrollable.visible_lines();
    let text: Vec<String> = lines.iter().map(|l| l.to_string()).collect();
    assert_eq!(text, vec!["prior"]);
    assert!(!text
        .iter()
        .any(|l| l.chars().all(|c| c == '─') && !l.is_empty()));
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
    assert_eq!(transcript_text, vec!["▍» hi", "◆ Done", "answer"]);
    assert!(!transcript_text.contains(&"thinking".to_string()));

    let reasoning_text: Vec<String> = reasoning
        .rendered_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert_eq!(reasoning_text, vec!["thinking"]);
}

#[test]
fn tool_line_inserted_above_streaming_response_survives_rebuild() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("streamed");
    // Finalize renders the response into the FIFO.
    LiveAreaWidget::finalize(&mut transcript, 80);

    // A tool call arriving after the response was rendered is inserted
    // above the response region and must survive a later rebuild.
    transcript.push_tool_line("grep");
    transcript.reconcile_response("streamed complete");
    transcript.finish_turn();

    let transcript_text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert!(
        transcript_text.contains(&"◆ grep".to_string()),
        "{transcript_text:?}"
    );
    assert!(
        transcript_text
            .iter()
            .any(|l| l.contains("streamed complete")),
        "{transcript_text:?}"
    );
    // Ordering: prompt, tool line, response.
    assert_eq!(transcript_text[0], "▍» hi");
    assert_eq!(transcript_text[1], "◆ grep");
}

#[test]
fn tool_line_never_inserts_before_pinned_prompt_after_overflow() {
    let mut transcript = TranscriptWidget::new();
    // Completed history above the in-progress turn.
    transcript.push_transcript_line("prior".to_string());
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("resp");
    LiveAreaWidget::finalize(&mut transcript, 80);

    // A one-row viewport forces the history and the pinned prompt into
    // terminal scrollback; both markers clamp to the FIFO head.
    let overflow: Vec<String> = transcript
        .take_overflow(1, 80, &input_ctx("", 0))
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert!(overflow.contains(&"▍» hi".to_string()), "{overflow:?}");

    // A tool call arriving after the overflow must land after the
    // prompt in terminal scrollback order and before the response line
    // left in the FIFO.
    transcript.push_tool_line("grep");

    let mut order = overflow;
    order.extend(
        transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|l| l.to_string()),
    );
    let prompt = order.iter().position(|l| l == "▍» hi").unwrap();
    let tool = order.iter().position(|l| l == "◆ grep").unwrap();
    let response = order.iter().position(|l| l == "resp").unwrap();
    assert!(
        tool > prompt,
        "tool line landed before the prompt: {order:?}"
    );
    assert!(
        tool < response,
        "tool line must sit above the streaming response: {order:?}"
    );
}

#[test]
fn tool_line_stays_below_prompt_when_response_marker_clamps_to_turn_start() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());

    // Simulate the degenerate post-overflow marker state while the
    // prompt is still the FIFO head. The prompt end is tracked
    // separately, so a tool line must be inserted after the prompt even
    // when both the turn and response markers point at index 0.
    transcript.turn_start = Some(0);
    transcript.response_start = Some(0);

    transcript.push_tool_line("grep");

    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert_eq!(
        text,
        vec!["▍» hi".to_string(), "◆ grep".to_string()],
        "tool line must not be inserted before a prompt still in the FIFO"
    );
}

#[test]
fn transcript_line_inserted_before_pinned_turn() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("resp");
    transcript.push_transcript_line("system note".to_string());
    let lines = transcript.scrollable.visible_lines();
    let text: Vec<String> = lines.iter().map(|l| l.to_string()).collect();
    // "system note" appears above the pinned turn.
    assert_eq!(text[0], "system note");
    assert!(text.contains(&"▍» hi".to_string()));
}

#[test]
fn transcript_block_no_active_turn_is_contiguous() {
    let mut transcript = TranscriptWidget::new();
    transcript.push_transcript_block(vec![
        "line one".to_string(),
        "line two".to_string(),
        "line three".to_string(),
    ]);
    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    // No blank lines between the block's lines.
    assert_eq!(text, vec!["line one", "line two", "line three"]);
}

#[test]
fn transcript_block_no_active_turn_pads_once_before_block() {
    let mut transcript = TranscriptWidget::new();
    transcript.push_transcript_line("prior".to_string());
    transcript.push_transcript_block(vec!["line one".to_string(), "line two".to_string()]);
    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    // Two blank lines before the block (completed-history padding), then
    // the block lines contiguously.
    assert_eq!(text, vec!["prior", "", "", "line one", "line two"]);
}

#[test]
fn transcript_block_inserted_before_pinned_turn() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("resp");
    transcript.push_transcript_block(vec!["block one".to_string(), "block two".to_string()]);
    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    // The block lines appear above the pinned turn, contiguously. The
    // turn starts at index 0 (no prior content), so no blank separator
    // is inserted (mirroring `push_styled_line`). The response is still
    // in the accumulator (not yet rebuilt into the FIFO).
    assert_eq!(text, vec!["block one", "block two", "▍» hi"]);
}

#[test]
fn transcript_block_inserted_before_pinned_turn_with_prior_content() {
    // Prior content means `submit_prompt` pushes a separator rule, so the
    // turn is pinned at index > 0 and the `t > 0` blank-separator branch
    // runs. The block lines stay contiguous above the pinned turn, with
    // exactly one blank separator between the block and the prompt.
    let mut transcript = TranscriptWidget::new();
    transcript.push_transcript_line("prior".to_string());
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("resp");
    transcript.push_transcript_block(vec!["block one".to_string(), "block two".to_string()]);
    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert_eq!(
        text,
        vec![
            "prior",
            "────────────────────────────────────────",
            "block one",
            "block two",
            "",
            "▍» hi"
        ]
    );
}

#[test]
fn transcript_block_single_line_matches_single_line_insertion() {
    // A one-line block inserted during a turn must produce the same FIFO
    // layout as `push_styled_line`, including when prior content pins the
    // turn at index > 0 (exercising the blank-separator branch).
    let mut block = TranscriptWidget::new();
    block.push_transcript_line("prior".to_string());
    block.submit_prompt("hi".to_string());
    block.push_response("resp");
    block.push_transcript_block(vec!["system note".to_string()]);

    let mut single = TranscriptWidget::new();
    single.push_transcript_line("prior".to_string());
    single.submit_prompt("hi".to_string());
    single.push_response("resp");
    single.push_transcript_line("system note".to_string());

    let block_text: Vec<String> = block
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    let single_text: Vec<String> = single
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert_eq!(block_text, single_text);
}

#[test]
fn take_overflow_drains_in_progress_turn() {
    let mut transcript = TranscriptWidget::new();
    // Completed history.
    transcript.push_transcript_line("prior".to_string());
    // In-progress turn: pinned at the prompt line.
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("resp");
    LiveAreaWidget::finalize(&mut transcript, 80);

    // Only 1 row available. The FIFO drains its head unconditionally,
    // so the prompt is now scrollback and the tail "resp" stays on
    // screen.
    let overflow = transcript.take_overflow(1, 80, &input_ctx("", 0));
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
            "prior".to_string(),
            motif::glint_rule(79).to_string(),
            "▍» hi".to_string()
        ]
    );
    assert_eq!(text, vec!["resp"]);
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
            "▍» hi".to_string()
        ]
    );
    assert_eq!(text, vec!["resp"]);
}

#[test]
fn clear_current_turn_still_truncates_to_recorded_start_after_overflow() {
    let mut transcript = TranscriptWidget::new();

    // A completed turn remains in the FIFO before the current one.
    transcript.submit_prompt("first".to_string());
    transcript.push_response("first response");
    transcript.finish_turn();

    transcript.push_transcript_line("completed system note".to_string());

    // The current turn starts after that completed content.
    transcript.submit_prompt("current".to_string());
    transcript.push_response("current response");
    LiveAreaWidget::finalize(&mut transcript, 80);

    // Drain the head far enough that the turn start index shifts but the
    // pre-turn completed content stays in the FIFO.
    let overflow = transcript.take_overflow(5, 80, &input_ctx("", 0));
    assert!(!overflow.is_empty());

    transcript.clear_current_turn();

    assert!(!transcript.has_current_turn());
    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert!(!text.contains(&"▍» current".to_string()));
    assert!(
        text.contains(&"completed system note".to_string()),
        "completed content before the turn start must survive: {text:?}"
    );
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
    let _ = transcript.take_overflow(2, 10, &input_ctx("", 0));
    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert!(
        text.iter().any(|l| l.contains("longer response")),
        "dirty response must be rebuilt before overflow split: {text:?}"
    );
}

#[test]
fn reconcile_response_handles_multibyte_char_boundaries() {
    let mut transcript = TranscriptWidget::new();
    // Stream a partial response ending mid-multibyte, then reconcile with
    // authoritative text that shares a multibyte suffix.
    transcript.push_response("héllo wörld");
    transcript.reconcile_response("wörld done");
    assert_eq!(transcript.response_accumulator(), "héllo wörld done");
}

#[test]
fn reconcile_response_after_tool_preserves_unstreamed_response() {
    assert_reconciled_response_after_tool("");
}

#[test]
fn reconcile_response_after_tool_preserves_complete_stream() {
    assert_reconciled_response_after_tool("Do X first, then Y.");
}

#[test]
fn reconcile_response_after_tool_completes_partial_stream() {
    assert_reconciled_response_after_tool("Do X fi");
}

fn assert_reconciled_response_after_tool(streamed: &str) {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("prompt".to_string());
    let before = "Let me read the three docs.";
    let after = "Do X first, then Y.";
    transcript.push_response(before);
    transcript.reconcile_response(before);
    transcript.push_tool_output_chunk("id1", "Bash", "out");
    transcript.commit_tool_result("id1", "Bash");
    if !streamed.is_empty() {
        transcript.push_response(streamed);
    }
    transcript.reconcile_response(after);
    assert_eq!(transcript.response_accumulator(), after);
    transcript.finish_turn();

    let text = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|line| line.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    assert_eq!(text.matches(before).count(), 1, "{text}");
    assert_eq!(text.matches(after).count(), 1, "{text}");
    let tool = text.find("◆ Bash").expect("tool line must be present");
    assert!(text.find(before).unwrap() < tool, "{text}");
    assert!(tool < text.find(after).unwrap(), "{text}");
}

#[test]
fn reconcile_response_after_tool_preserves_multibyte_stream() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("prompt".to_string());
    transcript.push_response("ab");
    transcript.push_tool_output_chunk("id1", "Bash", "out");
    transcript.push_response("é");
    transcript.reconcile_response("é done");
    assert_eq!(transcript.response_accumulator(), "é done");
}

#[test]
fn committed_stream_tail_indents_wrapped_body_rows_and_title_starts_at_column_zero() {
    let mut transcript = TranscriptWidget::new();
    transcript.last_width = 11;

    let mut tool = StreamingWidget::tool(10).with_title("TITLE");
    tool.push_text("abcdefghijklmnopqrstuvwxyz\n");
    let block = transcript.commit_stream_block(tool);

    let rows = full_rendered_rows(&block, 10);
    assert_eq!(rows[0].trim_end(), "◆ TITLE", "{rows:?}");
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
    let block = transcript.commit_stream_block(tool);

    let rows = full_rendered_rows(&block, 20);
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].trim_end(), "◆ grep foo", "{rows:?}");
}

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
            "answer".to_string(),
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
    transcript.push_tool_line("grep");
    transcript.push_tool_output_chunk("b1", "bash", "stdout line\n");
    transcript.push_response("answer");

    let cols = 40;
    LiveAreaWidget::finalize(&mut transcript, cols);

    // After finalize: FIFO = [▍» hi, ◆ grep, answer], live tool = [◆ bash, stdout line].
    // The FIFO renders top-anchored, then live tools below.
    // Five rows: 3 for FIFO + 2 for tool.
    let area = Rect::new(0, 0, cols, 5);
    let mut buf = Buffer::empty(area);
    LiveAreaWidget::render(&mut transcript, area, &mut buf, &ctx);
    let rows = rendered_rows(&buf, cols, area.height);

    let prompt_row = rows.iter().position(|r| r.contains("▍» hi")).unwrap();
    let tool_event_row = rows.iter().position(|r| r.contains("◆ grep")).unwrap();
    let response_row = rows.iter().position(|r| r.contains("answer")).unwrap();
    let tool_output_row = rows.iter().position(|r| r.contains("stdout line")).unwrap();

    assert!(
        prompt_row < tool_event_row,
        "prompt must render above tool-call events: {rows:?}"
    );
    assert!(
        tool_event_row < response_row,
        "tool-call events must render above the response: {rows:?}"
    );
    assert!(
        response_row < tool_output_row,
        "response must render above live tool output: {rows:?}"
    );
}

// ── embedded live tool slot ─────────────────────────────────

#[test]
fn tool_slot_buffers_completed_lines_and_trailing_partial() {
    let mut live = StreamingWidget::tool(5);
    live.push_text("first\nsecond");
    let lines: Vec<String> = live
        .rendered_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert_eq!(lines, vec!["first".to_string(), "second".to_string()]);
}

#[test]
fn tool_slot_trims_head_to_visible_height() {
    let mut live = StreamingWidget::tool(5);
    for i in 0..8 {
        live.push_text(&format!("line {i}\n"));
    }
    assert_eq!(live.desired_rows(80), 8);

    live.trim_to(3, 80);
    assert_eq!(live.desired_rows(80), 3);
    let lines: Vec<String> = live
        .rendered_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert_eq!(
        lines,
        vec![
            "line 5".to_string(),
            "line 6".to_string(),
            "line 7".to_string(),
        ]
    );
}

#[test]
fn tool_slot_clear_resets_tail() {
    let mut live = StreamingWidget::tool(5);
    live.push_text("one\ntwo\nthree\n");
    live.trim_to(1, 80);
    assert_eq!(live.desired_rows(80), 1);

    live.clear();
    assert!(live.is_empty());
    assert_eq!(live.desired_rows(80), 0);

    live.push_text("fresh\n");
    assert_eq!(live.desired_rows(80), 1);
}

#[test]
fn tool_slot_strips_ansi_escape_sequences() {
    let mut live = StreamingWidget::tool(5);
    live.push_text("\u{1b}[31mred\u{1b}[0m normal\n");
    let lines: Vec<String> = live
        .rendered_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert_eq!(lines, vec!["red normal".to_string()]);
}

#[test]
fn authoritative_tool_result_replaces_missing_partial_or_complete_chunks_once() {
    let output = "zero\none\ntwo\nthree\nfour\nfive\nsix";
    // Missing live state and replacement of a trimmed, incorrect partial are
    // distinct boundaries; complete/stale histories use the same replacement path.
    for history in [None, Some("zero\ntw stale")] {
        let mut transcript = TranscriptWidget::new();
        transcript.push_response("before");
        if let Some(history) = history {
            transcript.push_tool_output_chunk("c1", "Bash(run)", history);
            transcript.tools.get_mut("c1").unwrap().trim_to(1, 80);
        }
        transcript.reconcile_tool_result("c1", "Bash(run)", output);
        transcript.reconcile_tool_result("c1", "Bash(run)", "duplicate");
        transcript.push_tool_output_chunk("c1", "Bash(run)", "late chunk");
        transcript.push_task_progress("c1", "Scout", "Bash(run)", "", "late", None, None);
        assert!(transcript.tools.is_empty());
        assert!(transcript.tool_calls_by_id.is_empty());
        transcript.reconcile_tool_calls(&["Bash(run)".into()]);
        transcript.push_response("after");
        transcript.finish_turn();
        let lines: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|line| line.to_string())
            .collect();
        assert_eq!(
            lines,
            vec![
                "before",
                "◆ Bash(run)",
                "    two",
                "    three",
                "    four",
                "    five",
                "    six",
                "after"
            ],
            "history: {history:?}"
        );
    }
}

#[test]
fn empty_authoritative_tool_result_preserves_chunk_history() {
    let mut transcript = TranscriptWidget::new();
    transcript.push_tool_output_chunk("c1", "Bash(run)", "retained partial");
    transcript.reconcile_tool_result("c1", "Bash(run)", "");
    transcript.reconcile_tool_result("c2", "Read(file)", "");
    let lines: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|line| line.to_string())
        .collect();
    assert_eq!(
        lines,
        vec!["◆ Bash(run)", "    retained partial", "◆ Read(file)"]
    );
}

#[test]
fn authoritative_task_result_preserves_progress_title_not_progress_body() {
    let mut transcript = TranscriptWidget::new();
    transcript.push_task_progress(
        "t1",
        "Scout",
        "Task(find)",
        "thinking",
        "progress",
        None,
        None,
    );
    let title = transcript.tools["t1"].title().unwrap().to_string();
    transcript.reconcile_tool_result("t1", "Task(find)", "final answer");
    let lines: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|line| line.to_string())
        .collect();
    assert_eq!(lines, vec![format!("◆ {title}"), "    final answer".into()]);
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

    let lines: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|line| line.to_string())
        .collect();
    assert_eq!(lines, vec!["before", "◆ Bash(run)", "    output", "after"]);
    transcript.submit_prompt("later correction".into());
    transcript.clear_current_turn();
    assert_eq!(
        transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|line| line.to_string())
            .collect::<Vec<_>>(),
        lines
    );
}

#[test]
fn autonomous_pending_tools_reconcile_without_prompt() {
    let mut transcript = TranscriptWidget::new();
    transcript.push_tool_output_chunk("c1", "Bash(run)", "retained output");
    transcript.reconcile_tool_calls(&["Bash(run)".into(), "Read(file)".into()]);
    assert!(!transcript.has_current_turn());
    transcript.finish_turn();
    let lines: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|line| line.to_string())
        .collect();
    assert_eq!(
        lines,
        vec!["◆ Bash(run)", "    retained output", "◆ Read(file)"]
    );
    assert!(transcript.tools.is_empty());
}

#[test]
fn committed_stream_tool_uses_title_plus_five_row_tail_exactly_once() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("answer");
    let calls = vec!["Bash(command=\"run\")".to_string()];
    transcript.reconcile_tool_calls(&calls);
    for i in 0..8 {
        transcript.push_tool_output_chunk("c1", "Bash(command=\"run\")", &format!("line {i}\n"));
    }

    // A repeated completion for the same call must be ignored.
    transcript.commit_tool_result("c1", "Bash(command=\"run\")");
    transcript.commit_tool_result("c1", "Bash(command=\"run\")");
    transcript.finish_turn();

    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert_eq!(
        text.iter()
            .filter(|l| *l == "◆ Bash(command=\"run\")")
            .count(),
        1,
        "streaming tool must commit exactly one title row: {text:?}"
    );
    let title = text
        .iter()
        .position(|l| l == "◆ Bash(command=\"run\")")
        .unwrap();
    let answer = text.iter().position(|l| l == "answer").unwrap();
    assert_eq!(text[0], "▍» hi");
    assert!(
        answer < title,
        "response text sealed before tool chunk appears before tool block: {text:?}"
    );
    assert_eq!(text[title + 1], "    line 3");
    assert!(text.contains(&"    line 7".to_string()), "{text:?}");
    assert!(!text.contains(&"    line 0".to_string()), "{text:?}");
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
            .filter(|l| *l == "◆ Bash(command=\"run\")")
            .count(),
        1,
        "{text:?}"
    );
    let title = text
        .iter()
        .position(|l| l == "◆ Bash(command=\"run\")")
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
            .filter(|l| *l == "◆ Grep(pattern=\"fn main\")")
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
            .filter(|l| *l == "◆ Grep(pattern=\"fn main\")")
            .count(),
        1,
        "{text:?}"
    );
    assert_eq!(
        text.iter()
            .filter(|l| *l == "◆ Bash(command=\"one\")")
            .count(),
        1,
        "{text:?}"
    );
    assert_eq!(
        text.iter()
            .filter(|l| *l == "◆ Glob(pattern=\"*.rs\")")
            .count(),
        1,
        "{text:?}"
    );
}

#[test]
fn reasoning_title_commits_after_response() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("answer");

    let mut reasoning = StreamingWidget::reasoning(TranscriptWidget::STREAM_MAX_ROWS);
    reasoning.set_title("turn 1 stats");
    reasoning.push_text("thinking\n");
    reasoning.flush();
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
            "answer".to_string(),
            "◈ turn 1 stats".to_string(),
        ]
    );
    assert!(
        !text.iter().any(|l| l.contains("thinking")),
        "reasoning body must be cleared, not committed: {text:?}"
    );
}

#[test]
fn reasoning_title_commits_after_response_exactly_once() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("answer");

    let mut reasoning = StreamingWidget::reasoning(TranscriptWidget::STREAM_MAX_ROWS);
    reasoning.set_title("turn 1 stats");
    for i in 0..8 {
        reasoning.push_text(&format!("thinking {i}\n"));
    }
    reasoning.flush();
    transcript.finish_turn();
    transcript.commit_reasoning_title(reasoning);

    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert_eq!(
        text.iter().filter(|l| *l == "◈ turn 1 stats").count(),
        1,
        "reasoning must commit exactly one glyph-prefixed header row: {text:?}"
    );
    let title = text.iter().position(|l| l == "◈ turn 1 stats").unwrap();
    let answer = text.iter().position(|l| l == "answer").unwrap();
    assert_eq!(text[0], "▍» hi");
    assert!(
        answer < title,
        "reasoning title must be the final line of the turn: {text:?}"
    );
    assert_eq!(title, text.len() - 1, "title must be last: {text:?}");
    assert!(
        text[title].contains(glyph::REASONING),
        "reasoning header must carry the reasoning glyph: {text:?}"
    );
    assert!(
        !text[title].contains('◆'),
        "reasoning header must use the reasoning glyph, not the tool diamond: {text:?}"
    );
    assert!(
        !text.iter().any(|l| l.contains("thinking")),
        "reasoning body must not enter the FIFO: {text:?}"
    );
}

#[test]
fn empty_reasoning_commits_no_title() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("answer");
    transcript.finish_turn();

    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert_eq!(text, vec!["▍» hi".to_string(), "answer".to_string()]);
    assert!(
        !text.iter().any(|l| l.contains(glyph::REASONING)),
        "empty reasoning must not commit a header: {text:?}"
    );
}

#[test]
fn finish_turn_orders_prompt_tools_response_reasoning_title() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    let mut reasoning = StreamingWidget::reasoning(TranscriptWidget::STREAM_MAX_ROWS);
    reasoning.set_title("turn 1 stats");
    reasoning.push_text("thinking\n");
    reasoning.flush();
    transcript.push_tool_line("grep");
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
            "◆ grep".to_string(),
            "answer".to_string(),
            "◈ turn 1 stats".to_string(),
        ]
    );
}

#[test]
fn reasoning_commit_is_title_only_after_short_display() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("answer");

    let mut reasoning = StreamingWidget::reasoning(TranscriptWidget::STREAM_MAX_ROWS);
    reasoning.set_title("turn 1 stats");
    for i in 0..8 {
        reasoning.push_text(&format!("thinking {i}\n"));
    }
    reasoning.flush();

    // Simulate a contested frame where the band is transiently painted
    // into a two-row body viewport; the live display may trim the body
    // but the finish commit must discard it entirely.
    let ctx = input_ctx("", 0);
    {
        let area = Rect::new(0, 0, 40, 3);
        let mut buf = Buffer::empty(area);
        LiveAreaWidget::render(&mut reasoning, area, &mut buf, &ctx);
    }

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
            "answer".to_string(),
            "◈ turn 1 stats".to_string(),
        ]
    );
    assert!(
        !text.iter().any(|l| l.contains("thinking")),
        "reasoning body must be discarded regardless of the live display: {text:?}"
    );
}

#[test]
fn reasoning_body_stays_out_of_fifo_after_commit() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("answer");
    let mut reasoning = StreamingWidget::reasoning(TranscriptWidget::STREAM_MAX_ROWS);
    reasoning.set_title("turn 1 stats");
    reasoning.push_text("thinking\n");
    reasoning.flush();
    LiveAreaWidget::finalize(&mut transcript, 80);

    // Live reasoning lives in the top-level band, not the FIFO.
    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert!(!text.iter().any(|l| l.contains("thinking")), "{text:?}");
    assert!(!text.iter().any(|l| l.contains("turn 1 stats")), "{text:?}");

    let live: Vec<String> = reasoning
        .rendered_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert_eq!(live, vec!["thinking".to_string()]);

    transcript.finish_turn();
    transcript.commit_reasoning_title(reasoning);
    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert!(
        text.iter().any(|l| l.contains("◈ turn 1 stats")),
        "reasoning title must commit as the final FIFO line: {text:?}"
    );
    assert!(
        !text.iter().any(|l| l.contains("thinking")),
        "reasoning body must never enter the FIFO: {text:?}"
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
            .filter(|l| *l == "◆ Grep(pattern=\"fn main\")")
            .count(),
        1,
        "{text:?}"
    );
    // Read is no longer filtered — all tools participate uniformly.
    assert_eq!(
        text.iter()
            .filter(|l| *l == "◆ Read(file_path=\"x\")")
            .count(),
        1,
        "Read must now appear in the transcript: {text:?}"
    );
    assert_eq!(
        text.iter()
            .filter(|l| *l == "◆ Edit(file_path=\"y\")")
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
        .position(|l| l == "◆ Read(file_path=\"x\")")
        .unwrap();
    let post = text.iter().position(|l| l.contains("post-tool")).unwrap();
    assert!(
        pre < read && read < post,
        "pre-tool text must appear before the ◆ Read block: {text:?}"
    );
}

#[test]
fn multi_tool_render_clamped_to_area_keeps_fifo_row() {
    let ctx = input_ctx("", 0);
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    // Two live tools whose combined desired height exceeds the area.
    // No response — the prompt alone must survive the FIFO floor.
    for i in 0..8 {
        transcript.push_tool_output_chunk("t1", "Bash(command=\"one\")", &format!("one {i}\n"));
        transcript.push_tool_output_chunk("t2", "Bash(command=\"two\")", &format!("two {i}\n"));
    }
    LiveAreaWidget::finalize(&mut transcript, 40);

    // Render into a 10-row area — tools would want 6+6=12 rows, but
    // the 1-row FIFO floor leaves at most 9 for tools.
    let cols: u16 = 40;
    let rows: u16 = 10;
    let area = Rect::new(0, 0, cols, rows);
    let mut buf = Buffer::empty(area);
    LiveAreaWidget::render(&mut transcript, area, &mut buf, &ctx);

    let visible = rendered_rows(&buf, cols, rows);
    // The prompt must survive — at least one FIFO row.
    assert!(
        visible.iter().any(|r| r.contains("▍» hi")),
        "prompt must survive: {visible:?}"
    );

    // Take overflow from a 6-row space: tools want 12 but capped at 5
    // (6-1), FIFO gets 1, prompt is the only FIFO line and stays.
    let overflow = transcript.take_overflow(6, cols, &ctx);
    let overflow_texts: Vec<String> = overflow.iter().map(|l| l.to_string()).collect();
    assert!(
        overflow_texts.is_empty(),
        "only FIFO line (prompt) must not be drained: {overflow_texts:?}"
    );
}

#[test]
fn stream_commit_uses_retained_five_row_tail_after_short_display() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("answer");
    let calls = vec!["Bash(command=\"run\")".to_string()];
    transcript.reconcile_tool_calls(&calls);
    for i in 0..8 {
        transcript.push_tool_output_chunk("c1", "Bash(command=\"run\")", &format!("line {i}\n"));
    }

    // Simulate a contested frame where the stream is transiently painted
    // into a title row plus a two-row body band.
    let ctx = input_ctx("", 0);
    {
        let stream = transcript.tools.get_mut("c1").unwrap();
        let area = Rect::new(0, 0, 40, 3);
        let mut buf = Buffer::empty(area);
        LiveAreaWidget::render(stream, area, &mut buf, &ctx);
    }

    transcript.commit_tool_result("c1", "Bash(command=\"run\")");
    transcript.finish_turn();

    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert!(text.contains(&"    line 7".to_string()), "{text:?}");
    assert!(text.contains(&"    line 3".to_string()), "{text:?}");
    assert!(!text.contains(&"    line 2".to_string()), "{text:?}");
    assert!(!text.contains(&"    line 0".to_string()), "{text:?}");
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
        .position(|l| l == "◆ Bash(command=\"two\")")
        .unwrap();
    let one = text
        .iter()
        .position(|l| l == "◆ Bash(command=\"one\")")
        .unwrap();
    assert!(
        two < one,
        "commit order follows tool-result order: {text:?}"
    );
    assert_eq!(text[two + 1], "    two-body");
    assert_eq!(text[one + 1], "    one-body");
}
