fn display(text: &str) -> gremlins::events::ToolDisplay {
    gremlins::events::ToolDisplay::new(text, gremlins::events::DisplayEnd::End, None)
}

use super::*;
use crate::tui::motif::spinner_frame;
use crate::tui::widgets::test_support::*;
use gremlins::events::{CorrId, EventContext, EventKind, TaskOutcome, ToolStatus};

fn transcript_ctx(input: &str, cursor: usize) -> crate::tui::render_context::RenderContext<'_> {
    let mut ctx = input_ctx(input, cursor);
    ctx.now = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();
    ctx
}

fn live_title(text: &str) -> String {
    format!("{} {text}", spinner_frame(transcript_ctx("", 0).now))
}

fn transcript_rows(transcript: &TranscriptWidget) -> Vec<String> {
    transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(ToString::to_string)
        .collect()
}

fn render_transcript_rows(transcript: &mut TranscriptWidget) -> Vec<String> {
    let ctx = transcript_ctx("", 0);
    LiveAreaWidget::finalize(transcript, 40);
    let height = transcript.desired_height(40, &ctx);
    let area = Rect::new(0, 0, 40, height);
    let mut buf = Buffer::empty(area);
    transcript.render(area, &mut buf, &ctx);
    rendered_rows(&buf, 40, height)
        .into_iter()
        .map(|row| row.trim().to_owned())
        .filter(|row| !row.is_empty())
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
        |widget: &mut TranscriptWidget| widget.finish_turn(TurnEnding::Completed),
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
    use ratatui::{backend::TestBackend, style::Modifier, Terminal};

    for (name, prompt, wide, narrow) in [
        ("one_line", "plain", vec!["» plain"], vec!["» plain"]),
        (
            "markdown",
            "**bold** `code` plain",
            vec!["» bold code plain"],
            vec!["» bold code plain"],
        ),
        ("list", "- item", vec!["» » item"], vec!["» » item"]),
        (
            "two_lines",
            "one\ntwo",
            vec!["» one", "  two"],
            vec!["» one", "  two"],
        ),
        (
            "blank_line",
            "one\n\ntwo",
            vec!["» one", "", "  two"],
            vec!["» one", "", "  two"],
        ),
        ("leading_newline", "\none", vec!["» one"], vec!["» one"]),
        (
            "wider_than_content",
            "alpha beta gamma delta",
            vec!["» alpha beta gamma delta"],
            vec!["» alpha beta gamma", "  delta"],
        ),
        ("empty", "", vec!["»"], vec!["»"]),
        ("whitespace", "   ", vec!["»"], vec!["»"]),
        (
            "fenced_no_language",
            "```\nlet x = 1;\n\nlet y = 2;\n```",
            vec!["» │ let x = 1;", "  │", "  │ let y = 2;"],
            vec!["» │ let x = 1;", "  │", "  │ let y = 2;"],
        ),
    ] {
        let ctx = input_ctx("", 0);
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt(prompt.to_owned());
        assert!(transcript.has_current_turn(), "{name}");
        // Repaint the same live widget, shrinking and growing without resubmission.
        for (width, expected) in [(40, &wide), (20, &narrow), (40, &wide)] {
            LiveAreaWidget::finalize(&mut transcript, width);
            let height = transcript.desired_height(width, &ctx);
            assert_eq!(height as usize, expected.len(), "{name}, width={width}");
            let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
            terminal
                .draw(|frame| {
                    transcript.render(frame.area(), frame.buffer_mut(), &ctx);
                })
                .unwrap();
            let buf = terminal.backend().buffer();
            let rows: Vec<_> = rendered_rows(buf, width, height)
                .into_iter()
                .map(|row| row.strip_prefix(' ').unwrap().trim_end().to_owned())
                .collect();
            assert_eq!(&rows, expected, "{name}, width={width}");
            assert_eq!(buf[(1, 0)].symbol(), "»", "{name}");
            assert_eq!(buf[(1, 0)].fg, DEFAULT_THEME.prompt_glyph, "{name}");
            for y in 0..height {
                assert_ne!(
                    buf[(0, y)].bg,
                    DEFAULT_THEME.prompt_bg,
                    "{name}: outer margin"
                );
                for x in 1..width {
                    let cell = &buf[(x, y)];
                    assert_eq!(
                        cell.bg, DEFAULT_THEME.prompt_bg,
                        "{name}, ({x}, {y}), width={width}"
                    );
                    // Lists use the same glyph for their bullet; the prompt
                    // marker itself must occur only in the first column/row.
                    if x == 1 && y > 0 {
                        assert_ne!(cell.symbol(), "»", "{name}: marker only on first row");
                    }
                    let bold = name == "markdown" && y == 0 && (3..7).contains(&x);
                    assert_eq!(
                        cell.modifier.contains(Modifier::BOLD),
                        bold,
                        "{name}, ({x}, {y})"
                    );
                }
            }
            match name {
                "markdown" => {
                    assert_eq!(buf[(3, 0)].fg, DEFAULT_THEME.prompt_text);
                    assert_eq!(buf[(8, 0)].fg, DEFAULT_THEME.code_inline_fg);
                    assert_eq!(buf[(13, 0)].fg, DEFAULT_THEME.prompt_text);
                }
                "list" => {
                    assert_eq!(buf[(3, 0)].fg, DEFAULT_THEME.list_bullet);
                    assert_eq!(buf[(5, 0)].fg, DEFAULT_THEME.prompt_text);
                }
                "fenced_no_language" => {
                    for y in 0..3 {
                        assert_eq!(buf[(3, y)].symbol(), "│");
                        assert_eq!(buf[(3, y)].fg, DEFAULT_THEME.subtle);
                    }
                    assert_eq!(buf[(5, 0)].fg, DEFAULT_THEME.code_fg);
                    assert_eq!(buf[(5, 2)].fg, DEFAULT_THEME.code_fg);
                }
                "one_line" | "two_lines" | "wider_than_content" => {
                    assert_eq!(buf[(3, 0)].fg, DEFAULT_THEME.prompt_text);
                }
                _ => {}
            }
        }
    }
}

#[test]
fn clear_current_turn_restores_styled_fifo_exactly() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("**first** `prompt`".to_owned());
    transcript.push_response("**styled** answer");
    transcript.finish_turn(TurnEnding::Completed);
    let finished = transcript.scrollable.visible_lines().to_vec();
    assert_eq!(
        transcript_rows(&transcript),
        ["» first prompt", "", "styled answer"]
    );

    transcript.submit_prompt("second".to_owned());
    let lines = transcript.scrollable.visible_lines();
    assert_eq!(&lines[..finished.len()], finished.as_slice());
    assert_eq!(lines.len(), finished.len() + 2);
    assert_eq!(lines[finished.len()].to_string(), "");
    assert_eq!(lines[finished.len() + 1].to_string(), "» second");
    transcript.push_response("second answer");
    transcript.push_transcript_block(vec!["block one".into(), "block two".into()]);
    transcript.clear_current_turn();

    assert!(!transcript.has_current_turn());
    assert_eq!(
        &transcript.scrollable.visible_lines()[..finished.len()],
        finished.as_slice(),
        "styles and content must survive exactly"
    );
    assert_eq!(
        transcript_rows(&transcript)[finished.len()..],
        ["", "block one", "block two"]
    );
}

#[test]
fn clear_current_turn_discards_after_overflow() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("first".to_string());
    transcript.push_response("first response");
    transcript.finish_turn(TurnEnding::Completed);
    transcript.push_transcript_line("completed system note".to_string());
    transcript.submit_prompt("current".to_string());
    transcript.push_response("current response");
    LiveAreaWidget::finalize(&mut transcript, 80);
    let drained = transcript.take_overflow(5, 80, &input_ctx("", 0));
    assert!(!drained.is_empty());

    transcript.clear_current_turn();
    assert!(!transcript.has_current_turn());
    let text = transcript_rows(&transcript);
    assert!(!text.contains(&"» current".to_string()));
    assert!(
        text.contains(&"completed system note".to_string()),
        "completed content before turn start must survive: {text:?}"
    );
}

#[test]
fn finish_turn_keeps_tool_lines_in_transcript_between_prompt_and_response() {
    let mut transcript = TranscriptWidget::new();
    let mut reasoning = StreamingWidget::reasoning(5);

    transcript.submit_prompt("hi".to_string());
    reasoning.push_text("thinking\n");
    transcript.push_tool_line("Done");
    transcript.push_response("**answer**");
    transcript.finish_turn(TurnEnding::Completed);

    assert!(!transcript.has_current_turn());
    let transcript_text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    // Tool line sits between the prompt and the response, in order.
    assert_eq!(transcript_text, vec!["» hi", "", "◇ Done", "", "answer"]);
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
            assert!(drained.contains(&"» hi".to_string()), "{name}: {drained:?}");
        }
        transcript.push_tool_line("grep");
        if !overflow && !clamp {
            transcript.reconcile_response("streamed complete");
            transcript.finish_turn(TurnEnding::Completed);
        }
        let text = transcript_rows(&transcript);
        if clamp {
            assert_eq!(
                text,
                vec!["» hi", "", "◇ grep"],
                "{name}: tool must not precede FIFO prompt"
            );
        } else if overflow {
            drained.extend(text);
            let prompt = drained.iter().position(|l| l == "» hi").unwrap();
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
            assert_eq!(text[0], "» hi", "{name}");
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
            vec!["system note", "» hi"],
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
            vec!["prior", "", "line one", "line two"],
        ),
        (
            "block_inserted_before_pinned_turn",
            false,
            true,
            false,
            false,
            vec!["block one", "block two"],
            vec!["block one", "block two", "» hi"],
        ),
        (
            "block_inserted_before_pinned_turn_with_prior_content",
            true,
            true,
            false,
            false,
            vec!["block one", "block two"],
            vec!["prior", "", "block one", "block two", "", "» hi"],
        ),
        (
            "block_single_line_matches_single_line_insertion",
            true,
            true,
            false,
            true,
            vec!["system note"],
            vec!["prior", "", "system note", "", "» hi"],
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
            assert!(text.contains(&"» hi".to_string()), "{name}");
        }
        if compare_single {
            let mut single = TranscriptWidget::new();
            single.push_transcript_line("prior".to_string());
            single.submit_prompt("hi".to_string());
            single.push_response("resp");
            single.push_transcript_line("system note".to_string());
            assert_eq!(text, transcript_rows(&single), "{name}");
        }
        assert_eq!(text, expected, "{name}");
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
    // prior, blank, prompt) until only one wrapped row remains: the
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
            "".to_string(),
            "» hi".to_string(),
            "".to_string()
        ]
    );
    assert_eq!(text, vec!["resp"]);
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

    let mut transcript = TranscriptWidget::new();
    let ctx = input_ctx("", 0);
    for (chunk, rows, expected) in [
        ("first", 0, vec!["first"]),
        ("\n\nsecond\n\nthird", 1, vec!["", "second", ""]),
        ("!", 1, vec![]),
    ] {
        transcript.push_response(chunk);
        LiveAreaWidget::finalize(&mut transcript, 80);
        let overflow: Vec<_> = transcript
            .take_overflow(rows, 80, &ctx)
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(overflow, expected);
    }

    let area = Rect::new(0, 0, 80, 1);
    let mut buf = Buffer::empty(area);
    LiveAreaWidget::render(&mut transcript, area, &mut buf, &ctx);
    assert_eq!(rendered_rows(&buf, 80, 1)[0].trim(), "third!");
    let overflow: Vec<_> = transcript
        .take_overflow(0, 80, &ctx)
        .iter()
        .map(ToString::to_string)
        .collect();
    assert_eq!(overflow, ["third!"]);
    assert!(transcript.take_overflow(0, 80, &ctx).is_empty());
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
        transcript.push_tool_output_chunk("id1", "Bash", "out", transcript_ctx("", 0).now);
        if commit {
            transcript.settle_tool_result("id1", "Bash", &display(""), ToolStatus::Succeeded, 0.0);
        }
        if !streamed.is_empty() {
            transcript.push_response(streamed);
        }
        transcript.reconcile_response(after);
        assert_eq!(transcript.response_accumulator(), after, "{name}");
        if commit {
            transcript.finish_turn(TurnEnding::Completed);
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

    transcript.settle_tool_result(
        "tool",
        "TITLE",
        &display("abcdefghijklmnopqrstuvwxyz\n"),
        ToolStatus::Succeeded,
        0.0,
    );

    let rows = transcript_rows(&transcript);
    assert_eq!(rows[0].trim_end(), "◇ TI…  <1s", "{rows:?}");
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

    transcript.settle_tool_result("tool", "grep foo", &display(""), ToolStatus::Succeeded, 0.0);

    let rows = transcript_rows(&transcript);
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].trim_end(), "◇ grep foo  <1s", "{rows:?}");
}

#[test]
fn transcript_tool_desired_height_caps_at_stream_max_rows() {
    let ctx = transcript_ctx("", 0);
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("answer");
    for i in 0..8 {
        transcript.push_tool_output_chunk(
            "b1",
            "bash",
            &format!("tool {i}\n"),
            transcript_ctx("", 0).now,
        );
    }

    let cols = 40;
    LiveAreaWidget::finalize(&mut transcript, cols);

    // The tool stream has 8 lines pushed but its body is capped at
    // STREAM_MAX_ROWS (5). With the live title for "bash", desired height is
    // 1 (title) + 5 (body cap) = 6.
    let tool_rows = transcript.tools_desired_height(cols - 1, &ctx);
    assert_eq!(tool_rows, 6);
}

#[test]
fn transcript_render_orders_fifo_then_live_tools() {
    let ctx = transcript_ctx("", 0);
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.settle_tool_result("g1", "grep", &display(""), ToolStatus::Succeeded, 0.0);
    transcript.settle_tool_result("r1", "read", &display(""), ToolStatus::Succeeded, 0.0);
    transcript.push_response("answer");
    transcript.push_tool_output_chunk("b1", "bash one", "", transcript_ctx("", 0).now);
    transcript.push_tool_output_chunk("b2", "bash two", "", transcript_ctx("", 0).now);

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
            "» hi",
            "",
            "◇ grep  <1s",
            "◇ read  <1s",
            "",
            "answer",
            "",
            &live_title("bash one  <1s"),
            "",
            &live_title("bash two  <1s"),
        ]
    );

    transcript.settle_tool_result(
        "b1",
        "bash one",
        &display("stdout line\n"),
        ToolStatus::Succeeded,
        0.0,
    );
    let expected = vec![
        "» hi",
        "",
        "◇ grep  <1s",
        "◇ read  <1s",
        "",
        "answer",
        "",
        "◇ bash one  <1s",
        "    stdout line",
        "",
        &live_title("bash two  <1s"),
    ]
    .into_iter()
    .map(String::from)
    .collect::<Vec<_>>();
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
    transcript.push_tool_output_chunk("b2", "bash two", "", transcript_ctx("", 0).now);

    transcript.reconcile_tool_calls(&["bash one".into(), "bash two".into()]);
    transcript.finish_turn(TurnEnding::Completed);
    let mut finished = combined[..drained].to_vec();
    finished.extend(transcript_rows(&transcript));
    let mut expected = expected.into_iter().collect::<Vec<_>>();
    *expected.last_mut().unwrap() = "◇ bash two  no result".into();
    assert_eq!(finished, expected);
    assert_eq!(
        resized, expected_live,
        "resize must preserve every row exactly once"
    );

    // A completed tool creates a new boundary even after the prompt's gap
    // has reached scrollback. Only response content participates in replay.
    let mut streaming = TranscriptWidget::new();
    streaming.submit_prompt("hi".into());
    streaming.push_tool_output_chunk("silent", "bash", "", transcript_ctx("", 0).now);
    for chunk in ["alpha  \n", "beta  \n", "gamma"] {
        streaming.push_response(chunk);
    }
    LiveAreaWidget::finalize(&mut streaming, 40);
    let mut history: Vec<String> = streaming
        .take_overflow(4, 40, &ctx)
        .iter()
        .map(ToString::to_string)
        .collect();
    assert_eq!(history, ["» hi", ""]);
    streaming.settle_tool_result(
        "silent",
        "bash",
        &display("one\n"),
        ToolStatus::Succeeded,
        0.0,
    );
    let retained = ["◇ bash  <1s", "    one", "", "alpha", "beta", "gamma"];
    assert_eq!(render(&mut streaming, 40, 6), retained);
    assert_eq!(render(&mut streaming, 20, 6), retained);
    assert_eq!(render(&mut streaming, 40, 6), retained);
    let mut combined = history.clone();
    combined.extend(render(&mut streaming, 40, 6));
    assert_eq!(
        combined,
        [
            "» hi",
            "",
            "◇ bash  <1s",
            "    one",
            "",
            "alpha",
            "beta",
            "gamma"
        ]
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
    streaming.settle_tool_result(
        "last",
        "read",
        &display("done\n"),
        ToolStatus::Succeeded,
        0.0,
    );
    streaming.finish_turn(TurnEnding::Completed);
    let tail = ["beta", "gamma", "", "◇ read  <1s", "    done"];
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
            "» hi",
            "",
            "◇ bash  <1s",
            "    one",
            "",
            "alpha",
            "beta",
            "gamma",
            "",
            "◇ read  <1s",
            "    done"
        ]
    );
    assert_eq!(streaming.desired_height(40, &ctx), 1);
    assert!(streaming.take_overflow(1, 40, &ctx).is_empty());
    assert_eq!(render(&mut streaming, 40, 1), ["    done"]);

    for (output, blank) in [("one\n\n", true), ("one\n   ", true), ("one\n", false)] {
        let mut live = TranscriptWidget::new();
        live.push_tool_output_chunk("a", "first", output, transcript_ctx("", 0).now);
        live.push_tool_output_chunk("b", "second", "", transcript_ctx("", 0).now);
        LiveAreaWidget::finalize(&mut live, 40);
        let content = live.tools_desired_height(39, &ctx);
        let desired = content + u16::from(!blank);
        assert_eq!(live.desired_height(40, &ctx), desired, "{output:?}");
        let rows = render(&mut live, 40, desired);
        assert_eq!(rows.last().unwrap(), &live_title("second  <1s"));
        assert_eq!(rows.iter().filter(|row| row.is_empty()).count(), 1);
        assert!(live.take_overflow(desired, 40, &ctx).is_empty());
    }

    let mut live = TranscriptWidget::new();
    live.submit_prompt("hi".into());
    live.push_tool_output_chunk("a", "first", "one\n\n", transcript_ctx("", 0).now);
    live.push_tool_output_chunk("b", "second", "", transcript_ctx("", 0).now);
    assert_eq!(
        render(&mut live, 40, 6),
        [
            "» hi",
            "",
            &live_title("first  <1s"),
            "    one",
            "",
            &live_title("second  <1s")
        ]
    );
    assert_eq!(live.desired_height(40, &ctx), 6);
    assert!(live.take_overflow(6, 40, &ctx).is_empty());

    // Between live calls, the displayed tail determines the gap.
    for cols in [12, 40, 12] {
        let mut live = TranscriptWidget::new();
        live.push_tool_output_chunk(
            "a",
            "first",
            "abc                    ",
            transcript_ctx("", 0).now,
        );
        live.push_tool_output_chunk("b", "second", "", transcript_ctx("", 0).now);
        LiveAreaWidget::finalize(&mut live, cols);
        let content = live.tools_desired_height(cols - 1, &ctx);
        let tail_blank = cols == 12;
        assert_eq!(
            live.desired_height(cols, &ctx),
            content + u16::from(!tail_blank)
        );
        let rows = render(&mut live, cols, content + u16::from(!tail_blank));
        assert_eq!(
            rows.last().unwrap(),
            &live_title(if cols == 12 {
                "sec…  <1s"
            } else {
                "second  <1s"
            })
        );
    }
}

// ── embedded live tool slot ─────────────────────────────────

#[test]
fn same_name_tools_keep_identity_and_live_completed_styles_across_resize() {
    use crate::tui::theme::DEFAULT_THEME;
    use ratatui::style::Modifier;

    let ctx = transcript_ctx("", 0);
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".into());
    let calls = ["Bash(command=one)", "Bash(command=two)"];
    for _ in 0..2 {
        transcript.push_tool_output_chunk("c1", calls[0], "", transcript_ctx("", 0).now);
        transcript.push_tool_output_chunk("c2", calls[1], "", transcript_ctx("", 0).now);
    }
    transcript.push_tool_output_chunk("c1", calls[0], "output\n", transcript_ctx("", 0).now);

    for completed in [false, true] {
        if completed {
            transcript.settle_tool_result(
                "c1",
                calls[0],
                &display("output\n"),
                ToolStatus::Succeeded,
                0.0,
            );
        }
        for width in [60, 28] {
            LiveAreaWidget::finalize(&mut transcript, width);
            let area = Rect::new(0, 0, width, 12);
            let mut buf = Buffer::empty(area);
            transcript.render(area, &mut buf, &ctx);
            let rows = rendered_rows(&buf, width, 12);
            for (index, title) in calls.iter().enumerate() {
                let done = completed && index == 0;
                let glyph = if done { "◇" } else { spinner_frame(ctx.now) };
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
                    assert_eq!(cell.fg, DEFAULT_THEME.text);
                    assert_eq!(cell.modifier.contains(Modifier::ITALIC), done);
                    assert!(!cell.modifier.contains(Modifier::BOLD));
                }
            }
        }
    }

    transcript.settle_tool_result("c2", calls[1], &display(""), ToolStatus::Succeeded, 0.0);
    for _ in 0..2 {
        for (id, title) in [("c1", calls[0]), ("c2", calls[1])] {
            transcript.push_tool_output_chunk(id, title, "late", transcript_ctx("", 0).now);
            transcript.settle_tool_result(
                id,
                title,
                &display("duplicate"),
                ToolStatus::Succeeded,
                0.0,
            );
        }
    }
    transcript.reconcile_tool_calls(&calls.map(String::from));
    transcript.finish_turn(TurnEnding::Completed);
    assert!(transcript.calls.is_empty());
    assert_eq!(
        transcript_rows(&transcript),
        vec![
            "» hi",
            "",
            "◇ Bash(command=one)  <1s",
            "    output",
            "",
            "◇ Bash(command=two)  <1s"
        ]
    );
    for line in transcript.scrollable.visible_lines() {
        if line.to_string().starts_with("◇ ") {
            assert_eq!(line.spans[0].style.fg, Some(DEFAULT_THEME.subtle));
            assert_eq!(line.spans[1].style.fg, Some(DEFAULT_THEME.text));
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
            live.trim_to(rows, 80);
            assert_eq!(live.desired_height(80, &input_ctx("", 0)), rows, "{name}");
        }
        if clear {
            live.clear();
            assert!(live.is_empty(), "{name}");
            assert_eq!(live.desired_height(80, &input_ctx("", 0)), 0, "{name}");
            live.push_text("fresh\n");
            assert_eq!(live.desired_height(80, &input_ctx("", 0)), 1, "{name}");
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
fn autonomous_tool_commit_preserves_response_order_and_later_turn_boundary() {
    let mut transcript = TranscriptWidget::new();
    transcript.push_response("before");
    transcript.push_tool_output_chunk("c1", "Bash(run)", "output", transcript_ctx("", 0).now);
    transcript.settle_tool_result(
        "c1",
        "Bash(run)",
        &display("output"),
        ToolStatus::Succeeded,
        0.0,
    );
    transcript.push_response("after");
    assert!(!transcript.has_current_turn());
    assert!(transcript.calls.is_empty());
    transcript.finish_turn(TurnEnding::Completed);

    let lines: Vec<String> = transcript_rows(&transcript);
    assert_eq!(
        lines,
        vec!["before", "", "◇ Bash(run)  <1s", "    output", "", "after"]
    );
    transcript.submit_prompt("later correction".into());
    transcript.clear_current_turn();
    assert_eq!(transcript_rows(&transcript), lines);
}

#[test]
fn autonomous_pending_tools_reconcile_without_prompt() {
    let mut transcript = TranscriptWidget::new();
    transcript.push_tool_output_chunk(
        "c1",
        "Bash(run)",
        "retained output",
        transcript_ctx("", 0).now,
    );
    let pending = "Read(a/long/path/to/a/pending/file/that/has/no/live/output.rs)";
    transcript.reconcile_tool_calls(&["Bash(run)".into(), pending.into()]);
    transcript.finalize(100);
    assert!(!transcript.has_current_turn());
    transcript.finish_turn(TurnEnding::Completed);
    let lines: Vec<String> = transcript_rows(&transcript);
    assert_eq!(
        lines,
        vec![
            "◇ Bash(run)  no result",
            "    retained output",
            "",
            &format!("◇ {pending}")
        ]
    );
    assert!(transcript.calls.is_empty());
    for width in [30, 100] {
        transcript.finalize(width);
        let ctx = transcript_ctx("", 0);
        let area = Rect::new(0, 0, width, transcript.desired_height(width, &ctx));
        let mut buffer = Buffer::empty(area);
        transcript.render(area, &mut buffer, &ctx);
        let rows = rendered_rows(&buffer, width, area.height);
        assert_eq!(
            rows.iter().filter(|row| row.contains("Read(")).count(),
            1,
            "{rows:?}"
        );
        let index = rows.iter().position(|row| row.contains("Read(")).unwrap();
        assert_eq!(index + 1, rows.len(), "{rows:?}");
        assert!(!rows[index].contains("no result"), "{rows:?}");
        assert!(!rows[index].contains("interrupted"), "{rows:?}");
        if width == 30 {
            assert!(rows[index].contains('…'), "{rows:?}");
        } else {
            assert!(rows[index].contains(pending), "{rows:?}");
        }
        assert!(
            rows.iter().any(|row| row.contains("Bash(run)  no result")),
            "{rows:?}"
        );
        assert!(
            rows.iter().any(|row| row.contains("retained output")),
            "{rows:?}"
        );
        assert!(rows[index - 1].trim().is_empty(), "{rows:?}");
    }
}

#[test]
fn turn_complete_after_commit_does_not_duplicate_tool() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("answer");

    // ToolResult arrives before the TurnComplete that seeds the list.
    transcript.settle_tool_result(
        "g1",
        "Grep(pattern=\"fn main\")",
        &display(""),
        ToolStatus::Succeeded,
        0.0,
    );
    let calls = vec!["Grep(pattern=\"fn main\")".to_string()];
    transcript.reconcile_tool_calls(&calls);
    transcript.finish_turn(TurnEnding::Completed);

    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert_eq!(
        text.iter()
            .filter(|l| *l == "◇ Grep(pattern=\"fn main\")  <1s")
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
    transcript.settle_tool_result(
        "g1",
        "Grep(pattern=\"fn main\")",
        &display(""),
        ToolStatus::Succeeded,
        0.0,
    );

    // A later agent-loop iteration must not wipe the still-uncommitted
    // Bash call from the first iteration.
    let second = vec!["Glob(pattern=\"*.rs\")".to_string()];
    transcript.reconcile_tool_calls(&second);
    transcript.finish_turn(TurnEnding::Completed);

    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert_eq!(
        text.iter()
            .filter(|l| *l == "◇ Grep(pattern=\"fn main\")  <1s")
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
fn finish_turn_orders_prompt_tools_and_response() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.settle_tool_result("g1", "grep", &display(""), ToolStatus::Succeeded, 0.0);
    transcript.settle_tool_result("r1", "read", &display(""), ToolStatus::Succeeded, 0.0);
    transcript.push_response("answer");
    transcript.settle_tool_result(
        "b1",
        "bash",
        &display("output\n"),
        ToolStatus::Succeeded,
        0.0,
    );
    transcript.finish_turn(TurnEnding::Completed);

    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    assert_eq!(
        text,
        vec![
            "» hi".to_string(),
            "".to_string(),
            "◇ grep  <1s".to_string(),
            "◇ read  <1s".to_string(),
            "".to_string(),
            "answer".to_string(),
            "".to_string(),
            "◇ bash  <1s".to_string(),
            "    output".to_string(),
        ]
    );
}

#[test]
fn non_streaming_tool_seals_accumulated_text_before_inserting_block() {
    let mut transcript = TranscriptWidget::new();
    transcript.submit_prompt("hi".to_string());
    transcript.push_response("pre-tool text");
    // Non-streaming: settle_tool_result with no prior chunk.
    transcript.settle_tool_result(
        "r1",
        "Read(file_path=\"x\")",
        &display(""),
        ToolStatus::Succeeded,
        0.0,
    );
    transcript.push_response("post-tool text");
    let calls = vec!["Read(file_path=\"x\")".to_string()];
    transcript.reconcile_tool_calls(&calls);
    transcript.finish_turn(TurnEnding::Completed);

    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    let pre = text.iter().position(|l| l.contains("pre-tool")).unwrap();
    let read = text
        .iter()
        .position(|l| l == "◇ Read(file_path=\"x\")  <1s")
        .unwrap();
    let post = text.iter().position(|l| l.contains("post-tool")).unwrap();
    assert!(
        pre < read && read < post,
        "pre-tool text must appear before the ◇ Read block: {text:?}"
    );
}

#[test]
fn silent_live_tool_renders_in_one_row_with_empty_fifo() {
    let ctx = transcript_ctx("", 0);
    let mut transcript = TranscriptWidget::new();
    transcript.push_tool_output_chunk("t1", "Bash(command=\"one\")", "", transcript_ctx("", 0).now);

    let area = Rect::new(0, 0, 40, 1);
    assert!(LiveAreaWidget::take_overflow(&mut transcript, 1, 40, &ctx).is_empty());

    let mut buf = Buffer::empty(area);
    LiveAreaWidget::render(&mut transcript, area, &mut buf, &ctx);
    let rows = rendered_rows(&buf, 40, 1);
    assert_eq!(rows[0].trim(), &live_title("Bash(command=\"one\")  <1s"));
}

#[test]
fn multi_tool_render_clamped_to_area_keeps_fifo_row() {
    let ctx = transcript_ctx("", 0);
    let calls = ["Bash(command=\"one\")", "Bash(command=\"two\")"];
    for cols in [40, 16] {
        // Each viewport starts fresh because rendering trims the live body tail.
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".to_string());
        transcript.push_tool_output_chunk("t1", calls[0], "", transcript_ctx("", 0).now);
        transcript.push_tool_output_chunk("t2", calls[1], "", transcript_ctx("", 0).now);
        for i in 0..5 {
            transcript.push_tool_output_chunk(
                "t1",
                calls[0],
                &format!("one {i}\n"),
                transcript_ctx("", 0).now,
            );
        }
        LiveAreaWidget::finalize(&mut transcript, cols);

        let area = Rect::new(0, 0, cols, 7);
        let mut buf = Buffer::empty(area);
        LiveAreaWidget::render(&mut transcript, area, &mut buf, &ctx);
        let visible = rendered_rows(&buf, cols, 7);
        assert_eq!(
            visible.iter().filter(|row| row.contains("» hi")).count(),
            1,
            "prompt must survive once: {visible:?}"
        );
        let titles: Vec<_> = visible
            .iter()
            .filter(|row| row.contains(spinner_frame(ctx.now)))
            .collect();
        assert_eq!(titles.len(), 2, "{visible:?}");
        if cols == 40 {
            for title in calls {
                assert_eq!(titles.iter().filter(|row| row.contains(title)).count(), 1);
            }
        } else {
            assert!(titles.iter().all(|row| row.contains('…')), "{visible:?}");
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
        let before = transcript.calls[0].body().rendered_lines();
        let desired = transcript.desired_height(cols, &ctx);
        let _ = transcript.desired_height(9, &ctx);
        assert_eq!(transcript.desired_height(cols, &ctx), desired);
        assert_eq!(transcript.calls[0].body().rendered_lines(), before);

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
        transcript.push_tool_output_chunk("a", "first", "body\n\n", transcript_ctx("", 0).now);
        transcript.push_tool_output_chunk("b", "second", "", transcript_ctx("", 0).now);
        LiveAreaWidget::finalize(&mut transcript, 40);
        assert!(transcript.take_overflow(height, 40, &ctx).is_empty());
        let area = Rect::new(0, 0, 40, height);
        let mut buf = Buffer::empty(area);
        LiveAreaWidget::render(&mut transcript, area, &mut buf, &ctx);
        let rows = rendered_rows(&buf, 40, height);
        assert!(rows[0].contains("» hi"), "{rows:?}");
        assert!(
            rows.iter().any(|row| row.contains(&live_title("first"))),
            "{rows:?}"
        );
        assert!(
            rows.last().unwrap().contains(&live_title("second")),
            "{rows:?}"
        );
    }
}

#[test]
fn turn_end_tool_titles_and_retained_live_output_cases() {
    let ctx = transcript_ctx("", 0);
    for (name, live, call, ending, title, marker_fg, title_fg) in [
        (
            "never_started_completed",
            false,
            "Bash(run)",
            TurnEnding::Completed,
            "◇ Bash(run)",
            DEFAULT_THEME.subtle,
            DEFAULT_THEME.text,
        ),
        (
            "never_started_cut_short",
            false,
            "Bash(run)",
            TurnEnding::CutShort,
            "◇ Bash(run)  interrupted",
            DEFAULT_THEME.danger,
            DEFAULT_THEME.danger,
        ),
        (
            "live_completed",
            true,
            "Bash(run)",
            TurnEnding::Completed,
            "◇ Bash(run)  no result",
            DEFAULT_THEME.subtle,
            DEFAULT_THEME.text,
        ),
        (
            "live_cut_short",
            true,
            "Bash(run)",
            TurnEnding::CutShort,
            "◇ Bash(run)  interrupted",
            DEFAULT_THEME.danger,
            DEFAULT_THEME.danger,
        ),
    ] {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("hi".into());
        transcript.reconcile_tool_calls(&[call.into()]);
        if live {
            transcript.push_tool_output_chunk(
                "c1",
                call,
                "zero\none\ntwo\nthree\nfour\nfive\nsix\n",
                transcript_ctx("", 0).now,
            );
            LiveAreaWidget::finalize(&mut transcript, 60);
            let short = Rect::new(0, 0, 60, 3);
            transcript.render(short, &mut Buffer::empty(short), &ctx);
        }
        transcript.finish_turn(ending);
        let mut expected = vec!["» hi", "", title];
        if live {
            expected.extend(["    two", "    three", "    four", "    five", "    six"]);
        }
        assert_eq!(transcript_rows(&transcript), expected, "{name}");
        for width in [60, 32, 60] {
            LiveAreaWidget::finalize(&mut transcript, width);
            let height = transcript.desired_height(width, &ctx);
            let area = Rect::new(0, 0, width, height);
            let mut buf = Buffer::empty(area);
            transcript.render(area, &mut buf, &ctx);
            let rows = rendered_rows(&buf, width, height);
            assert!(
                !rows
                    .iter()
                    .any(|row| row.trim().starts_with(spinner_frame(ctx.now))),
                "{name}, width={width}: {rows:?}"
            );
            let y = rows.iter().position(|row| row.trim() == title).unwrap();
            for x in 1..1 + title.chars().count() as u16 {
                let expected = if x < 3 { marker_fg } else { title_fg };
                assert_eq!(
                    buf[(x, y as u16)].fg,
                    expected,
                    "{name}, width={width}, x={x}"
                );
            }
        }
    }
}

#[test]
fn live_calls_keep_start_order_after_middle_call_finishes() {
    let mut transcript = TranscriptWidget::new();
    for id in ["z", "a", "m"] {
        transcript.push_tool_output_chunk(id, id, "", transcript_ctx("", 0).now);
    }
    assert_eq!(
        render_transcript_rows(&mut transcript),
        [
            live_title("z  <1s"),
            live_title("a  <1s"),
            live_title("m  <1s")
        ]
    );
    transcript.settle_tool_result("a", "a", &display(""), ToolStatus::Succeeded, 0.0);
    assert_eq!(
        render_transcript_rows(&mut transcript),
        ["◇ a  <1s", &live_title("z  <1s"), &live_title("m  <1s")]
    );
}

#[test]
fn title_only_completion_seals_once_and_commits_unified_history() {
    let mut transcript = TranscriptWidget::new();
    let corr = CorrId::new().with_task("1.ab").with_launch("l");
    let context = EventContext {
        task_kind: Some("Scout".into()),
        ..Default::default()
    };
    let event = EventKind::TurnComplete {
        turn: 1,
        text: String::new(),
        tool_calls: vec![],
        stats: None,
        totals: None,
        invocation_totals: None,
    };
    transcript.push_response("before");
    transcript.push_tool_output_chunk("l", "Task(find)", "", transcript_ctx("", 0).now);
    assert!(transcript.apply_task_event(&corr, &context, &event));
    assert!(transcript.response_is_empty());
    assert!(render_transcript_rows(&mut transcript)
        .iter()
        .any(|row| row == &live_title("Task(find)  <1s")));
    transcript.push_response("after");
    assert!(transcript.apply_task_event(&corr, &context, &event));
    assert_eq!(transcript.response_accumulator(), "after");
    transcript.settle_tool_result("l", "Task(find)", &display(""), ToolStatus::Succeeded, 0.0);
    let rows = render_transcript_rows(&mut transcript);
    let scout_rows: Vec<_> = rows
        .iter()
        .filter(|row| row.contains("Task(find)"))
        .collect();
    assert_eq!(scout_rows.len(), 1, "{rows:?}");
    assert_eq!(scout_rows[0], "◇ Task(find)  <1s  0 calls");
    assert!(transcript.apply_task_event(&corr, &context, &event));
    assert_eq!(render_transcript_rows(&mut transcript), rows);
}

#[test]
fn background_worker_stays_live_across_turns_until_finished() {
    for worker_starts_first in [false, true] {
        let mut transcript = TranscriptWidget::new();
        transcript.submit_prompt("start".into());
        let corr = CorrId::new().with_task("1.worker").with_launch("L");
        let context = EventContext::default();
        let worker_call = EventKind::ToolOutputChunk {
            id: "read".into(),
            name: "Read".into(),
            call: "Read(file)".into(),
            text: String::new(),
        };
        if worker_starts_first {
            transcript.apply_task_event(&corr, &context, &worker_call);
        }
        transcript.settle_tool_result(
            "L",
            "Task(find)",
            &display("task://job"),
            ToolStatus::Running,
            0.0,
        );
        if worker_starts_first {
            assert!(transcript.has_live_call_row());
        } else {
            assert!(!transcript.has_live_call_row());
            transcript.apply_task_event(&corr, &context, &worker_call);
        }
        transcript.apply_task_event(
            &corr,
            &context,
            &EventKind::TurnComplete {
                turn: 1,
                text: "answer".into(),
                tool_calls: Vec::new(),
                stats: None,
                totals: None,
                invocation_totals: None,
            },
        );
        transcript.reconcile_tool_calls(&["Task(find)".into()]);
        transcript.finish_turn(TurnEnding::Completed);
        transcript.clear_tool_output();
        transcript.submit_prompt("next".into());
        assert!(transcript.has_live_call_row());
        assert!(render_transcript_rows(&mut transcript).contains(&live_title("Task(find)")));
        let launch_rows = transcript_rows(&transcript);
        assert_eq!(
            launch_rows
                .iter()
                .filter(|row| row.starts_with("◇ Task(find)"))
                .count(),
            1
        );
        assert_eq!(
            launch_rows
                .iter()
                .filter(|row| row.contains("task://job"))
                .count(),
            1
        );
        assert!(!launch_rows.iter().any(|row| row.contains("no result")));

        transcript.apply_task_event(
            &corr,
            &context,
            &EventKind::TaskFinished {
                outcome: TaskOutcome::Succeeded,
            },
        );
        assert!(!transcript.has_live_call_row());
        let rows = render_transcript_rows(&mut transcript);
        assert_eq!(
            rows.iter()
                .filter(|row| *row == "◇ Task(find)  1 call")
                .count(),
            1
        );
        assert_eq!(rows.iter().filter(|row| *row == "answer").count(), 1);
        assert_eq!(
            rows.iter().filter(|row| row.contains("task://job")).count(),
            1
        );
        transcript.apply_task_event(&corr, &context, &worker_call);
        assert_eq!(render_transcript_rows(&mut transcript), rows);
        assert!(!transcript.has_live_call_row());
    }
}

#[test]
fn background_worker_unsuccessful_outcomes_settle_with_failed_titles() {
    for (outcome, note, finishes_first) in [
        (TaskOutcome::Failed, "failed", true),
        (TaskOutcome::Cancelled, "cancelled", false),
    ] {
        let mut transcript = TranscriptWidget::new();
        let corr = CorrId::new().with_task("1.worker").with_launch("L");
        let context = EventContext::default();
        let event = EventKind::TaskFinished { outcome };
        if finishes_first {
            transcript.apply_task_event(&corr, &context, &event);
            assert!(transcript_rows(&transcript).is_empty());
        }
        transcript.settle_tool_result(
            "L",
            "Task(find)",
            &display("task://job"),
            ToolStatus::Running,
            0.0,
        );
        if !finishes_first {
            transcript.apply_task_event(&corr, &context, &event);
        }
        assert!(!transcript.has_live_call_row());
        let ctx = transcript_ctx("", 0);
        LiveAreaWidget::finalize(&mut transcript, 60);
        let height = transcript.desired_height(60, &ctx);
        let area = Rect::new(0, 0, 60, height);
        let mut buf = Buffer::empty(area);
        transcript.render(area, &mut buf, &ctx);
        let rows = rendered_rows(&buf, 60, height);
        let title = format!("◇ Task(find)  {note}  0 calls");
        let y = rows.iter().position(|row| row.trim() == title).unwrap();
        assert_eq!(rows.iter().filter(|row| row.trim() == title).count(), 1);
        assert_eq!(
            rows.iter()
                .filter(|row| row.trim() == "◇ Task(find)  <1s")
                .count(),
            1
        );
        let launch = rows
            .iter()
            .position(|row| row.contains("task://job"))
            .unwrap();
        assert_eq!(
            rows.iter().filter(|row| row.contains("task://job")).count(),
            1
        );
        assert!(launch < y);
        for x in 1..1 + title.chars().count() as u16 {
            assert_eq!(buf[(x, y as u16)].fg, DEFAULT_THEME.danger);
        }
        let settled = transcript_rows(&transcript);
        transcript.apply_task_event(&corr, &context, &event);
        assert_eq!(transcript_rows(&transcript), settled);
        assert!(!transcript.has_live_call_row());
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

    transcript.push_tool_output_chunk(
        "c2",
        "Bash(command=\"two\")",
        "two-body\n",
        transcript_ctx("", 0).now,
    );
    transcript.settle_tool_result(
        "c2",
        "Bash(command=\"two\")",
        &display("two-body\n"),
        ToolStatus::Succeeded,
        0.0,
    );
    transcript.push_tool_output_chunk(
        "c1",
        "Bash(command=\"one\")",
        "one-body\n",
        transcript_ctx("", 0).now,
    );
    transcript.settle_tool_result(
        "c1",
        "Bash(command=\"one\")",
        &display("one-body\n"),
        ToolStatus::Succeeded,
        0.0,
    );
    transcript.finish_turn(TurnEnding::Completed);

    let text: Vec<String> = transcript
        .scrollable
        .visible_lines()
        .iter()
        .map(|l| l.to_string())
        .collect();
    let two = text
        .iter()
        .position(|l| l == "◇ Bash(command=\"two\")  <1s")
        .unwrap();
    let one = text
        .iter()
        .position(|l| l == "◇ Bash(command=\"one\")  <1s")
        .unwrap();
    assert!(
        two < one,
        "commit order follows tool-result order: {text:?}"
    );
    assert_eq!(text[two + 1], "    two-body");
    assert_eq!(text[one + 1], "    one-body");
}
