use super::*;
use crate::tui::motif::spinner_frame;
use chrono::{DateTime, Duration, Utc};
use gremlins::events::{CorrId, DisplayEnd};

#[test]
fn narrow_titles_keep_facts_and_activity_settles_to_the_answer_head() {
    let mut transcript = TranscriptWidget::new();
    let call = "Task(Scout: Find all callers of resolve across the entire repository)";
    transcript.push_tool_output_chunk("launch", call, "", DateTime::UNIX_EPOCH);
    let corr = CorrId::new().with_task("1.ab").with_launch("launch");
    let context = EventContext {
        model: Some("m".into()),
        ..Default::default()
    };
    for event in [
        EventKind::ToolOutputChunk {
            id: "1.ab.read".into(),
            name: "Read".into(),
            call: "Read(file)".into(),
            text: "hidden".into(),
        },
        EventKind::TurnComplete {
            turn: 1,
            text: String::new(),
            tool_calls: vec![],
            stats: Some(
                serde_json::from_value(
                    serde_json::json!({"turn":1,"prompt_tokens":1200,"completion_tokens":30}),
                )
                .unwrap(),
            ),
            totals: None,
            invocation_totals: None,
        },
    ] {
        assert!(transcript.apply_task_event(&corr, &context, &event));
    }
    transcript.finalize(65);
    let mut ctx = crate::tui::widgets::test_support::input_ctx("", 0);
    ctx.now = DateTime::UNIX_EPOCH + Duration::seconds(12);
    let area = Rect::new(0, 0, 65, transcript.desired_height(65, &ctx));
    let mut buffer = Buffer::empty(area);
    transcript.render(area, &mut buffer, &ctx);
    let rows = crate::tui::widgets::test_support::rendered_rows(&buffer, 65, area.height);
    let titles: Vec<_> = rows
        .iter()
        .filter(|row| row.contains(spinner_frame(ctx.now)))
        .collect();
    assert_eq!(titles.len(), 1, "{rows:?}");
    let title = titles[0];
    assert!(title.contains('…'), "{title}");
    for fact in ["(m)", "↑1.2k", "↓30", "12s"] {
        assert!(title.contains(fact), "{title}");
    }
    let title_index = rows
        .iter()
        .position(|row| row.contains(spinner_frame(ctx.now)))
        .unwrap();
    assert!(rows[title_index + 1].contains("▸ Read(file)"), "{rows:?}");
    let oversized_context = EventContext {
        model: Some("model-with-facts-that-exceed-the-entire-narrow-title-budget".into()),
        ..Default::default()
    };
    transcript.apply_task_event(
        &corr,
        &oversized_context,
        &EventKind::StreamChunk {
            text: String::new(),
        },
    );
    for width in [40, 200] {
        let rows = render_rows(&mut transcript, width);
        let index = rows
            .iter()
            .position(|row| row.contains(spinner_frame(DateTime::UNIX_EPOCH)))
            .unwrap();
        assert!(rows[index + 1].contains("▸ Read(file)"), "{rows:?}");
        assert_eq!(rows[index].contains('…'), width == 40, "{rows:?}");
        if width == 200 {
            assert!(rows[index].contains(call), "{rows:?}");
        }
    }
    transcript.apply_task_event(
        &corr,
        &context,
        &EventKind::StreamChunk {
            text: String::new(),
        },
    );
    transcript.finalize(65);
    let display = ToolDisplay::new(
        "**Answer**\n\nfirst\n\nsecond\n\nthird\n\nlast",
        DisplayEnd::Start,
        Some("finished".into()),
    );
    transcript.settle_tool_result("launch", call, &display, ToolStatus::Succeeded, 3.2);
    let lines = transcript.scrollable.visible_lines();
    let title = lines[0].to_string();
    assert!(title.contains('…'), "{title}");
    assert!(title.ends_with("  finished  1 call"), "{title}");
    for fact in ["(m)", "↑1.2k", "↓30", "3s"] {
        assert!(title.contains(fact), "{title}");
    }
    assert!(title.as_str().cell_width() <= 64);
    let body = lines
        .iter()
        .skip(1)
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(body.contains("Answer"), "{body}");
    assert!(!body.contains("**") && !body.contains("last"), "{body}");
    for width in [40, 200] {
        let rows = render_rows(&mut transcript, width);
        let index = rows.iter().position(|row| row.contains('◇')).unwrap();
        assert!(rows[index + 1].contains("Answer"), "{rows:?}");
        assert!(rows[index].contains("  1 call"), "{rows:?}");
        assert_eq!(rows[index].contains('…'), width == 40, "{rows:?}");
        if width == 200 {
            assert!(rows[index].contains(call), "{rows:?}");
            assert!(rows[index].contains("finished"), "{rows:?}");
        }
    }
}

fn render_rows(transcript: &mut TranscriptWidget, width: u16) -> Vec<String> {
    transcript.finalize(width);
    let mut ctx = crate::tui::widgets::test_support::input_ctx("", 0);
    ctx.now = DateTime::UNIX_EPOCH;
    let area = Rect::new(0, 0, width, transcript.desired_height(width, &ctx));
    let mut buffer = Buffer::empty(area);
    transcript.render(area, &mut buffer, &ctx);
    crate::tui::widgets::test_support::rendered_rows(&buffer, width, area.height)
}

#[test]
fn live_tool_time_advances_without_output_and_settles_to_reported_duration() {
    let mut transcript = TranscriptWidget::new();
    let start = DateTime::UNIX_EPOCH;
    transcript.push_tool_output_chunk("sleep", "Bash(sleep)", "", start);
    for (seconds, elapsed) in [(12, "12s"), (65, "1m05s")] {
        let now = start + Duration::seconds(seconds);
        let rows = render_rows_at(&mut transcript, now);
        let title = rows
            .iter()
            .find(|row| row.contains(spinner_frame(now)))
            .unwrap();
        assert!(
            title.contains(&format!("Bash(sleep)  {elapsed}")),
            "{rows:?}"
        );
    }
    transcript.settle_tool_result(
        "sleep",
        "Bash(sleep)",
        &ToolDisplay::new("", DisplayEnd::End, None),
        ToolStatus::Succeeded,
        3.2,
    );
    let rows = render_rows_at(&mut transcript, start + Duration::seconds(90));
    let title = rows.iter().find(|row| row.contains('◇')).unwrap();
    assert!(title.contains("Bash(sleep)  3s"), "{rows:?}");
}

#[test]
fn worker_only_task_has_no_live_time_and_settles_to_reported_duration() {
    let mut transcript = TranscriptWidget::new();
    let corr = CorrId::new().with_task("1.ab").with_launch("launch");
    assert!(transcript.apply_task_event(
        &corr,
        &EventContext {
            model: Some("m".into()),
            ..Default::default()
        },
        &EventKind::StreamChunk {
            text: "Working".into()
        },
    ));
    for seconds in [12, 65] {
        let now = DateTime::UNIX_EPOCH + Duration::seconds(seconds);
        let rows = render_rows_at(&mut transcript, now);
        let title = rows
            .iter()
            .find(|row| row.contains(spinner_frame(now)))
            .unwrap();
        assert_eq!(
            title.trim(),
            format!("{}  (m)", spinner_frame(now)),
            "{rows:?}"
        );
    }
    transcript.settle_tool_result(
        "launch",
        "Task(Scout)",
        &ToolDisplay::new("Answer", DisplayEnd::End, None),
        ToolStatus::Succeeded,
        65.4,
    );
    let rows = render_rows_at(
        &mut transcript,
        DateTime::UNIX_EPOCH + Duration::seconds(90),
    );
    let title = rows.iter().find(|row| row.contains('◇')).unwrap();
    assert!(
        title.contains("Task(Scout) (m)  1m05s  0 calls"),
        "{rows:?}"
    );
}

fn render_rows_at(transcript: &mut TranscriptWidget, now: DateTime<Utc>) -> Vec<String> {
    let width = 80;
    transcript.finalize(width);
    let mut ctx = crate::tui::widgets::test_support::input_ctx("", 0);
    ctx.now = now;
    let area = Rect::new(0, 0, width, transcript.desired_height(width, &ctx));
    let mut buffer = Buffer::empty(area);
    transcript.render(area, &mut buffer, &ctx);
    crate::tui::widgets::test_support::rendered_rows(&buffer, width, area.height)
}

#[test]
fn live_call_animates_its_title_prefix() {
    let mut row = CallRow::new("read", "Read(file)");
    let mut prefixes = Vec::new();
    for millis in [0, 200] {
        let mut ctx = crate::tui::widgets::test_support::input_ctx("", 0);
        ctx.now = DateTime::UNIX_EPOCH + Duration::milliseconds(millis);
        let area = Rect::new(0, 0, 40, 1);
        let mut buffer = Buffer::empty(area);
        row.render(area, &mut buffer, &ctx);
        assert_eq!(buffer[(0, 0)].symbol(), spinner_frame(ctx.now));
        assert_eq!(buffer[(0, 0)].fg, DEFAULT_THEME.chrome);
        prefixes.push(buffer[(0, 0)].symbol().to_owned());
    }
    assert_ne!(prefixes[0], prefixes[1]);
}

#[test]
fn committed_titles_fit_marker_only_widths() {
    for (status, color) in [
        (ToolStatus::Succeeded, DEFAULT_THEME.subtle),
        (ToolStatus::Failed, DEFAULT_THEME.danger),
    ] {
        let (title, _) = CallRow::new("read", "Read(file)").settle(
            "Read(file)",
            &ToolDisplay::new("", DisplayEnd::End, None),
            status,
            1.0,
            40,
        );
        for (width, expected) in [(0, ""), (1, "◇"), (2, "◇ ")] {
            let line = title.line(width);
            assert_eq!(line.to_string(), expected);
            assert_eq!(line.width(), width as usize);
            let area = Rect::new(0, 0, 2, 1);
            let mut buffer = Buffer::empty(area);
            ratatui::widgets::Widget::render(line, area, &mut buffer);
            for x in 0..width {
                assert_eq!(buffer[(x, 0)].fg, color);
            }
        }
    }
}
