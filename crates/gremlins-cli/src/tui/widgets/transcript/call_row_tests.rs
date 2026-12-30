use super::*;
use gremlins::events::{CorrId, DisplayEnd};

#[test]
fn narrow_titles_keep_facts_and_activity_settles_to_the_answer_head() {
    let mut transcript = TranscriptWidget::new();
    let call = "Task(Scout: Find all callers of resolve across the entire repository)";
    transcript.push_tool_output_chunk("launch", call, "");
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
    let ctx = crate::tui::widgets::test_support::input_ctx("", 0);
    let area = Rect::new(0, 0, 65, transcript.desired_height(65, &ctx));
    let mut buffer = Buffer::empty(area);
    transcript.render(area, &mut buffer, &ctx);
    let rows = crate::tui::widgets::test_support::rendered_rows(&buffer, 65, area.height);
    let titles: Vec<_> = rows.iter().filter(|row| row.contains('◆')).collect();
    assert_eq!(titles.len(), 1, "{rows:?}");
    let title = titles[0];
    assert!(title.contains('…'), "{title}");
    for fact in ["(m)", "↑1.2k", "↓30"] {
        assert!(title.contains(fact), "{title}");
    }
    let title_index = rows.iter().position(|row| row.contains('◆')).unwrap();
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
        let index = rows.iter().position(|row| row.contains('◆')).unwrap();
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
        DisplayEnd::End,
        Some("finished".into()),
    );
    transcript.settle_tool_result("launch", call, &display, ToolStatus::Succeeded);
    let lines = transcript.scrollable.visible_lines();
    let title = lines[0].to_string();
    assert!(title.contains('…'), "{title}");
    assert!(title.ends_with("  finished  1 call"), "{title}");
    for fact in ["(m)", "↑1.2k", "↓30"] {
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
    let ctx = crate::tui::widgets::test_support::input_ctx("", 0);
    let area = Rect::new(0, 0, width, transcript.desired_height(width, &ctx));
    let mut buffer = Buffer::empty(area);
    transcript.render(area, &mut buffer, &ctx);
    crate::tui::widgets::test_support::rendered_rows(&buffer, width, area.height)
}
