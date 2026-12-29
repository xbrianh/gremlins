use super::*;
use ratatui::{
    backend::TestBackend,
    buffer::Cell,
    style::{Color, Modifier},
};
use serde_json::{json, Value};

#[derive(Clone, Copy, Debug)]
enum DrawingPath {
    SessionChat,
    Execution,
    Watch,
}

fn record(event: Value) -> Value {
    let record = json!({
        "ts": 1, "seq": 1,
        "corr_id": "r:run:s:review:x:execution:y:exec",
        "event": event,
    });
    gremlins::log_record::LogRecord::from_value(&record).unwrap();
    record
}

fn paint_event(path: DrawingPath, app: &mut App, live: &mut LiveArea<TestBackend>, event: Value) {
    let record = record(event);
    match path {
        DrawingPath::SessionChat => {
            session_chat_events::apply_session_chat_event(
                app,
                live,
                &mut session_chat_events::SessionChatInterrupt::default(),
                gremlins::log_record::LogRecord::from_value(&record)
                    .unwrap()
                    .event,
                Some("current".into()),
                None,
                None,
            )
            .unwrap();
        }
        DrawingPath::Execution => {
            {
                let target = app.selected_target.clone();
                apply_attachment_frame(
                    app,
                    live,
                    &mut Attachment::default(),
                    AttachmentFrame {
                        target,
                        value: record,
                    },
                );
            };
        }
        DrawingPath::Watch => {
            live.runs_view_mut()
                .unwrap()
                .push_stream_line(record.to_string());
        }
    }
    screen_app::compose(live, app, None).unwrap();
}

// All needles are ASCII, so character positions are also terminal-cell offsets.
fn painted_text(live: &LiveArea<TestBackend>, needle: &str) -> Vec<Cell> {
    let buffer = live.backend().buffer();
    for row in buffer.content.chunks(buffer.area.width as usize) {
        let text: String = row.iter().map(|cell| cell.symbol()).collect();
        if let Some(byte) = text.find(needle) {
            let start = text[..byte].chars().count();
            return row[start..start + needle.len()].to_vec();
        }
    }
    panic!("missing painted text {needle:?}: {buffer:?}");
}

fn assert_completed(live: &LiveArea<TestBackend>, title: &str, color: Color) {
    let buffer = live.backend().buffer();
    let row = buffer
        .content
        .chunks(buffer.area.width as usize)
        .find(|row| {
            row.iter()
                .map(|cell| cell.symbol())
                .collect::<String>()
                .contains(title)
        })
        .expect("completed title must be painted");
    let marker = row
        .iter()
        .find(|cell| cell.symbol() == "◇")
        .expect("completed title must have a painted diamond marker");
    assert_eq!(marker.fg, color, "marker for {title}");
    for cell in painted_text(live, title) {
        assert_eq!(cell.fg, color, "title {title}");
        assert!(
            cell.modifier.contains(Modifier::ITALIC),
            "title {title}: {cell:?}"
        );
    }
}

#[test]
fn tool_status_is_painted_across_session_execution_and_inline_watch() {
    use theme::DEFAULT_THEME;

    for path in [
        DrawingPath::SessionChat,
        DrawingPath::Execution,
        DrawingPath::Watch,
    ] {
        for (status, color) in [
            ("failed", DEFAULT_THEME.danger),
            ("succeeded", DEFAULT_THEME.subtle),
        ] {
            let mut app = App::new("test-project".to_owned());
            let mut live = LiveArea::with_backend(TestBackend::new(100, 40), 100, 40);
            match path {
                DrawingPath::SessionChat => {
                    app.conversations.begin_session_chat_turn("current".into());
                    live.bind_target(&app.selected_target);
                    live.submit_prompt("check tool status".into());
                }
                DrawingPath::Execution => {
                    screen_app::select_conversation(&mut live, &mut app, Target::from_run("run"));
                    live.submit_prompt("check tool status".into());
                }
                DrawingPath::Watch => {
                    app.show_runs();
                    live.show_runs();
                    app.watch_following = Some("run".into());
                    app.watch_tree = Some(stage_tree::StageTree::new("run".into()));
                }
            }

            // Execution commits streamed output, whereas session chat can reconcile it
            // from ToolResult. Seed both through their real event routes.
            if !matches!(path, DrawingPath::Watch) {
                paint_event(
                    path,
                    &mut app,
                    &mut live,
                    json!({
                        "type": "tool_output_chunk", "id": "call-1", "name": "Bash",
                        "call": "Bash(check)", "text": "retained body",
                    }),
                );
            }
            paint_event(
                path,
                &mut app,
                &mut live,
                json!({
                    "type": "tool_result", "id": "call-1", "name": "Bash",
                    "call": "Bash(check)", "output": "retained body", "status": status,
                }),
            );
            let title = if matches!(path, DrawingPath::Watch) {
                "Bash retained body"
            } else {
                "Bash(check)"
            };
            assert_completed(&live, title, color);
        }
    }
}
