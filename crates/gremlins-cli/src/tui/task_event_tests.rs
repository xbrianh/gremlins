use super::*;
use gremlins::events::{CorrId, EventContext, EventKind};
use ratatui::backend::TestBackend;
use serde_json::{json, Value};

#[derive(Clone, Copy)]
enum Path {
    Watch,
    Session,
}

struct Harness {
    path: Path,
    app: App,
    live: LiveArea<TestBackend>,
    target: Target,
}

impl Harness {
    fn new(path: Path) -> Self {
        let mut app = App::new();
        app.conversations.begin_session_chat_turn("turn".into());
        let target = app.session_chat_target();
        let mut live = LiveArea::with_backend(TestBackend::new(160, 80), 160, 80);
        screen_app::sync_app_state(&mut live, &app);
        Self {
            path,
            app,
            live,
            target,
        }
    }

    fn send(&mut self, task: Option<&str>, tool: Option<&str>, model: Option<&str>, event: Value) {
        let mut corr = CorrId::new();
        if let Some(task) = task {
            corr = corr.with_task(task);
        }
        if let Some(tool) = tool {
            corr = corr.with_launch(tool);
        }
        let context = EventContext {
            model: model.map(str::to_owned),
            task_kind: Some("Scout".into()),
        };
        let event: EventKind = serde_json::from_value(event).unwrap();
        match self.path {
            Path::Watch => {
                let frame = json!({
                    "ts": 1, "seq": 1, "corr_id": corr.to_string(),
                    "model": context.model, "task_kind": context.task_kind, "event": event
                });
                // A malformed record would bypass task routing and exercise the fallback instead.
                gremlins::log_record::LogRecord::from_value(&frame).unwrap();
                render_execution_frame(&mut self.live, &self.target, &frame);
            }
            Path::Session => apply_routed_chat_event(
                &mut self.app,
                &mut self.live,
                &mut SessionChatInterrupt::default(),
                event,
                Some("turn".into()),
                None,
                Some(crate::daemon_client::ChatContext {
                    corr_id: corr,
                    context,
                }),
            )
            .unwrap(),
        }
    }

    fn forward(&mut self, corr: &CorrId, model: Option<&str>, event: Value) {
        let frame = json!({
            "ts": 1, "seq": 1, "corr_id": corr.to_string(),
            "model": model, "task_kind": model.map(|_| "Scout"), "event": event
        });
        let (event, turn, route, context) =
            crate::daemon_client::chat::forward_frame(frame, "session").unwrap();
        apply_routed_chat_event(
            &mut self.app,
            &mut self.live,
            &mut SessionChatInterrupt::default(),
            event,
            turn,
            route,
            context,
        )
        .unwrap();
    }

    fn rows(&mut self) -> String {
        screen_app::compose(&mut self.live, &self.app, None).unwrap();
        let buffer = self.live.backend().buffer();
        (0..80)
            .map(|y| {
                (0..160)
                    .map(|x| buffer[(x, y)].symbol())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn response(&mut self) -> String {
        let mut text = String::new();
        self.live
            .with_target_transcript(&self.target, |transcript, _| {
                text = transcript.response_accumulator().to_owned();
            });
        text
    }

    fn assert_reasoning_empty(&mut self) {
        self.live
            .with_target_transcript(&self.target, |_, reasoning| {
                assert!(reasoning.is_empty());
                assert!(reasoning.title_is_empty());
            });
    }
}

fn top_task(path: Path) {
    let mut h = Harness::new(path);
    h.send(
        None,
        None,
        None,
        json!({"type":"stream_chunk", "text":"outer-before"}),
    );
    assert_eq!(h.response(), "outer-before");
    for (kind, text) in [
        ("stream_chunk", "task-progress"),
        ("reasoning_chunk", "task-thinking"),
    ] {
        h.send(
            Some("1.aaa"),
            Some("parent-id"),
            Some("test-model"),
            json!({"type":kind,"text":text}),
        );
        assert_eq!(h.response(), "", "task start must seal the outer response");
        h.assert_reasoning_empty();
        let rows = h.rows();
        assert!(rows.contains("outer-before"));
        assert!(rows.contains(text));
        assert!(rows.contains("Scout (test-model)"));
    }
    let stats = json!({"turn":1,"prompt_tokens":1200,"completion_tokens":30});
    let totals = json!({"turns":2,"prompt_tokens":2400,"completion_tokens":60});
    let usage = crate::presentation::usage_title_part(Some(&stats), Some(&totals));
    assert!(!usage.is_empty());
    h.send(
        Some("1.aaa"),
        Some("parent-id"),
        Some("test-model"),
        json!({
            "type":"turn_complete", "turn":1, "text":"task-final", "tool_calls":[],
            "stats":stats, "totals":totals
        }),
    );
    h.send(
        None,
        None,
        None,
        json!({"type":"tool_result","id":"parent-id","name":"Task",
            "call":"Task(scout)","output":"task-progress"}),
    );
    let title = format!("Scout (test-model)  {usage}");
    let committed = h.rows();
    assert_eq!(committed.matches(&title).count(), 1);
    assert_eq!(committed.matches("Scout").count(), 1);
    assert_eq!(committed.matches(&usage).count(), 1);
    assert_eq!(committed.matches("task-progress").count(), 1);
    assert_eq!(h.response(), "");
    h.assert_reasoning_empty();
    for kind in ["stream_chunk", "reasoning_chunk"] {
        // A committed task ignores late chunks, even without model metadata.
        h.send(
            Some("1.aaa"),
            Some("parent-id"),
            None,
            json!({"type":kind,"text":"task-later"}),
        );
        assert_eq!(h.rows(), committed);
        assert_eq!(h.response(), "");
        h.assert_reasoning_empty();
    }
    h.send(
        None,
        None,
        None,
        json!({"type":"stream_chunk","text":"outer-after"}),
    );
    assert_eq!(h.response(), "outer-after");
    let rows = h.rows();
    assert_eq!(rows.matches("outer-before").count(), 1);
    assert!(rows.find("outer-before").unwrap() < rows.find("task-progress").unwrap());
}

fn nested_task(path: Path) {
    let mut h = Harness::new(path);
    h.send(
        Some("1.aaa"),
        Some("parent-id"),
        None,
        json!({"type":"stream_chunk","text":"parent-progress"}),
    );
    for id in ["nested-id", "sibling-id"] {
        h.send(Some("1.aaa"), Some("parent-id"), None, json!({
            "type":"tool_output_chunk","id":format!("1.aaa.{id}"),"name":"Task","call":format!("Task({id})"),"text":format!("{id}-partial")
        }));
    }
    h.send(
        Some("1.aaa.2.bbb"),
        Some("nested-id"),
        Some("nested-model"),
        json!({
            "type":"reasoning_chunk","text":"nested-thinking"
        }),
    );
    let rows = h.rows();
    assert!(rows.contains("Scout (nested-model)"));
    assert!(rows.contains("nested-thinking"));
    h.send(Some("1.aaa"), Some("parent-id"), None, json!({
        "type":"tool_result","id":"1.aaa.nested-id","name":"Task","call":"Task(nested-id)","output":"nested-authoritative"
    }));
    let rows = h.rows();
    assert!(rows.contains("Scout (nested-model)"));
    let committed_text = match path {
        Path::Watch => "nested-thinking",
        Path::Session => "nested-authoritative",
    };
    assert!(rows.contains(committed_text));
    assert!(rows.contains("parent-progress"));
    assert!(rows.contains("sibling-id-partial"));
    // Progress resolves to the same committed 1.aaa.nested-id row, not a new row.
    h.send(
        Some("1.aaa.2.bbb"),
        Some("nested-id"),
        None,
        json!({"type":"stream_chunk","text":"late-nested"}),
    );
    let rows = h.rows();
    assert!(!rows.contains("late-nested"));
    assert_eq!(rows.matches(committed_text).count(), 1);
    assert_eq!(h.response(), "");
    h.assert_reasoning_empty();
}

fn missing_launch(path: Path) {
    let mut h = Harness::new(path);
    h.send(
        None,
        None,
        None,
        json!({"type":"stream_chunk","text":"outer-draft"}),
    );
    let before = h.rows();
    for event in [
        json!({"type":"stream_chunk","text":"must-not-leak-stream"}),
        json!({"type":"reasoning_chunk","text":"must-not-leak-reasoning"}),
        json!({"type":"turn_complete","turn":1,"text":"must-not-leak-final","tool_calls":[],"stats":null,"totals":null}),
    ] {
        h.send(Some("1.aaa"), None, Some("orphan-model"), event);
        assert_eq!(h.response(), "outer-draft");
        h.assert_reasoning_empty();
        assert_eq!(h.rows(), before);
        assert_eq!(h.app.conversations.session_chat_turn(), Some("turn"));
    }
}

#[test]
fn watch_top_task_events_retain_title_and_seal_response() {
    top_task(Path::Watch);
}
#[test]
fn session_top_task_events_retain_title_and_seal_response() {
    top_task(Path::Session);
}
#[test]
fn watch_nested_task_commits_matching_row() {
    nested_task(Path::Watch);
}
#[test]
fn session_nested_task_commits_matching_row() {
    nested_task(Path::Session);
}
#[test]
fn watch_task_without_launch_is_dropped() {
    missing_launch(Path::Watch);
}
#[test]
fn session_task_without_launch_is_dropped() {
    missing_launch(Path::Session);
}

fn forwarded_task_result(nested: bool) {
    let mut h = Harness::new(Path::Session);
    let base = CorrId::new().with_run("session").with_turn_token("turn");
    let parent = base.clone().with_task("k0.b2e0").with_launch("parent");
    let task = base
        .clone()
        .with_task(if nested { "k0.b2e0.k1.a3f1" } else { "k1.a3f1" })
        .with_launch("t1");
    let (result_corr, result_id) = if nested {
        h.forward(
            &parent,
            Some("parent-model"),
            json!({"type":"stream_chunk","text":"parent-progress"}),
        );
        (parent, "k0.b2e0.t1")
    } else {
        (base, "t1")
    };
    h.forward(
        &task,
        Some("m"),
        json!({"type":"stream_chunk","text":"streamed-task-text"}),
    );
    h.forward(
        &task,
        None,
        json!({"type":"reasoning_chunk","text":"streamed-thinking"}),
    );
    let stats = json!({"turn":1,"prompt_tokens":1200,"completion_tokens":30});
    let totals = json!({"turns":1,"prompt_tokens":1200,"completion_tokens":30});
    let usage = crate::presentation::usage_title_part(Some(&stats), Some(&totals));
    assert!(!usage.is_empty());
    h.forward(
        &task,
        None,
        json!({"type":"turn_complete","turn":1,"text":"task-complete",
            "tool_calls":[],"stats":stats,"totals":totals}),
    );
    let rows = h.rows();
    assert!(rows.contains(&usage));
    assert_eq!(rows.matches("streamed-task-text").count(), 1);
    assert_eq!(rows.matches("streamed-thinking").count(), 1);
    h.forward(
        &result_corr,
        None,
        json!({"type":"tool_result","id":result_id,"name":"Task",
            "call":"Task(scout)","output":"authoritative-result"}),
    );
    let committed = h.rows();
    let title = format!("Scout (m)  {usage}");
    assert_eq!(committed.matches(&title).count(), 1);
    assert_eq!(committed.matches(&usage).count(), 1);
    assert_eq!(committed.matches("authoritative-result").count(), 1);
    assert_eq!(h.response(), "");
    h.assert_reasoning_empty();
    if nested {
        assert!(committed.contains("parent-progress"));
    }
    for kind in ["stream_chunk", "reasoning_chunk"] {
        h.forward(&task, None, json!({"type":kind,"text":"late-task-text"}));
        assert_eq!(h.rows(), committed);
        assert_eq!(h.response(), "");
    }
}

#[test]
fn session_forwarded_top_task_result_retains_final_output_and_usage() {
    forwarded_task_result(false);
}

#[test]
fn session_forwarded_nested_task_result_retains_final_output_and_usage() {
    forwarded_task_result(true);
}
