use super::*;
use crate::daemon_client::ChatContext;
use gremlins::events::{CorrId, EventContext, EventKind};
use ratatui::backend::TestBackend;
use serde_json::json;

struct Harness {
    app: App,
    live: LiveArea<TestBackend>,
    target: Target,
}

impl Harness {
    fn new() -> Self {
        let mut app = App::new();
        app.conversations.begin_session_chat_turn("turn".into());
        let target = app.session_chat_target();
        let mut live = LiveArea::with_backend(TestBackend::new(160, 80), 160, 80);
        screen_app::sync_app_state(&mut live, &app);
        live.with_target_transcript(&target, |transcript, _| {
            transcript.submit_prompt("outer-prompt".into());
            transcript.push_response("outer-draft");
        });
        Self { app, live, target }
    }

    fn route(&mut self, corr_id: CorrId, event: &EventKind) -> bool {
        let context = ChatContext {
            corr_id,
            context: EventContext {
                task_kind: Some("Scout".into()),
                model: Some("routing-model".into()),
            },
        };
        let mut consumed = None;
        self.live
            .with_target_transcript(&self.target, |transcript, reasoning| {
                consumed = Some(route_task_event(transcript, &context, event));
                assert!(reasoning.is_empty());
                assert!(reasoning.title_is_empty());
            });
        consumed.expect("target transcript must exist")
    }

    fn response(&mut self) -> String {
        let mut response = None;
        self.live
            .with_target_transcript(&self.target, |transcript, _| {
                response = Some(transcript.response_accumulator().to_owned());
            });
        response.unwrap()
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
}

fn task_chunk_stays_in_tool_row(mut send: impl FnMut(&mut Harness, ChatContext, EventKind)) {
    for (task, key) in [("1.aaa", "parent"), ("1.aaa.2.bbb", "1.aaa.parent")] {
        for event in [
            EventKind::StreamChunk {
                text: "task-only-chunk".into(),
            },
            EventKind::ReasoningChunk {
                text: "task-only-chunk".into(),
            },
        ] {
            let mut h = Harness::new();
            let context = ChatContext {
                corr_id: CorrId::new().with_task(task).with_launch("parent"),
                context: EventContext {
                    task_kind: Some("Scout".into()),
                    model: Some("routing-model".into()),
                },
            };
            send(&mut h, context, event);
            assert_eq!(h.response(), "");
            h.live.with_target_transcript(&h.target, |_, reasoning| {
                assert!(reasoning.is_empty());
                assert!(reasoning.title_is_empty());
            });
            let rows = h.rows();
            assert_eq!(rows.matches("task-only-chunk").count(), 1);
            assert_eq!(rows.matches("Scout (routing-model)").count(), 1);
            assert_eq!(rows.matches("outer-draft").count(), 1);
            assert!(rows.find("outer-draft").unwrap() < rows.find("task-only-chunk").unwrap());
            h.live.with_target_transcript(&h.target, |transcript, _| {
                transcript.commit_tool_result(key, "Task(scout)");
            });
            let committed = h.rows();
            assert_eq!(committed.matches("task-only-chunk").count(), 1);
            assert_eq!(committed.matches("Scout (routing-model)").count(), 1);
            assert_eq!(h.response(), "");
            assert_eq!(h.app.conversations.session_chat_turn(), Some("turn"));
        }
    }
}

#[test]
fn execution_frame_task_chunk_renders_only_in_task_row() {
    task_chunk_stays_in_tool_row(|h, context, event| {
        let frame = json!({
            "ts": 1, "seq": 1, "corr_id": context.corr_id.to_string(),
            "model": context.context.model, "task_kind": context.context.task_kind,
            "event": event
        });
        gremlins::log_record::LogRecord::from_value(&frame).unwrap();
        render_execution_frame(&mut h.live, &h.target, &frame);
    });
}

#[test]
fn session_chat_task_chunk_renders_only_in_task_row() {
    task_chunk_stays_in_tool_row(|h, context, event| {
        apply_session_chat_event(
            &mut h.app,
            &mut h.live,
            &mut SessionChatInterrupt::default(),
            event,
            Some("turn".into()),
            None,
            Some(context),
        )
        .unwrap();
    });
}

fn progress_events() -> [EventKind; 3] {
    [
        EventKind::StreamChunk {
            text: "task-stream".into(),
        },
        EventKind::ReasoningChunk {
            text: "task-reasoning".into(),
        },
        serde_json::from_value(json!({
            "type": "turn_complete", "turn": 1, "text": "task-final",
            "tool_calls": ["Bash(task-only)"],
            "stats": {"turn": 1, "prompt_tokens": 1200, "completion_tokens": 30},
            "totals": null
        }))
        .unwrap(),
    ]
}

#[test]
fn ordinary_progress_events_are_not_consumed() {
    for corr in [CorrId::new(), CorrId::new().with_launch("parent")] {
        let mut h = Harness::new();
        let before = h.rows();
        for event in progress_events() {
            assert!(!h.route(corr.clone(), &event));
            assert_eq!(h.response(), "outer-draft");
            assert_eq!(h.rows(), before);
        }
    }
}

#[test]
fn task_non_progress_events_are_not_consumed() {
    let mut h = Harness::new();
    let before = h.rows();
    for event in [
        json!({"type":"tool_output_chunk", "id":"child", "name":"Bash",
            "call":"Bash(task-only)", "text":"tool-progress"}),
        json!({"type":"tool_result", "id":"child", "name":"Bash",
            "call":"Bash(task-only)", "output":"tool-result"}),
    ] {
        let event = serde_json::from_value(event).unwrap();
        assert!(!h.route(
            CorrId::new().with_task("1.aaa").with_launch("parent"),
            &event
        ));
        assert_eq!(h.response(), "outer-draft");
        assert_eq!(h.rows(), before);
    }
}

#[test]
fn top_level_and_nested_task_progress_is_consumed_in_matching_tool_row() {
    for (task, key) in [("1.aaa", "parent"), ("1.aaa.2.bbb", "1.aaa.parent")] {
        let mut h = Harness::new();
        let corr = CorrId::new().with_task(task).with_launch("parent");
        for event in progress_events() {
            assert!(h.route(corr.clone(), &event));
            assert_eq!(h.response(), "");
            let rows = h.rows();
            assert!(rows.contains("outer-draft"));
            assert!(rows.contains("Scout (routing-model)"));
            assert!(!rows.contains("task-final"));
        }
        let rows = h.rows();
        assert!(rows.contains("task-stream"));
        assert!(rows.contains("task-reasoning"));
        assert!(rows.find("outer-draft").unwrap() < rows.find("task-stream").unwrap());
        h.live.with_target_transcript(&h.target, |transcript, _| {
            transcript.commit_tool_result(key, "Task(scout)");
        });
        let committed = h.rows();
        assert_eq!(committed.matches("Scout (routing-model)").count(), 1);
        assert_eq!(committed.matches("task-stream").count(), 1);
        assert_eq!(committed.matches("task-reasoning").count(), 1);
        assert!(h.route(
            corr,
            &EventKind::StreamChunk {
                text: "late-task-stream".into(),
            },
        ));
        assert_eq!(h.rows(), committed);
        assert_eq!(h.response(), "");
    }
}

#[test]
fn task_lineage_without_launch_is_consumed_without_leaking_or_mutating() {
    for task in ["1.aaa", "1.aaa.2.bbb"] {
        let mut h = Harness::new();
        let before = h.rows();
        for event in progress_events() {
            assert!(h.route(CorrId::new().with_task(task), &event));
            assert_eq!(h.response(), "outer-draft");
            assert_eq!(h.rows(), before);
        }
        h.live.with_target_transcript(&h.target, |transcript, _| {
            transcript.finish_turn();
        });
        let finished = h.rows();
        assert!(!finished.contains("task-"));
        assert!(!finished.contains("routing-model"));
        assert!(finished.contains("outer-draft"));
    }
}
