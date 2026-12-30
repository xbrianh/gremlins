use super::*;
use crate::daemon_client::ChatContext;
use gremlins::events::{CorrId, EventContext, EventKind, ToolStatus};
use ratatui::{backend::TestBackend, style::Modifier};
use serde_json::{json, Value};

fn render_now() -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::from_timestamp_millis(1).unwrap()
}

struct Harness {
    session: bool,
    app: App,
    live: LiveArea<TestBackend>,
    target: Target,
}

fn corr(task: Option<&str>, launch: Option<&str>) -> CorrId {
    let corr = CorrId::new().with_run("session").with_turn_token("turn");
    let corr = task.map_or(corr.clone(), |task| corr.with_task(task));
    launch.map_or(corr.clone(), |launch| corr.with_launch(launch))
}

fn chunk(kind: &str, text: &str) -> Value {
    json!({"type":kind,"text":text})
}

fn complete() -> Value {
    json!({"type":"turn_complete", "turn":1, "text":"not-a-response",
        "tool_calls":[], "stats":{"turn":1,"prompt_tokens":1200,"completion_tokens":30},
        "totals":{"turns":2,"prompt_tokens":2400,"completion_tokens":60}})
}

fn once(rows: &str, texts: &[&str]) {
    for text in texts {
        assert_eq!(rows.matches(text).count(), 1, "{text}: {rows}");
    }
}

fn absent(rows: &str, texts: &[&str]) {
    for text in texts {
        assert!(!rows.contains(text), "{text}: {rows}");
    }
}

impl Harness {
    fn new(session: bool) -> Self {
        let mut app = App::new("test-project".to_owned());
        app.set_chat_run_id("session".into());
        app.conversations.begin_session_chat_turn("turn".into());
        let target = app.session_chat_target();
        let mut live = LiveArea::with_backend(TestBackend::new(160, 80), 160, 80);
        screen_app::select_conversation(&mut live, &mut app, target.clone());
        live.with_target_transcript(&target, |t, _| {
            t.submit_prompt("outer-prompt".into());
            t.push_response("outer-draft");
        });
        Self {
            session,
            app,
            live,
            target,
        }
    }

    fn emit(&mut self, owner: &CorrId, kind: Option<&str>, model: Option<&str>, event: Value) {
        if self.session {
            let event: EventKind = serde_json::from_value(event).unwrap();
            let turn = owner.turn_token().map(str::to_owned);
            let context = Some(ChatContext {
                ts: chrono::DateTime::from_timestamp_millis(1).unwrap(),
                corr_id: owner.clone(),
                context: EventContext {
                    model: model.map(str::to_owned),
                    task_kind: kind.map(str::to_owned),
                },
            });
            apply_routed_chat_event(
                &mut self.app,
                &mut self.live,
                &mut SessionChatInterrupt::default(),
                event,
                turn,
                None,
                context,
            )
            .unwrap();
        } else {
            let frame = json!({"ts":1,"seq":1,"corr_id":owner.to_string(),"model":model,"task_kind":kind,"event":event});
            apply_attachment_frame(
                &mut self.app,
                &mut self.live,
                &mut Attachment::default(),
                AttachmentFrame {
                    target: self.target.clone(),
                    value: frame,
                },
            );
        }
    }

    fn tool(&mut self, owner: &CorrId, id: &str, name: &str, call: &str) {
        let id = owner
            .task()
            .map_or_else(|| id.to_owned(), |task| format!("{task}.{id}"));
        self.emit(
            owner,
            None,
            None,
            json!({"type":"tool_output_chunk",
            "id":id,"name":name,"call":call,"text":"hidden tool output"}),
        );
    }

    fn result(
        &mut self,
        owner: &CorrId,
        id: &str,
        name: &str,
        call: &str,
        display: (&str, Option<&str>),
        status: ToolStatus,
    ) {
        let id = owner
            .task()
            .map_or_else(|| id.to_owned(), |task| format!("{task}.{id}"));
        self.emit(
            owner,
            None,
            None,
            json!({"type":"tool_result","duration_secs":0.0,
            "id":id,"name":name,"call":call,"status":status,
            "display":{"text":display.0,"keep":"start","note":display.1}}),
        );
    }

    fn rows(&mut self) -> String {
        let gremlin_count = self.app.gremlin_count_str();
        let mut ctx = screen_app::render_context(&self.app, &gremlin_count, None, |target| {
            self.live.target_active_request(target)
        });
        ctx.now = render_now();
        self.live.compose_context(&ctx).unwrap();
        self.live
            .backend()
            .buffer()
            .content
            .chunks(160)
            .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>())
            .filter(|row| !row.trim_start().starts_with('◈'))
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn title(&mut self, call: &str, marker: &str, parts: &[&str]) {
        let rows = self.rows();
        let line = rows
            .lines()
            .find(|line| line.contains(call))
            .expect("call title");
        assert!(line.contains(marker), "{line}");
        for part in parts {
            assert!(line.contains(part), "{part}: {line}");
        }
    }

    fn clean(&mut self, response: &str) {
        self.live.with_target_transcript(&self.target, |t, r| {
            assert_eq!(t.response_accumulator(), response);
            assert!(r.is_empty());
        });
        assert_eq!(self.app.conversations.session_chat_turn(), Some("turn"));
    }
}

#[test]
fn interleaved_tasks_keep_activity_metadata_and_settle_independently() {
    for session in [false, true] {
        let mut h = Harness::new(session);
        let root = corr(None, None);
        let tasks = [
            corr(Some("1.aaa"), Some("left")),
            corr(Some("1.bbb"), Some("right")),
        ];
        let calls = ["Task(find alpha)", "Task(find beta)"];
        h.tool(&root, "left", "Task", calls[0]);
        let live_calls = [calls[0], "Task(Scout)"];
        for (i, owner) in tasks.iter().enumerate() {
            h.emit(
                owner,
                Some("Scout"),
                Some("model-test"),
                chunk("stream_chunk", &format!("prose-{i}\n")),
            );
            h.emit(owner, None, None, complete());
            h.title(
                live_calls[i],
                motif::spinner_frame(render_now()),
                &["model-test", "↑1.2k", "↓60"],
            );
        }
        for (id, call) in [("read", "Read(alpha)"), ("check", "Bash(beta)")] {
            for owner in &tasks {
                h.tool(owner, id, if id == "read" { "Read" } else { "Bash" }, call);
            }
        }
        let rows = h.rows();
        once(&rows, &["prose-0", "prose-1", live_calls[0], live_calls[1]]);
        assert_eq!(
            rows.matches(motif::spinner_frame(render_now())).count(),
            2,
            "{rows}"
        );
        assert_eq!(rows.matches("▸ Read(alpha)").count(), 2, "{rows}");
        assert_eq!(rows.matches("▸ Bash(beta)").count(), 2, "{rows}");
        for i in 0..tasks.len() {
            let mut lines = rows
                .lines()
                .skip_while(|line| !line.contains(&format!("prose-{i}")));
            lines.next().expect("task prose");
            assert!(lines.next().unwrap().contains("▸ Read(alpha)"), "{rows}");
        }
        h.clean("");

        for owner in tasks.iter().rev() {
            h.result(
                owner,
                "check",
                "Bash",
                "Bash(beta)",
                ("failed body", Some("exit 1")),
                ToolStatus::Failed,
            );
            h.result(
                owner,
                "read",
                "Read",
                "Read(alpha)",
                ("read body", Some("read ok")),
                ToolStatus::Succeeded,
            );
        }
        let rows = h.rows();
        assert_eq!(rows.matches("✓ Read(alpha)").count(), 2, "{rows}");
        assert_eq!(rows.matches("✗ Bash(beta)").count(), 2, "{rows}");
        assert_eq!(rows.matches("exit 1").count(), 2, "{rows}");
        for i in 0..tasks.len() {
            let mut lines = rows
                .lines()
                .skip_while(|line| !line.contains(&format!("prose-{i}")));
            lines.next().expect("task prose");
            assert!(lines.next().unwrap().contains("✓ Read(alpha)"), "{rows}");
        }
        absent(&rows, &["◇", "▸", "read ok"]);
        assert_eq!(
            rows.matches(motif::spinner_frame(render_now())).count(),
            2,
            "{rows}"
        );
        for (i, owner) in tasks.iter().enumerate() {
            h.emit(
                owner,
                None,
                None,
                chunk("reasoning_chunk", &format!("after-{i}\n")),
            );
            h.title(
                live_calls[i],
                motif::spinner_frame(render_now()),
                &["model-test", "↑1.2k", "↓60"],
            );
        }

        h.result(
            &root,
            "right",
            "Task",
            calls[1],
            ("**Beta answer**", None),
            ToolStatus::Succeeded,
        );
        h.title(calls[1], "◇", &["model-test", "↑1.2k", "↓60", "2 calls"]);
        h.title(
            calls[0],
            motif::spinner_frame(render_now()),
            &["model-test", "↑1.2k", "↓60"],
        );
        h.result(
            &root,
            "left",
            "Task",
            calls[0],
            ("**Alpha answer** with `code`", None),
            ToolStatus::Succeeded,
        );
        let rows = h.rows();
        once(
            &rows,
            &[
                calls[0],
                calls[1],
                "Alpha answer",
                "Beta answer",
                "outer-draft",
            ],
        );
        assert_eq!(rows.matches("2 calls").count(), 2, "{rows}");
        absent(
            &rows,
            &[
                motif::spinner_frame(render_now()),
                "prose-",
                "after-",
                "not-a-response",
                "hidden tool output",
                "**",
            ],
        );
        h.title(calls[0], "◇", &["model-test", "↑1.2k", "↓60", "2 calls"]);
        for answer in ["Alpha answer", "Beta answer"] {
            let buffer = h.live.backend().buffer();
            let row = buffer
                .content
                .chunks(160)
                .find(|row| {
                    row.iter()
                        .map(|cell| cell.symbol())
                        .collect::<String>()
                        .contains(answer)
                })
                .unwrap();
            assert!(
                row.iter()
                    .any(|cell| cell.modifier.contains(Modifier::BOLD)),
                "{answer}"
            );
            assert!(
                row.iter()
                    .filter(|cell| !cell.symbol().trim().is_empty())
                    .all(|cell| cell.fg == theme::DEFAULT_THEME.subtle),
                "{answer}"
            );
        }
        h.clean("");
    }
}

#[test]
fn nested_task_is_one_activity_entry_and_grandchild_events_are_ignored() {
    for session in [false, true] {
        let mut h = Harness::new(session);
        let root = corr(None, None);
        let child = corr(Some("1.aaa"), Some("outer"));
        let grandchild = corr(Some("1.aaa.2.bbb"), Some("nested"));
        h.tool(&root, "outer", "Task", "Task(outer)");
        h.emit(
            &child,
            Some("Scout"),
            Some("m"),
            chunk("stream_chunk", "child prose\n"),
        );
        h.tool(&child, "nested", "Task", "Task(nested)");
        h.title("Task(nested)", "▸", &[]);
        h.title("Task(outer)", motif::spinner_frame(render_now()), &[]);
        assert_eq!(
            h.rows().matches(motif::spinner_frame(render_now())).count(),
            1
        );
        let before = h.rows();
        for event in [
            chunk("stream_chunk", "grandchild prose"),
            chunk("reasoning_chunk", "grandchild reasoning"),
            complete(),
            json!({"type":"tool_output_chunk","id":"hidden","name":"Bash","call":"Bash(hidden)","text":"hidden output"}),
            json!({"type":"tool_result","duration_secs":0.0,"id":"hidden","name":"Bash","call":"Bash(hidden)",
                "display":{"text":"hidden result","keep":"start","note":null},"status":ToolStatus::Failed}),
        ] {
            h.emit(&grandchild, Some("Implement"), Some("hidden-model"), event);
            assert_eq!(h.rows(), before);
        }
        h.result(
            &child,
            "nested",
            "Task",
            "Task(nested)",
            ("nested answer", Some("nested done")),
            ToolStatus::Succeeded,
        );
        h.title("Task(nested)", "✓", &[]);
        h.title("Task(outer)", motif::spinner_frame(render_now()), &[]);
        let rows = h.rows();
        once(&rows, &["Task(outer)", "Task(nested)"]);
        assert_eq!(
            rows.matches(motif::spinner_frame(render_now())).count(),
            1,
            "{rows}"
        );
        absent(&rows, &["◇", "▸", "nested done"]);
        h.clean("");
    }
}

#[test]
fn missing_launch_is_consumed_without_changing_state() {
    for session in [false, true] {
        let mut h = Harness::new(session);
        let before = h.rows();
        for task in ["1.aaa", "1.aaa.2.bbb"] {
            let owner = corr(Some(task), None);
            for event in [
                chunk("stream_chunk", "orphan"),
                chunk("reasoning_chunk", "orphan"),
                complete(),
            ] {
                h.emit(&owner, Some("Scout"), Some("orphan"), event);
                assert_eq!(h.rows(), before);
                h.clean("outer-draft");
            }
        }
    }
}
