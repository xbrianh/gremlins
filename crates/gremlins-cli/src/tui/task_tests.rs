use super::*;
use crate::daemon_client::ChatContext;
use gremlins::events::{CorrId, EventContext, EventKind, ToolStatus};
use ratatui::backend::TestBackend;
use serde_json::{json, Value};

struct Harness {
    session: bool,
    app: App,
    live: LiveArea<TestBackend>,
    target: Target,
    parent: Option<&'static str>,
    key: &'static str,
}

fn corr(task: Option<&str>, launch: Option<&str>) -> CorrId {
    let corr = CorrId::new().with_run("session").with_turn_token("turn");
    let corr = task.map_or(corr.clone(), |task| corr.with_task(task));
    launch.map_or(corr.clone(), |launch| corr.with_launch(launch))
}
fn chunk(kind: &str, text: &str) -> Value {
    json!({"type":kind,"text":text})
}
fn stats(turn: u32, prompt: u32, completion: u32) -> Value {
    json!({"turn":turn,"prompt_tokens":prompt,"completion_tokens":completion})
}
fn complete(stats: Value, totals: Value) -> Value {
    json!({"type":"turn_complete", "turn":1, "text":"not-a-response",
        "tool_calls":["Bash(not-a-tool)"], "stats":stats, "totals":totals})
}
fn progress() -> [Value; 3] {
    [
        chunk("stream_chunk", "stream\n"),
        chunk("reasoning_chunk", "thinking\n"),
        complete(Value::Null, Value::Null),
    ]
}
fn cases<T: Copy>(inputs: &[T], mut test: impl FnMut(Harness, T)) {
    for &input in inputs {
        for session in [false, true] {
            for (parent, key) in [(None, "l"), (Some("1.aaa"), "1.aaa.l")] {
                test(Harness::new(session, parent, key), input);
            }
        }
    }
}
fn once(rows: &str, texts: &[&str]) {
    for text in texts {
        assert_eq!(rows.matches(text).count(), 1, "{text}: {rows}");
    }
}
fn contains(rows: &str, texts: &[&str]) {
    for text in texts {
        assert!(rows.contains(text), "{text}: {rows}");
    }
}
fn before(rows: &str, first: &str, second: &str) {
    assert!(rows.find(first).unwrap() < rows.find(second).unwrap());
}

impl Harness {
    fn new(session: bool, parent: Option<&'static str>, key: &'static str) -> Self {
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
            parent,
            key,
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
            let (app, live) = (&mut self.app, &mut self.live);
            let mut interrupt = SessionChatInterrupt::default();
            apply_routed_chat_event(app, live, &mut interrupt, event, turn, None, context).unwrap();
        } else {
            let frame = json!({"ts":1,"seq":1,"corr_id":owner.to_string(),"model":model,"task_kind":kind,"event":event});
            {
                let target = self.target.clone();
                apply_attachment_frame(
                    &mut self.app,
                    &mut self.live,
                    &mut Attachment::default(),
                    AttachmentFrame {
                        target,
                        value: frame,
                    },
                );
            };
        }
    }
    fn task(&mut self, kind: Option<&str>, model: Option<&str>, event: Value) {
        let task = self.parent.map_or("1.aaa", |_| "1.aaa.2.bbb");
        self.emit(&corr(Some(task), Some("l")), kind, model, event);
    }
    fn scout(&mut self, kind: &str, text: &str) {
        self.task(Some("Scout"), Some("m"), chunk(kind, text));
    }
    fn tool(&mut self, id: &str, text: &str) {
        self.emit(&corr(self.parent, None), None, None, json!({"type":"tool_output_chunk",
            "id":id,"name":"Task","call":if id == self.key {"Task(find)"} else {"Task(sibling)"},"text":text}));
    }
    fn result(&mut self, parent: Option<&str>, key: &str, output: &str) {
        let event = json!({"type":"tool_result","id":key,"name":"Task","call":"Task(find)","output":output,"status":ToolStatus::Succeeded});
        self.emit(&corr(parent, None), None, None, event);
    }
    fn edit<T>(&mut self, f: impl FnOnce(&mut widgets::TranscriptWidget) -> T) -> T {
        self.live.with_target_transcript(&self.target, |t, _| f(t))
    }
    fn clean(&mut self, response: &str) {
        self.live.with_target_transcript(&self.target, |t, r| {
            assert_eq!(t.response_accumulator(), response);
            assert!(r.is_empty());
        });
        assert_eq!(self.app.conversations.session_chat_turn(), Some("turn"));
    }
    fn unchanged(&mut self, owner: CorrId, events: &[Value], consumed: bool) {
        let before = self.rows();
        let context = ChatContext {
            ts: chrono::DateTime::from_timestamp_millis(1).unwrap(),
            corr_id: owner.clone(),
            context: EventContext::default(),
        };
        for event in events {
            let parsed: EventKind = serde_json::from_value(event.clone()).unwrap();
            let routed = self.edit(|t| route_task_event(t, &context, &parsed));
            assert_eq!(routed, consumed);
            if consumed {
                self.emit(&owner, Some("Scout"), Some("orphan"), event.clone());
            }
            self.clean("outer-draft");
            assert_eq!(self.rows(), before);
        }
    }
    fn finish_outer(&mut self) {
        self.edit(|t| t.finish_turn(crate::tui::widgets::TurnEnding::Completed));
        let rows = self.rows();
        contains(&rows, &["outer-draft"]);
        assert!(!rows.contains("orphan"));
    }
    fn title_style(&mut self, title: &str, completed: bool) {
        use crate::tui::theme::DEFAULT_THEME;
        use ratatui::style::Modifier;

        let rows = self.rows();
        let row = rows.lines().position(|row| row.contains(title)).unwrap();
        let cells = &self.live.backend().buffer().content[row * 160..(row + 1) * 160];
        let marker = if completed { "◇" } else { "◆" };
        let start = cells
            .iter()
            .position(|cell| cell.symbol() == marker)
            .unwrap();
        assert_eq!(
            cells[start].fg,
            if completed {
                DEFAULT_THEME.subtle
            } else {
                DEFAULT_THEME.chrome
            }
        );
        for cell in &cells[start + 2..start + 2 + title.chars().count()] {
            assert_eq!(
                cell.fg,
                if completed {
                    DEFAULT_THEME.subtle
                } else {
                    DEFAULT_THEME.text
                }
            );
            assert_eq!(cell.modifier.contains(Modifier::ITALIC), completed);
        }
    }
    fn rows(&mut self) -> String {
        screen_app::compose(&mut self.live, &self.app, None).unwrap();
        self.live
            .backend()
            .buffer()
            .content
            .chunks(160)
            .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>())
            .collect::<Vec<_>>()
            .join("\n")
    }
}

#[test]
fn chunks_use_parent_launch_key_and_keep_siblings_independent() {
    cases(&["stream_chunk", "reasoning_chunk"], |mut h, kind| {
        h.scout(kind, "task-only\n");
        h.clean("");
        let rows = h.rows();
        once(&rows, &["task-only", "Scout (m)"]);
        before(&rows, "outer-draft", "task-only");
        h.tool(&h.key.replace('l', "sibling"), "sibling-output");
        contains(&h.rows(), &["task-only", "sibling-output"]);
        let key = h.key;
        h.edit(|t| t.push_tool_output_chunk(key, "Task(find)", "key-output\n"));
        h.scout(kind, "");
        let rows = h.rows();
        once(&rows, &["Scout (m)"]);
        contains(&rows, &["key-output", "sibling-output"]);
        let other_parent = corr(Some("9.ccc.2.ddd"), Some("l"));
        let event = chunk(kind, "other-parent\n");
        h.emit(&other_parent, Some("Scout"), Some("m"), event);
        let rows = h.rows();
        assert_eq!(rows.matches("Scout (m)").count(), 2, "{rows}");
        once(&rows, &["task-only", "other-parent"]);
    });
}

#[test]
fn titles_update_kind_model_usage_and_preserve_missing_metadata() {
    cases(&[None, Some("m")], |mut h, model| {
        let base = model.map_or("Scout", |_| "Scout (m)");
        h.task(Some("Scout"), model, progress()[0].clone());
        for missing in [None, Some("")] {
            h.task(missing, missing, progress()[1].clone());
            once(&h.rows(), &[base]);
        }
        let totals = json!({"turns":2,"prompt_tokens":2400,"completion_tokens":60});
        let mut latest_usage = String::new();
        for (stats, totals, usage) in [
            (stats(1, 1200, 30), totals, "↑1.2k · ↓60 · ∴- · cache -"),
            (
                stats(2, 3500, 90),
                Value::Null,
                "↑3.5k · ↓90 · ∴- · cache -",
            ),
        ] {
            h.task(None, None, complete(stats, totals));
            let title = format!("{base}  {usage}");
            once(&h.rows(), &[&title]);
            h.task(None, None, progress()[0].clone());
            once(&h.rows(), &[&title]);
            assert!(!h.rows().contains("not-a-response"));
            latest_usage = usage.to_owned();
        }
        h.task(Some("Implement"), Some("latest"), progress()[0].clone());
        once(&h.rows(), &[&format!("Implement (latest)  {latest_usage}")]);
        h.task(None, None, complete(Value::Null, Value::Null));
        let rows = h.rows();
        once(&rows, &["Implement (latest)"]);
        assert!(!rows.contains("Scout"));
        assert!(!rows.contains("90"));
        h.clean("");
    });
}

#[test]
fn parent_results_retain_output_once_and_ignore_late_progress() {
    let answer = "final answer";
    let inputs = [
        ("result", "thinking\nfinal answer", answer, answer),
        ("result", "final ans", "answer", "final answer"),
        ("result", "progress\n", "authoritative", "progress"),
        ("direct", "progress\n", "", "progress"),
        ("empty", "progress\n", "", "progress"),
        ("finish", "progress\n", "", "progress"),
    ];
    cases(&inputs, |mut h, (mode, text, result, expected)| {
        let nested = h.parent.is_some() && mode == "direct";
        if nested {
            let owner = corr(h.parent, Some("l"));
            let event = chunk("stream_chunk", "parent-history\n");
            h.emit(&owner, Some("Scout"), Some("parent-model"), event);
            h.result(None, "l", "parent answer");
        }
        h.tool(h.key, "");
        h.title_style("Task(find)", false);
        h.tool(h.key, "ordinary-output\n");
        if nested {
            h.tool("1.aaa.sibling", "independent sibling\n");
            h.scout("reasoning_chunk", "nested thinking\n");
            h.tool(h.key, "stale output\n");
        }
        h.scout("stream_chunk", text);
        let stats = stats(1, 1200, 30);
        let usage = "↑1.2k · ↓30 · ∴- · cache -";
        h.task(None, None, complete(stats, Value::Null));
        h.title_style(&format!("Scout (m)  {usage}"), false);
        let key = h.key;
        match mode {
            "result" => h.result(h.parent, key, result),
            "direct" => h.edit(|t| t.commit_tool_result(key, "Task(find)", ToolStatus::Succeeded)),
            "empty" => {
                h.edit(|t| t.reconcile_tool_result(key, "Task(find)", "", ToolStatus::Succeeded))
            }
            "finish" => h.edit(|t| {
                t.reconcile_tool_calls(&["Task(find)".into()]);
                t.finish_turn(crate::tui::widgets::TurnEnding::Completed);
            }),
            _ => unreachable!(),
        }
        h.title_style(&format!("Scout (m)  {usage}"), true);
        let transcript_rows = |rows: &str| {
            rows.lines()
                .filter(|row| !row.trim_start().starts_with('◈'))
                .collect::<Vec<_>>()
                .join("\n")
        };
        let rows = h.rows();
        if nested {
            contains(&rows, &["parent-history", "nested thinking"]);
            contains(&rows, &["independent sibling", "stale output"]);
            before(&rows, "parent-history", "nested thinking");
        }
        let partial = !h.session && text == "final ans";
        let output = match (mode, h.session) {
            ("result", true) => result,
            _ => "ordinary-output",
        };
        let expected = if partial { "final ans" } else { expected };
        once(&rows, &[expected, &format!("Scout (m)  {usage}"), output]);
        if mode != "finish" {
            h.result(h.parent, h.key, "duplicate");
            for event in progress() {
                h.task(None, None, event);
            }
            assert_eq!(transcript_rows(&h.rows()), transcript_rows(&rows));
            h.clean("");
        }
        if !nested {
            h.edit(|t| t.finish_turn(crate::tui::widgets::TurnEnding::Completed));
            assert_eq!(transcript_rows(&h.rows()), transcript_rows(&rows));
        }
    });
}

#[test]
fn missing_launch_is_consumed_without_changing_state() {
    cases(&[()], |mut h, ()| {
        for task in ["1.aaa", "1.aaa.2.bbb"] {
            h.unchanged(corr(Some(task), None), &progress(), true);
        }
        h.finish_outer();
    });
}

#[test]
fn non_task_progress_and_task_non_progress_are_not_consumed() {
    let mut h = Harness::new(false, None, "l");
    let non_progress = [
        json!({"type":"turn_started","stage_run_id":"stage"}),
        json!({"type":"stream_reset"}),
        json!({"type":"tool_output_chunk","id":"child","name":"Bash","call":"Bash(run)","text":"output"}),
        json!({"type":"tool_result","id":"child","name":"Bash","call":"Bash(run)","output":"output","status":ToolStatus::Succeeded}),
        json!({"type":"done","text":"done","summary":"summary","usage":null}),
        json!({"type":"ended","reason":"ended"}),
        json!({"type":"error","message":"error","turn":null}),
    ];
    for task in [None, Some("1.aaa"), Some("1.aaa.2.bbb")] {
        for launch in [None, Some("l")] {
            let owner = corr(task, launch);
            if task.is_none() {
                h.unchanged(owner.clone(), &progress(), false);
            }
            h.unchanged(owner, &non_progress, false);
        }
    }
    h.finish_outer();
}
