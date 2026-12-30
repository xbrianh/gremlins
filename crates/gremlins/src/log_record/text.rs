//! Text presentation of persisted run events.

use std::borrow::Cow;

use super::LogRecord;
use crate::{core::clock::stamp_from_epoch_millis, events::EventKind, run_identity::relative_run};

struct TextLines<'a> {
    body: Cow<'a, str>,
    offset: Option<usize>,
    prefix: String,
    marker: &'static str,
}

impl Iterator for TextLines<'_> {
    type Item = String;

    fn next(&mut self) -> Option<Self::Item> {
        let start = self.offset.take()?;
        let rest = &self.body[start..];
        let part = match rest.split_once('\n') {
            Some((part, _)) => {
                self.offset = Some(start + part.len() + 1);
                part
            }
            None => rest,
        };
        Some(format!("{} {}{part}", self.prefix, self.marker))
    }
}

/// Render display events, retaining empty parts and carriage returns.
pub(super) fn render_text_lines<'a>(
    record: &'a LogRecord,
    owner: &str,
) -> impl Iterator<Item = String> + 'a {
    let body = text_body(record);
    let offset = body.as_ref().map(|_| 0);
    let stamp = stamp_from_epoch_millis(record.ts);
    let label = text_label(record, owner);
    let prefix = if label.is_empty() {
        stamp
    } else {
        format!("{stamp} [{label}]")
    };
    let stderr = matches!(
        record.event,
        EventKind::ExecOutput {
            is_stderr: true,
            ..
        }
    );
    let marker = if stderr { "! " } else { "" };
    TextLines {
        body: body.unwrap_or(Cow::Borrowed("")),
        offset,
        prefix,
        marker,
    }
}

pub(super) fn text_label(record: &LogRecord, owner: &str) -> String {
    let run = record.corr_id.run().unwrap_or(owner);
    relative_run(owner, run)
        .filter(|relative| !relative.is_empty())
        .map(str::to_owned)
        .into_iter()
        .chain(record.corr_id.stage().map(str::to_owned))
        .chain(record.corr_id.task().map(|task| format!("task {task}")))
        .collect::<Vec<_>>()
        .join(" / ")
}

pub(super) fn text_body(record: &LogRecord) -> Option<std::borrow::Cow<'_, str>> {
    use std::borrow::Cow::{Borrowed, Owned};
    Some(match &record.event {
        EventKind::LogLine { line, .. } => Borrowed(line),
        EventKind::ExecOutput { text, .. } => Borrowed(text),
        EventKind::TurnComplete {
            turn,
            text,
            tool_calls,
            ..
        } => {
            let mut body = format!("turn {turn}: {text}");
            if !tool_calls.is_empty() {
                body.push_str(&format!("\ntools: {}", tool_calls.join(", ")));
            }
            Owned(body)
        }
        EventKind::Done { text, summary, .. } => Owned(format!(
            "done: {}",
            if summary.is_empty() { text } else { summary }
        )),
        EventKind::ToolResult { call, display, .. } => {
            Owned(format!("◆ {call}: {}", display.summary()))
        }
        EventKind::RunStarted { definition, stage } => Owned(if stage.is_empty() {
            format!("run started: {definition}")
        } else {
            format!("run started: {definition} at {stage}")
        }),
        EventKind::RunCompleted { exit_code } => Owned(format!("run completed (exit {exit_code})")),
        EventKind::RunFailed { exit_code, error } => {
            Owned(match error.as_deref().filter(|error| !error.is_empty()) {
                Some(error) => format!("run failed (exit {exit_code}): {error}"),
                None => format!("run failed (exit {exit_code})"),
            })
        }
        EventKind::RunStopped {} => Borrowed("run stopped"),
        EventKind::RunRemoved {} => Borrowed("run removed"),
        EventKind::StageTransition { stage, sub_stage } => Owned(match sub_stage {
            Some(sub_stage) => format!("→ {stage}/{sub_stage}"),
            None => format!("→ {stage}"),
        }),
        EventKind::StageBoundary {
            stage,
            stage_type,
            active,
            ..
        } => Owned(format!(
            "stage {stage} ({stage_type}) {}",
            if *active { "started" } else { "ended" }
        )),
        EventKind::Bail { reason } => Owned(format!("bail: {reason}")),
        EventKind::TaskFinished { .. } | EventKind::Ended { .. } => return None,
        EventKind::OperatorMessage { text } => Owned(format!("operator: {text}")),
        EventKind::Error { message, .. } => Owned(format!("error: {message}")),
        EventKind::SystemWarning { message, .. } => Owned(format!("warning: {message}")),
        EventKind::JobStarted { .. }
        | EventKind::JobExited { .. }
        | EventKind::TokenUsage { .. }
        | EventKind::ModelCallUsage { .. }
        | EventKind::UsageCommitted { .. }
        | EventKind::TurnStarted { .. }
        | EventKind::StreamChunk { .. }
        | EventKind::ReasoningChunk { .. }
        | EventKind::ToolOutputChunk { .. }
        | EventKind::StreamReset => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use gremlins_magic_bus::CorrId;

    fn display_record(event: EventKind) -> LogRecord {
        LogRecord {
            ts: 1234,
            seq: 1,
            corr_id: CorrId::new().with_run("owner"),
            model: Some("model".into()),
            task_kind: Some("review".into()),
            event,
        }
    }

    #[test]
    fn log_levels_do_not_change_text_rendering() {
        use crate::events::LogLevel;
        let rendered: Vec<_> = [
            LogLevel::Error,
            LogLevel::Warn,
            LogLevel::Info,
            LogLevel::Debug,
        ]
        .into_iter()
        .map(|level| {
            display_record(EventKind::LogLine {
                level,
                line: "first\nsecond\n".into(),
            })
            .render_text("owner")
        })
        .collect();
        assert!(!rendered[0].is_empty());
        assert!(rendered.windows(2).all(|pair| pair[0] == pair[1]));
    }

    #[test]
    fn multiline_rendering_keeps_only_the_body_and_current_position() {
        let mut lines = TextLines {
            body: Cow::Owned("λ\n\r\n".repeat(100_000)),
            offset: Some(0),
            prefix: "stamp".into(),
            marker: "! ",
        };
        assert_eq!(lines.next().as_deref(), Some("stamp ! λ"));
        assert_eq!(lines.offset, Some("λ\n".len()));
        assert_eq!(lines.next().as_deref(), Some("stamp ! \r"));
        assert_eq!(lines.offset, Some("λ\n\r\n".len()));
        assert_eq!(lines.last().as_deref(), Some("stamp ! "));
    }

    #[test]
    fn labels_are_owner_relative_and_segment_aware() {
        for (run, stage, label) in [
            ("owner", None, ""),
            ("owner", Some("build"), "build"),
            ("owner", Some("inspect.plan"), "inspect.plan"),
            ("owner.child", Some("inspect.plan"), "child / inspect.plan"),
            ("owner.child", None, "child"),
            ("owner.child.deep", Some("build"), "child.deep / build"),
        ] {
            let mut record = display_record(EventKind::LogLine {
                level: crate::events::LogLevel::Info,
                line: "λ\n\r\n".into(),
            });
            record.corr_id = CorrId::new().with_run(run);
            if let Some(stage) = stage {
                record.corr_id = record.corr_id.with_stage(stage);
            }
            assert_eq!(text_label(&record, "owner"), label);
            let prefix = if label.is_empty() {
                "[1970-01-01T00:00:01.234Z]".into()
            } else {
                format!("[1970-01-01T00:00:01.234Z] [{label}]")
            };
            let expected: Vec<_> = ["λ", "\r", ""]
                .map(|part| format!("{prefix} {part}"))
                .into();
            assert_eq!(record.render_text("owner"), expected);
            assert_eq!(
                record.render_text_lines("owner").collect::<Vec<_>>(),
                expected
            );
        }
        let mut record = display_record(EventKind::LogLine {
            level: crate::events::LogLevel::Info,
            line: "first\nsecond\r\n".into(),
        });
        record.corr_id = CorrId::new()
            .with_run("owner.fanout.1.C")
            .with_stage("impl")
            .with_task("3.a3f1");
        assert_eq!(
            text_label(&record, "owner"),
            "fanout.1.C / impl / task 3.a3f1"
        );
        let expected = vec![
            "[1970-01-01T00:00:01.234Z] [fanout.1.C / impl / task 3.a3f1] first",
            "[1970-01-01T00:00:01.234Z] [fanout.1.C / impl / task 3.a3f1] second\r",
            "[1970-01-01T00:00:01.234Z] [fanout.1.C / impl / task 3.a3f1] ",
        ];
        assert_eq!(record.render_text("owner"), expected);
        assert_eq!(
            record.render_text_lines("owner").collect::<Vec<_>>(),
            expected
        );
        let mut record = display_record(EventKind::StreamReset);
        record.corr_id = CorrId::new();
        assert_eq!(text_label(&record, "owner"), "");
    }

    #[test]
    fn all_event_bodies_and_skips_are_explicit() {
        let cases = [
            (
                serde_json::json!({"type":"exec_output","text":"\nfirst\r\n\nlast\r\n","is_stderr":false,"ts":"ignored"}),
                Some("\nfirst\r\n\nlast\r\n"),
            ),
            (
                serde_json::json!({"type":"exec_output","text":"","is_stderr":false,"ts":"ignored"}),
                Some(""),
            ),
            (
                serde_json::json!({"type":"exec_output","text":"\nfirst\r\n\nlast\r\n","is_stderr":true,"ts":"ignored"}),
                Some("! \n! first\r\n! \n! last\r\n! "),
            ),
            (
                serde_json::json!({"type":"exec_output","text":"","is_stderr":true,"ts":"ignored"}),
                Some("! "),
            ),
            (
                serde_json::json!({"type":"turn_complete","turn":2,"text":"hello","tool_calls":["Read", "Write"]}),
                Some("turn 2: hello\ntools: Read, Write"),
            ),
            (
                serde_json::json!({"type":"done","text":"fallback","summary":""}),
                Some("done: fallback"),
            ),
            (
                serde_json::json!({"type":"done","text":"fallback","summary":" "}),
                Some("done:  "),
            ),
            (
                serde_json::json!({"type":"done","text":"","summary":""}),
                Some("done: "),
            ),
            (
                serde_json::json!({"type":"tool_result","duration_secs":1.5,"id":"1","name":"Read","call":"file","display":{"text":"first\r\nsecond\n","keep":"start","note":null},"status":"succeeded"}),
                Some("◆ file: first"),
            ),
            (
                serde_json::json!({"type":"tool_result","duration_secs":1.5,"id":"1","name":"Read","call":"file","display":{"text":"","keep":"start","note":null},"status":"succeeded"}),
                Some("◆ file: "),
            ),
            (
                serde_json::json!({"type":"tool_result","duration_secs":1.5,"id":"1","name":"Read","call":"file","display":{"text":"\nsecond","keep":"start","note":null},"status":"succeeded"}),
                Some("◆ file: second"),
            ),
            (
                serde_json::json!({"type":"tool_result","duration_secs":1.5,"id":"2","name":"Bash","call":"command","display":{"text":"first\nlast\n","keep":"end","note":null},"status":"succeeded"}),
                Some("◆ command: last"),
            ),
            (
                serde_json::json!({"type":"tool_result","duration_secs":1.5,"id":"3","name":"Bash","call":"command","display":{"text":"details","keep":"end","note":"exit 2"},"status":"failed"}),
                Some("◆ command: exit 2"),
            ),
            (
                serde_json::json!({"type":"run_started","definition":"pipeline","stage":""}),
                Some("run started: pipeline"),
            ),
            (
                serde_json::json!({"type":"run_failed","exit_code":2,"error":""}),
                Some("run failed (exit 2)"),
            ),
            (
                serde_json::json!({"type":"log_line","level":"info","line":"hello"}),
                Some("hello"),
            ),
            (
                serde_json::json!({"type":"exec_output","text":"hello","is_stderr":true,"ts":"ignored"}),
                Some("! hello"),
            ),
            (
                serde_json::json!({"type":"turn_complete","turn":1,"text":"hello","tool_calls":[]}),
                Some("turn 1: hello"),
            ),
            (
                serde_json::json!({"type":"done","text":"hello","summary":"summary"}),
                Some("done: summary"),
            ),
            (
                serde_json::json!({"type":"done","text":"","summary":"summary"}),
                Some("done: summary"),
            ),
            (
                serde_json::json!({"type":"tool_result","duration_secs":1.5,"id":"1","name":"Read","call":"file","display":{"text":"body","keep":"start","note":null},"status":"succeeded"}),
                Some("◆ file: body"),
            ),
            (
                serde_json::json!({"type":"run_started","definition":"pipeline","stage":"build"}),
                Some("run started: pipeline at build"),
            ),
            (
                serde_json::json!({"type":"run_completed","exit_code":0}),
                Some("run completed (exit 0)"),
            ),
            (
                serde_json::json!({"type":"run_failed","exit_code":2}),
                Some("run failed (exit 2)"),
            ),
            (
                serde_json::json!({"type":"run_failed","exit_code":2,"error":"oops"}),
                Some("run failed (exit 2): oops"),
            ),
            (
                serde_json::json!({"type":"run_stopped"}),
                Some("run stopped"),
            ),
            (
                serde_json::json!({"type":"run_removed"}),
                Some("run removed"),
            ),
            (
                serde_json::json!({"type":"stage_transition","stage":"build"}),
                Some("→ build"),
            ),
            (
                serde_json::json!({"type":"stage_transition","stage":"build","sub_stage":"test"}),
                Some("→ build/test"),
            ),
            (
                serde_json::json!({"type":"stage_boundary","stage_run_id":"1","stage":"build","stage_type":"exec","active":true}),
                Some("stage build (exec) started"),
            ),
            (
                serde_json::json!({"type":"stage_boundary","stage_run_id":"1","stage":"build","stage_type":"exec","active":false}),
                Some("stage build (exec) ended"),
            ),
            (
                serde_json::json!({"type":"bail","reason":"stop"}),
                Some("bail: stop"),
            ),
            (serde_json::json!({"type":"ended","reason":"stop"}), None),
            (
                serde_json::json!({"type":"operator_message","text":"hello"}),
                Some("operator: hello"),
            ),
            (
                serde_json::json!({"type":"error","message":"oops","turn":"1"}),
                Some("error: oops"),
            ),
            (
                serde_json::json!({"type":"system_warning","message":"oops"}),
                Some("warning: oops"),
            ),
            (
                serde_json::json!({"type":"turn_started","stage_run_id":"1"}),
                None,
            ),
            (
                serde_json::json!({"type":"stream_chunk","text":"partial"}),
                None,
            ),
            (
                serde_json::json!({"type":"reasoning_chunk","text":"partial"}),
                None,
            ),
            (
                serde_json::json!({"type":"tool_output_chunk","id":"1","name":"Read","call":"file","text":"partial"}),
                None,
            ),
            (serde_json::json!({"type":"stream_reset"}), None),
            (
                serde_json::json!({"type":"usage_committed","revision":1,"usage":{"revision":1}}),
                None,
            ),
        ];
        for (value, expected) in cases {
            let record = display_record(serde_json::from_value(value.clone()).unwrap());
            if let EventKind::ExecOutput { text, .. } = &record.event {
                assert_eq!(
                    text_body(&record).as_deref(),
                    Some(text.as_str()),
                    "{value}"
                );
            } else {
                assert_eq!(text_body(&record).as_deref(), expected, "{value}");
            }
            let lines: Vec<_> = expected
                .into_iter()
                .flat_map(|body| body.split('\n'))
                .map(|part| format!("[1970-01-01T00:00:01.234Z] {part}"))
                .collect();
            assert_eq!(record.render_text("owner"), lines, "{value}");
            assert_eq!(
                record.render_text_lines("owner").collect::<Vec<_>>(),
                lines,
                "{value}"
            );
        }
        let record = display_record(
            serde_json::from_str(
                r#"{"type":"token_usage","prompt_tokens":42,"turns":1,"last_prompt_tokens":7}"#,
            )
            .unwrap(),
        );
        assert!(record.render_text("owner").is_empty());
        let record = display_record(
            serde_json::from_value(serde_json::json!({
                "type": "model_call_usage", "usage": {
                    "request_id": "1", "provider": "test", "model": "model", "agent_id": "agent",
                    "reported": true, "completed": true, "raw": {}, "usage": {"turns": 0}
                }
            }))
            .unwrap(),
        );
        assert!(record.render_text("owner").is_empty());
    }

    #[test]
    fn render_text_only_renders_logs_and_preserves_empty_and_cr_parts() {
        let mut record = LogRecord {
            ts: 1_234,
            seq: 42,
            corr_id: CorrId::new().with_run("record-test"),
            model: None,
            task_kind: None,
            event: EventKind::StreamReset,
        };
        assert!(record.render_text("record-test").is_empty());
        record.event = EventKind::StreamChunk {
            text: "not a log".into(),
        };
        assert!(record.render_text("record-test").is_empty());
        let stamp = "[1970-01-01T00:00:01.234Z]";
        for (text, parts) in [
            ("", vec![""]),
            ("one line", vec!["one line"]),
            (
                "\nfirst\r\n\nlast\r\n",
                vec!["", "first\r", "", "last\r", ""],
            ),
            ("\r", vec!["\r"]),
        ] {
            record.event = EventKind::LogLine {
                level: crate::events::LogLevel::Info,
                line: text.into(),
            };
            let expected: Vec<String> =
                parts.iter().map(|part| format!("{stamp} {part}")).collect();
            assert_eq!(
                record.render_text("record-test"),
                expected,
                "input: {text:?}"
            );
        }
    }
}
