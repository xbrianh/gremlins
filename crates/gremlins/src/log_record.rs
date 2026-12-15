//! JSONL persistence envelope for a run's bus events.

use gremlins_magic_bus::{CorrId, DispatchEvent};
use serde::{Deserialize, Serialize};

use crate::events::EventKind;

mod text;

/// Validated usage payload and correlation identity.
#[derive(Debug)]
pub(crate) struct UsageRecordParts {
    pub corr_id: CorrId,
    pub kind: crate::events::UsageRecordKind,
    pub usage: crate::events::ModelCallUsage,
}

/// Ignore non-JSON and unrelated events; reject malformed recognized usage records.
pub(crate) fn decode_usage_line(line: &[u8]) -> serde_json::Result<Option<UsageRecordParts>> {
    let value: serde_json::Value = match serde_json::from_slice(line) {
        Ok(value) => value,
        Err(_) => return Ok(None),
    };
    match value
        .get("event")
        .and_then(|event| event.get("type"))
        .and_then(serde_json::Value::as_str)
    {
        Some("model_call_usage" | "reported_aggregate") => {}
        _ => return Ok(None),
    }
    let record = LogRecord::from_value(&value)?;
    let Some((kind, usage)) = record.event.usage_record_parts() else {
        return Ok(None);
    };
    Ok(Some(UsageRecordParts {
        corr_id: record.corr_id,
        kind,
        usage: usage.clone(),
    }))
}

/// Encode a complete journal line while preserving dispatch metadata.
pub(crate) fn encode_usage_line(dispatch: &DispatchEvent<EventKind>) -> serde_json::Result<String> {
    LogRecordRef::from(dispatch).encode_line()
}

/// One bus event, retaining its emission time, identity, context, and sequence.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogRecord {
    pub ts: u64,
    pub seq: u64,
    #[serde(with = "corr_id_text")]
    pub corr_id: CorrId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_kind: Option<String>,
    pub event: EventKind,
}

/// Borrowed encoding view with the same wire format as the owned record.
#[derive(Serialize)]
pub(crate) struct LogRecordRef<'a> {
    ts: u64,
    seq: u64,
    #[serde(serialize_with = "corr_id_text::serialize")]
    corr_id: &'a CorrId,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    task_kind: Option<&'a str>,
    pub(crate) event: &'a EventKind,
}

impl<'a> LogRecordRef<'a> {
    /// Encode one complete JSONL record, including its line terminator.
    pub(crate) fn encode_line(&self) -> serde_json::Result<String> {
        let mut line = serde_json::to_string(self)?;
        line.push('\n');
        Ok(line)
    }
}

impl<'a> From<&'a DispatchEvent<EventKind>> for LogRecordRef<'a> {
    fn from(dispatch: &'a DispatchEvent<EventKind>) -> Self {
        Self {
            ts: dispatch.ts().wall_millis(),
            seq: dispatch.seq(),
            corr_id: dispatch.corr_id(),
            model: dispatch.context().model.as_deref(),
            task_kind: dispatch.context().task_kind.as_deref(),
            event: dispatch.kind(),
        }
    }
}

impl LogRecord {
    /// Select this run and its dot-delimited descendants without rewriting records.
    pub(crate) fn for_run<'a>(
        dispatch: &'a DispatchEvent<EventKind>,
        run_id: &str,
    ) -> Option<LogRecordRef<'a>> {
        let belongs = dispatch
            .corr_id()
            .run()
            .is_some_and(|run| CorrId::is_self_or_descendant(run, run_id));
        if !belongs {
            return None;
        }
        Some(LogRecordRef::from(dispatch))
    }

    /// Render display events, retaining empty parts and carriage returns.
    pub fn render_text(&self, owner: &str) -> Vec<String> {
        text::render_text_lines(self, owner).collect()
    }

    /// Lazily render body parts without buffering a multiline record.
    pub fn render_text_lines(&self, owner: &str) -> impl Iterator<Item = String> + '_ {
        text::render_text_lines(self, owner)
    }

    /// The readable event body, without timestamp or correlation labels.
    pub fn text_body(&self) -> Option<std::borrow::Cow<'_, str>> {
        text::text_body(self)
    }

    /// Encode an event as compact JSON, without a trailing newline.
    pub fn encode(event: &DispatchEvent<EventKind>) -> serde_json::Result<String> {
        serde_json::to_string(&LogRecordRef::from(event))
    }

    /// Decode a JSON value, validating both correlation identity and payload.
    pub fn from_value(value: &serde_json::Value) -> serde_json::Result<Self> {
        Self::deserialize(value)
    }

    /// Decode a JSON record, validating both correlation identity and payload.
    pub fn decode(line: &str) -> serde_json::Result<Self> {
        serde_json::from_str(line)
    }
}

mod corr_id_text {
    use super::*;
    use serde::{Deserializer, Serializer};
    use std::str::FromStr;

    pub(super) fn serialize<S: Serializer>(id: &CorrId, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(id)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<CorrId, D::Error> {
        let text = String::deserialize(deserializer)?;
        CorrId::from_str(&text).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn usage_dispatch(aggregate: bool) -> DispatchEvent<EventKind> {
        let usage = serde_json::from_value(serde_json::json!({
            "request_id": "request", "request_kind": "workflow",
            "provider": "provider", "model": "model", "agent_id": "agent",
            "reported": true, "completed": false,
            "raw": {"nested": [null, 3, "λ"]},
            "usage": {"prompt_tokens": 0, "completion_tokens": null, "turns": 2}
        }))
        .unwrap();
        DispatchEvent::new(
            CorrId::new().with_run("codec.child").with_stage("leaf"),
            if aggregate {
                EventKind::ReportedAggregate { usage }
            } else {
                EventKind::ModelCallUsage { usage }
            },
        )
    }

    #[test]
    fn usage_codec_round_trips_both_kinds() {
        for aggregate in [false, true] {
            let dispatch = usage_dispatch(aggregate);
            let line = encode_usage_line(&dispatch).unwrap();
            assert_eq!(line.lines().count(), 1);
            let parts = decode_usage_line(line.as_bytes()).unwrap().unwrap();
            assert_eq!(&parts.corr_id, dispatch.corr_id());
            let (kind, usage) = dispatch.kind().usage_record_parts().unwrap();
            assert_eq!(parts.kind, kind);
            assert_eq!(
                serde_json::to_value(parts.usage).unwrap(),
                serde_json::to_value(usage).unwrap()
            );
            let value: serde_json::Value = serde_json::from_str(&line).unwrap();
            assert!(value.get("accounting_stage_path").is_none());
            assert_eq!(
                value,
                serde_json::from_str::<serde_json::Value>(&LogRecord::encode(&dispatch).unwrap())
                    .unwrap()
            );
        }
        assert!(!EventKind::StreamReset.is_usage());
    }

    #[test]
    fn usage_codec_ignores_invalid_json_and_nonusage() {
        for line in [
            "",
            "{",
            "not json",
            "null",
            "[]",
            "{}",
            r#"{"event":{"type":"unknown"}}"#,
            r#"{"ts":false,"corr_id":[],"event":{"type":"stream_reset"}}"#,
            r#"{"event":{"type":null}}"#,
            r#"{"event":null}"#,
        ] {
            assert!(
                decode_usage_line(line.as_bytes()).unwrap().is_none(),
                "{line}"
            );
        }
        assert!(decode_usage_line(&[0xff]).unwrap().is_none());
    }

    #[test]
    fn usage_codec_rejects_malformed_recognized_records() {
        for aggregate in [false, true] {
            let dispatch = usage_dispatch(aggregate);
            assert!(dispatch.kind().is_usage());
            let valid: serde_json::Value =
                serde_json::from_str(&encode_usage_line(&dispatch).unwrap()).unwrap();
            for field in ["ts", "seq", "corr_id", "event"] {
                let mut bad = valid.clone();
                if field == "event" {
                    bad["event"].as_object_mut().unwrap().remove("usage");
                } else {
                    bad.as_object_mut().unwrap().remove(field);
                }
                assert!(
                    decode_usage_line(bad.to_string().as_bytes()).is_err(),
                    "{bad}"
                );
            }
            for usage in [
                serde_json::Value::Null,
                serde_json::json!(false),
                serde_json::json!({}),
            ] {
                let mut bad = valid.clone();
                bad["event"]["usage"] = usage;
                assert!(
                    decode_usage_line(bad.to_string().as_bytes()).is_err(),
                    "{bad}"
                );
            }
            for (field, value) in [
                ("corr_id", serde_json::Value::Null),
                ("corr_id", serde_json::json!([])),
                ("corr_id", serde_json::json!("invalid")),
                ("model", serde_json::json!(42)),
                ("task_kind", serde_json::json!(false)),
                ("ts", serde_json::json!(-1)),
                ("seq", serde_json::json!("1")),
            ] {
                let mut bad = valid.clone();
                bad[field] = value;
                assert!(
                    decode_usage_line(bad.to_string().as_bytes()).is_err(),
                    "{bad}"
                );
            }
        }
    }

    #[test]
    fn reported_aggregate_round_trips_and_suppresses_text() {
        let event = serde_json::json!({
            "type": "reported_aggregate",
            "usage": {
                "request_id": "aggregate-1", "request_kind": "workflow",
                "provider": "provider", "model": "model", "agent_id": "agent-1",
                "reported": true, "completed": true,
                "raw": {"input_tokens": 12, "details": {"cached": 3}},
                "usage": {"prompt_tokens": 12, "completion_tokens": 0, "turns": 0}
            }
        });
        let dispatch = DispatchEvent::new(
            CorrId::new().with_run("owner.child").with_stage("stage"),
            serde_json::from_value(event.clone()).unwrap(),
        )
        .with_context(gremlins_magic_bus::EventContext {
            model: Some("model".into()),
            task_kind: Some("review".into()),
        });
        let json = LogRecord::encode(&dispatch).unwrap();
        let value: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(value["event"], event);
        assert_eq!(
            LogRecord::for_run(&dispatch, "owner")
                .unwrap()
                .encode_line()
                .unwrap(),
            format!("{json}\n")
        );
        for record in [
            LogRecord::decode(&json).unwrap(),
            LogRecord::from_value(&value).unwrap(),
        ] {
            assert!(matches!(&record.event, EventKind::ReportedAggregate { .. }));
            assert_eq!(serde_json::to_value(&record).unwrap(), value);
            assert!(record.render_text("owner").is_empty());
            assert!(record.render_text_lines("owner").next().is_none());
        }
    }

    #[test]
    fn from_value_matches_decode() {
        for context in [false, true] {
            let mut value = serde_json::json!({
                "ts": 1234, "seq": 42,
                "corr_id": CorrId::new().with_run("record-test").with_stage("stage").to_string(),
                "event": {"type": "log_line", "level": "info", "line": "quotes: \" newline:\n Unicode: λ"}
            });
            if context {
                value["model"] = "test-model".into();
                value["task_kind"] = "review".into();
            }
            let original = value.clone();
            let record = LogRecord::from_value(&value).unwrap();
            let decoded = LogRecord::decode(&value.to_string()).unwrap();
            assert_eq!(
                serde_json::to_value(&record).unwrap(),
                serde_json::to_value(decoded).unwrap()
            );
            assert_eq!(value, original);
        }
    }

    #[test]
    fn from_value_rejects_invalid_flat_records_like_decode() {
        let valid = serde_json::json!({
            "ts": 1, "seq": 1,
            "corr_id": CorrId::new().with_run("record-test").to_string(),
            "event": {"type": "log_line", "level": "info", "line": "hello"}
        });
        let mut invalid = vec![serde_json::Value::Null, serde_json::json!({})];
        for field in ["ts", "seq", "corr_id", "event"] {
            let mut value = valid.clone();
            value.as_object_mut().unwrap().remove(field);
            invalid.push(value);
        }
        for (field, bad) in [
            ("ts", serde_json::json!(-1)),
            ("seq", serde_json::json!("1")),
            ("corr_id", serde_json::json!("not-a-corr-id")),
            ("model", serde_json::json!(42)),
            ("task_kind", serde_json::json!(false)),
            ("event", serde_json::json!({"type": "unknown"})),
            (
                "event",
                serde_json::json!({"type": "log_line", "level": "info"}),
            ),
        ] {
            let mut value = valid.clone();
            value[field] = bad;
            invalid.push(value);
        }
        for value in invalid {
            assert!(LogRecord::from_value(&value).is_err(), "{value}");
            assert!(LogRecord::decode(&value.to_string()).is_err(), "{value}");
        }
    }

    #[test]
    fn log_levels_round_trip_and_are_required_by_both_decoders() {
        for corr in [
            CorrId::new().with_run("level-test"),
            CorrId::new().with_daemon("executor"),
        ] {
            for level in ["error", "warn", "info", "debug"] {
                let value = serde_json::json!({
                    "ts": 1, "seq": 2, "corr_id": corr.to_string(),
                    "event": {"type": "log_line", "level": level, "line": "hello"}
                });
                for record in [
                    LogRecord::from_value(&value).unwrap(),
                    LogRecord::decode(&value.to_string()).unwrap(),
                ] {
                    assert_eq!(serde_json::to_value(record).unwrap(), value);
                }
                for invalid in [None, Some(serde_json::Value::Null), Some("trace".into())] {
                    let mut bad = value.clone();
                    bad["event"].as_object_mut().unwrap().remove("level");
                    if let Some(invalid) = invalid {
                        bad["event"]["level"] = invalid;
                    }
                    assert!(LogRecord::from_value(&bad).is_err(), "{bad}");
                    assert!(LogRecord::decode(&bad.to_string()).is_err(), "{bad}");
                }
            }
        }
    }

    #[test]
    fn for_run_selects_descendants_and_preserves_dispatch_metadata() {
        for corr in [
            CorrId::new().with_run("parent"),
            CorrId::new().with_run("parent.child"),
            CorrId::new().with_run("parent.child.grandchild"),
            CorrId::new()
                .with_run("parent")
                .with_stage("stage")
                .with_turn(2),
        ] {
            let dispatch = DispatchEvent::new(
                corr.clone(),
                EventKind::LogLine {
                    level: crate::events::LogLevel::Info,
                    line: "first\nsecond\n".into(),
                },
            )
            .with_context(gremlins_magic_bus::EventContext {
                model: Some("test-model".into()),
                task_kind: Some("review".into()),
            });
            let record = LogRecord::for_run(&dispatch, "parent").unwrap();
            assert_eq!(record.ts, dispatch.ts().wall_millis());
            assert_eq!(record.seq, dispatch.seq());
            assert_eq!(record.corr_id, &corr);
            assert!(std::ptr::eq(record.event, dispatch.kind()));
            assert!(std::ptr::eq(record.corr_id, dispatch.corr_id()));
            assert_eq!(record.model, Some("test-model"));
            assert_eq!(record.task_kind, Some("review"));
            assert!(matches!(record.event, EventKind::LogLine { line, .. }
                if line == "first\nsecond\n"));
        }

        for corr in [
            CorrId::new().with_run("parent:child"),
            CorrId::new().with_run("parent:child:grandchild"),
            CorrId::new().with_run("parent-other"),
            CorrId::new().with_run("foreign"),
            CorrId::new().with_daemon("executor"),
            CorrId::new(),
        ] {
            let dispatch = DispatchEvent::new(corr, EventKind::RunStopped {});
            assert!(LogRecord::for_run(&dispatch, "parent").is_none());
        }
    }

    #[test]
    fn descendant_stream_chunks_keep_the_original_record() {
        for run in ["parent", "parent.child", "parent.child.grandchild"] {
            let dispatch = DispatchEvent::new(
                CorrId::new().with_run(run).with_stage("stage"),
                EventKind::StreamChunk {
                    text: "first\nsecond\n".into(),
                },
            )
            .with_context(gremlins_magic_bus::EventContext {
                model: Some("test-model".into()),
                task_kind: Some("review".into()),
            });
            let record = LogRecord::for_run(&dispatch, "parent").unwrap();
            assert_eq!(
                record.encode_line().unwrap(),
                format!("{}\n", LogRecord::encode(&dispatch).unwrap())
            );
            assert!(std::ptr::eq(record.event, dispatch.kind()));
        }
    }

    #[test]
    fn for_run_preserves_nonlog_events() {
        let corr = CorrId::new().with_run("record-test");
        let dispatch = DispatchEvent::new(corr, EventKind::StreamReset);
        let record = LogRecord::for_run(&dispatch, "record-test").unwrap();
        assert!(matches!(record.event, EventKind::StreamReset));
        assert!(record.model.is_none());
        assert!(record.task_kind.is_none());
    }

    #[test]
    fn encode_line_is_one_jsonl_record_and_keeps_encode_compatibility() {
        let text = "quotes: \" slash: \\ newline:\nCR:\r tab:\t Unicode: λ";
        let dispatch = DispatchEvent::new(
            CorrId::new().with_run("record-test").with_stage("stage"),
            EventKind::LogLine {
                level: crate::events::LogLevel::Info,
                line: text.into(),
            },
        )
        .with_context(gremlins_magic_bus::EventContext {
            model: Some("model\nname".into()),
            task_kind: Some("review".into()),
        });
        let record = LogRecord::for_run(&dispatch, "record-test").unwrap();
        let line = record.encode_line().unwrap();
        let json = LogRecord::encode(&dispatch).unwrap();
        assert_eq!(line, format!("{json}\n"));
        assert_eq!(line.bytes().filter(|byte| *byte == b'\n').count(), 1);
        assert!(line.ends_with('\n'));
        assert!(!json.contains(['\n', '\r', '\t']));
        let value: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(
            value,
            serde_json::json!({
                "ts": dispatch.ts().wall_millis(),
                "seq": dispatch.seq(),
                "corr_id": dispatch.corr_id().to_string(),
                "model": "model\nname",
                "task_kind": "review",
                "event": { "type": "log_line", "level": "info", "line": text }
            })
        );
        let decoded = LogRecord::decode(&line).unwrap();
        assert_eq!(
            format!("{}\n", serde_json::to_string(&decoded).unwrap()),
            line
        );
    }

    #[test]
    fn usage_line_preserves_dispatch_without_projection_metadata() {
        let dispatch = DispatchEvent::new(
            CorrId::new()
                .with_run("record-test.child")
                .with_stage("leaf"),
            EventKind::StreamReset,
        )
        .with_context(gremlins_magic_bus::EventContext {
            model: Some("model".into()),
            task_kind: Some("Implement".into()),
        });
        let line = encode_usage_line(&dispatch).unwrap();
        assert!(line.ends_with('\n'));
        assert_eq!(line.lines().count(), 1);
        let value: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert!(value.get("accounting_stage_path").is_none());
        assert_eq!(
            value,
            serde_json::from_str::<serde_json::Value>(&LogRecord::encode(&dispatch).unwrap())
                .unwrap()
        );
        let decoded = LogRecord::decode(&line).unwrap();
        assert_eq!(&decoded.corr_id, dispatch.corr_id());
        assert_eq!(decoded.seq, dispatch.seq());
    }

    #[test]
    fn encode_line_omits_absent_context() {
        let dispatch = DispatchEvent::new(
            CorrId::new().with_run("record-test"),
            EventKind::StreamReset,
        );
        let record = LogRecord::for_run(&dispatch, "record-test").unwrap();
        let line = record.encode_line().unwrap();
        assert_eq!(line, format!("{}\n", LogRecord::encode(&dispatch).unwrap()));
        let value: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert!(value.get("model").is_none());
        assert!(value.get("task_kind").is_none());
    }

    #[test]
    fn borrowed_encoding_matches_owned_record_with_context_and_text() {
        let event = DispatchEvent::new(
            CorrId::new().with_run("record-test").with_stage("stage"),
            EventKind::StreamChunk {
                text: "Text with \"quotes\", a newline\n, and Unicode: λ".into(),
            },
        )
        .with_context(gremlins_magic_bus::EventContext {
            model: Some("test-model".into()),
            task_kind: Some("review".into()),
        });
        let owned = LogRecord {
            ts: event.ts().wall_millis(),
            seq: event.seq(),
            corr_id: event.corr_id().clone(),
            model: event.context().model.clone(),
            task_kind: event.context().task_kind.clone(),
            event: event.kind().clone(),
        };
        let json = LogRecord::encode(&event).unwrap();
        assert_eq!(json, serde_json::to_string(&owned).unwrap());
        let decoded = LogRecord::decode(&json).unwrap();
        assert_eq!(serde_json::to_string(&decoded).unwrap(), json);
    }

    #[test]
    fn compact_record_round_trips_and_omits_absent_context() {
        let corr = CorrId::new().with_run("record-test").with_stage("stage");
        let event = DispatchEvent::new(corr.clone(), EventKind::StreamReset);
        let json = LogRecord::encode(&event).unwrap();
        assert!(!json.contains('\n'));
        let value: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert!(value.get("model").is_none());
        assert!(value.get("task_kind").is_none());
        assert_eq!(value["corr_id"], corr.to_string());
        let record = LogRecord::decode(&json).unwrap();
        assert_eq!(record.corr_id, corr);
        assert_eq!(record.ts, event.ts().wall_millis());
        assert!(matches!(record.event, EventKind::StreamReset));
        assert!(LogRecord::decode("[old timestamp] old log").is_err());
        let mut invalid = value;
        invalid["corr_id"] = "not-a-corr-id".into();
        assert!(LogRecord::decode(&invalid.to_string()).is_err());
    }
}
