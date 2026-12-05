//! Native bus identities.

use super::render_context::Target;
use crate::daemon_client::Execution;
use gremlins::log_record::LogRecord;
use serde_json::Value;

#[derive(Debug)]
pub(super) enum StreamFrame<'a> {
    Notice(&'a str),
    Record(Box<LogRecord>),
    Other,
}

impl<'a> StreamFrame<'a> {
    pub(super) fn classify(value: &'a Value) -> Self {
        if value.get("event").is_some() {
            return LogRecord::from_value(value)
                .map(|record| Self::Record(Box::new(record)))
                .unwrap_or(Self::Other);
        }
        match value["type"].as_str() {
            Some(
                kind @ ("lagged" | "reconnecting" | "reconnected" | "transport_error" | "error"),
            ) => Self::Notice(kind),
            _ => Self::Other,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Invocation {
    pub run_id: String,
    pub stage: String,
    pub stage_type: String,
    pub stage_run_id: String,
}

struct Identity<'a> {
    run_id: &'a str,
    stage: Option<&'a str>,
    stage_type: Option<&'a str>,
    stage_run_id: &'a str,
}

impl<'a> Identity<'a> {
    fn from_record(record: &'a LogRecord) -> Option<Self> {
        let corr = &record.corr_id;
        Some(Self {
            run_id: corr.run()?,
            stage: corr.stage(),
            stage_type: corr.stage_type(),
            stage_run_id: corr.stage_run_id()?,
        })
    }
}

pub(super) fn invocation_from_frame(frame: &Value) -> Option<Invocation> {
    let record = LogRecord::from_value(frame).ok()?;
    invocation_from_record(&record)
}

pub(super) fn invocation_from_record(record: &LogRecord) -> Option<Invocation> {
    let identity = Identity::from_record(record)?;
    Some(Invocation {
        run_id: identity.run_id.to_owned(),
        stage: identity.stage?.to_owned(),
        stage_type: identity.stage_type?.to_owned(),
        stage_run_id: identity.stage_run_id.to_owned(),
    })
}

pub(super) fn watch_target_from_frame(frame: &Value) -> Option<Target> {
    let record = LogRecord::from_value(frame).ok()?;
    watch_target_from_record(&record)
}

pub(super) fn watch_target_from_record(record: &LogRecord) -> Option<Target> {
    Target::project(&record.corr_id)
}

pub(super) fn stream_identity_from_record(record: &LogRecord) -> Option<(String, String, String)> {
    let identity = Identity::from_record(record)?;
    Some((
        identity.run_id.to_owned(),
        identity.stage.unwrap_or_default().to_owned(),
        identity.stage_run_id.to_owned(),
    ))
}

impl Execution {
    /// Native watch identity, independent of debugger attachment metadata.
    pub(super) fn from_bus_frame(frame: &Value) -> Option<Self> {
        let record = LogRecord::from_value(frame).ok()?;
        let identity = Identity::from_record(&record)?;
        Some(Self {
            run_id: identity.run_id.to_owned(),
            stage_run_id: identity.stage_run_id.to_owned(),
            nonce: 0,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn stream_frames_keep_notices_separate_from_records() {
        for kind in [
            "lagged",
            "reconnecting",
            "reconnected",
            "transport_error",
            "error",
        ] {
            let notice = json!({"type": kind, "message": "unchanged"});
            assert!(
                matches!(StreamFrame::classify(&notice), StreamFrame::Notice(found) if found == kind)
            );
            let malformed = json!({"type": kind, "event": {"type": "stream_chunk", "text": "bad"}});
            assert!(matches!(
                StreamFrame::classify(&malformed),
                StreamFrame::Other
            ));
        }
        let record = json!({"ts": 1, "seq": 1, "corr_id": "r:run:x:exact",
            "event": {"type": "stream_chunk", "text": "hello"}});
        assert!(matches!(
            StreamFrame::classify(&record),
            StreamFrame::Record(_)
        ));
        assert!(invocation_from_frame(&record).is_none());
        assert!(Execution::from_bus_frame(&record).is_some());
        for other in [
            Value::Null,
            json!(9),
            json!({"type": "stream_chunk", "text": "flat"}),
        ] {
            assert!(matches!(StreamFrame::classify(&other), StreamFrame::Other));
            assert!(invocation_from_frame(&other).is_none());
        }
    }

    #[test]
    fn identity_projections_preserve_their_distinct_requirements() {
        for (corr_id, stage, stage_type) in [
            ("r:run:x:exact", None, None),
            ("r:run:x:exact:y:agent", None, Some("agent")),
            ("r:run:s:chat:x:exact", Some("chat"), None),
            ("r:run:s:chat:x:exact:y:agent", Some("chat"), Some("agent")),
        ] {
            let frame = json!({"ts": 1, "seq": 1, "corr_id": corr_id,
                "event": {"type": "stream_chunk", "text": "hello"}});
            let execution = Execution::from_bus_frame(&frame).unwrap();
            assert_eq!(execution.run_id, "run");
            assert_eq!(execution.stage_run_id, "exact");
            assert_eq!(execution.nonce, 0);
            let record = LogRecord::from_value(&frame).unwrap();
            let invocation = stage.zip(stage_type).map(|(stage, stage_type)| Invocation {
                run_id: "run".into(),
                stage: stage.into(),
                stage_type: stage_type.into(),
                stage_run_id: "exact".into(),
            });
            assert_eq!(invocation_from_record(&record), invocation);
            assert_eq!(invocation_from_frame(&frame), invocation);
            assert_eq!(
                stream_identity_from_record(&record),
                Some((
                    "run".into(),
                    stage.unwrap_or_default().into(),
                    "exact".into()
                ))
            );
            assert_eq!(
                watch_target_from_record(&record),
                watch_target_from_frame(&frame)
            );
            assert_eq!(
                watch_target_from_frame(&frame),
                Some(match stage {
                    Some(stage) => Target::invocation("run", stage, "exact"),
                    None => Target::project(&"r:run:x:exact".parse().unwrap()).unwrap(),
                })
            );
        }
    }

    #[test]
    fn execution_projections_require_run_and_invocation_ids() {
        for corr_id in [
            "s:chat:x:exact:y:agent",
            "r:run:s:chat:y:agent",
            "s:chat:y:agent",
        ] {
            let frame = json!({"ts": 1, "seq": 1, "corr_id": corr_id,
                "event": {"type": "stream_chunk", "text": "hello"}});
            let record = LogRecord::from_value(&frame).unwrap();
            assert!(invocation_from_record(&record).is_none(), "{corr_id}");
            assert!(invocation_from_frame(&frame).is_none(), "{corr_id}");
            assert_eq!(
                watch_target_from_frame(&frame).is_some(),
                record.corr_id.run().is_some()
            );
            assert!(stream_identity_from_record(&record).is_none(), "{corr_id}");
            assert!(Execution::from_bus_frame(&frame).is_none(), "{corr_id}");
        }
    }

    #[test]
    fn watch_targets_project_available_segments() {
        for (corr, expected) in [
            ("r:P", Some("r:P")),
            ("r:P:s:review", Some("r:P:s:review")),
            ("r:P:x:inv", Some("r:P:x:inv")),
            ("r:P:s:review:x:inv", Some("r:P:s:review:x:inv")),
            (
                "r:P:s:review:k:task.child:t:2:c:tool:a:1:x:inv:q:turn:y:agent",
                Some("r:P:s:review:x:inv"),
            ),
            ("r:P:k:task.child", Some("r:P")),
            ("s:review:x:inv", None),
        ] {
            let frame = json!({"ts": 1, "seq": 1, "corr_id": corr,
                "event": {"type": "stream_chunk", "text": "hello"}});
            let record = LogRecord::from_value(&frame).unwrap();
            let expected = expected.map(|corr| corr.parse::<gremlins::events::CorrId>().unwrap());
            assert_eq!(
                watch_target_from_frame(&frame).as_deref(),
                expected.as_ref(),
                "{corr}"
            );
            assert_eq!(
                watch_target_from_record(&record).as_deref(),
                expected.as_ref(),
                "{corr}"
            );
        }
    }

    #[test]
    fn native_bus_identity_needs_no_debugger_metadata() {
        let frame = json!({"ts": 1, "seq": 1,
            "corr_id":"r:session_chat:s:chat:k:2.a3f1:x:invocation:y:agent",
            "event": {"type":"stream_chunk", "text":"hello"}});
        let execution = Execution::from_bus_frame(&frame).unwrap();
        assert_eq!(execution.run_id, "session_chat");
        assert_eq!(execution.stage_run_id, "invocation");
        assert_eq!(execution.nonce, 0);
        let invocation = invocation_from_frame(&frame).unwrap();
        assert_eq!(invocation.stage, "chat");
        assert_eq!(invocation.stage_type, "agent");
        for value in [
            Value::Null,
            json!(""),
            json!("r:session_chat"),
            json!(9),
            json!("r:session_chat:s:chat:y:agent"),
            json!("s:chat:x:invocation:y:agent"),
        ] {
            let mut invalid = frame.clone();
            invalid["corr_id"] = value;
            assert!(Execution::from_bus_frame(&invalid).is_none());
        }
    }
}
