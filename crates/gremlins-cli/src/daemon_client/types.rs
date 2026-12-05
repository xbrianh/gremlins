use gremlins::events::{CorrId, EventContext, EventKind};
use gremlins::log_record::LogRecord;
use serde_json::{json, Value};

#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub(crate) struct Execution {
    pub run_id: String,
    pub stage_run_id: String,
    // Zero denotes an unpinned native bus identity; never send it as a nonce.
    pub nonce: u64,
}

impl Execution {
    pub(crate) fn input_request(&self, session: &str, req_id: &str) -> Value {
        let mut request = json!({"op":"input", "session_id":session,
            "target":super::stream::watch_selector(&self.run_id, None, Some(&self.stage_run_id)).to_string(),
            "req_id":req_id});
        if self.nonce != 0 {
            request["nonce"] = json!(self.nonce);
        }
        request
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) enum ChatRoute {
    Execution(Execution),
    Discontinuity { run_id: String },
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) struct ChatContext {
    pub corr_id: CorrId,
    pub context: EventContext,
}

impl ChatContext {
    pub(crate) fn from_record(record: &LogRecord) -> Self {
        Self {
            corr_id: record.corr_id.clone(),
            context: EventContext {
                model: record.model.clone(),
                task_kind: record.task_kind.clone(),
            },
        }
    }
}

/// Event, correlation turn, display ownership, and original record identity/context.
pub(crate) type ChatEvent = (
    EventKind,
    Option<String>,
    Option<ChatRoute>,
    Option<ChatContext>,
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn context_from_record_preserves_identity_and_optional_metadata() {
        for corr in [
            "r:run:q:turn",
            "r:run:k:1.ab:l:tool:q:turn",
            "r:run:k:1.ab.2.cd:q:turn",
        ] {
            for metadata in [false, true] {
                let mut frame = json!({"ts":1, "seq":2, "corr_id":corr,
                    "event":{"type":"stream_chunk", "text":"progress"}});
                if metadata {
                    frame["model"] = json!("provider/model");
                    frame["task_kind"] = json!("Scout");
                }
                let record = LogRecord::from_value(&frame).unwrap();
                let context = ChatContext::from_record(&record);
                assert_eq!(context.corr_id, record.corr_id);
                assert_eq!(context.context.model, record.model);
                assert_eq!(context.context.task_kind, record.task_kind);
                assert_eq!(context.corr_id.to_string(), corr);
                if corr.contains("2.cd") {
                    assert_eq!(context.corr_id.task(), Some("1.ab.2.cd"));
                    assert_eq!(context.corr_id.launch(), None);
                }
            }
        }
    }

    #[test]
    fn input_request_roundtrips_escaped_identity() {
        let execution = Execution {
            run_id: "run:%/雪".into(),
            stage_run_id: "invocation:%/雪".into(),
            nonce: 0,
        };
        let request = execution.input_request("owner", "7");
        let target: CorrId = request["target"].as_str().unwrap().parse().unwrap();
        assert_eq!(target.run(), Some(execution.run_id.as_str()));
        assert_eq!(target.stage_run_id(), Some(execution.stage_run_id.as_str()));
        assert!(target.stage().is_none());
        assert!(request.get("id").is_none());
        assert!(request.get("stage_run_id").is_none());
    }

    #[test]
    fn input_request_serializes_exact_identity_and_only_nonzero_nonce() {
        let mut execution = Execution {
            run_id: "run".into(),
            stage_run_id: "invocation".into(),
            nonce: 0,
        };
        let mut expected = json!({"op":"input", "session_id":"owner",
            "target":"r:run:x:invocation", "req_id":"7"});
        assert_eq!(execution.input_request("owner", "7"), expected);
        execution.nonce = 9;
        expected["nonce"] = json!(9);
        assert_eq!(execution.input_request("owner", "7"), expected);
    }
}
