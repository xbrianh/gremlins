//! Native bus identities.

use serde_json::Value;

use crate::daemon_client::Execution;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Invocation {
    pub run_id: String,
    pub stage: String,
    pub stage_type: String,
    pub stage_run_id: String,
}

pub(super) fn invocation_from_frame(frame: &Value) -> Option<Invocation> {
    let field = |key: &str| {
        frame[key]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };
    Some(Invocation {
        run_id: field("run_id").or_else(|| field("id"))?,
        stage: field("correlation_stage").or_else(|| field("stage"))?,
        stage_type: field("stage_type")?,
        stage_run_id: field("stage_run_id")?,
    })
}

impl Execution {
    /// Native watch identity, independent of debugger attachment metadata.
    pub(super) fn from_bus_frame(frame: &Value) -> Option<Self> {
        let field = |key: &str| frame[key].as_str().filter(|s| !s.trim().is_empty());
        Some(Self {
            run_id: field("run_id")?.to_owned(),
            stage_run_id: field("stage_run_id")?.to_owned(),
            nonce: 0,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn native_bus_identity_needs_no_debugger_metadata() {
        let frame = json!({"type":"stream_chunk", "run_id":"session_chat", "stage":"chat",
            "stage_run_id":"invocation", "sequence":12, "text":"hello"});
        let execution = Execution::from_bus_frame(&frame).unwrap();
        assert_eq!(execution.run_id, "session_chat");
        assert_eq!(execution.stage_run_id, "invocation");
        assert_eq!(execution.nonce, 0);
        for key in ["run_id", "stage_run_id"] {
            for value in [Value::Null, json!(""), json!(" "), json!(9)] {
                let mut invalid = frame.clone();
                invalid[key] = value;
                assert!(Execution::from_bus_frame(&invalid).is_none());
            }
        }
    }
}
