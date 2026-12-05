//! Live execution membership follows exact invocation boundaries, without tombstones.

use std::collections::HashMap;

use serde_json::Value;

use super::super::{protocol::Invocation, render_context::LiveExecution};

/// Full map access is intentional: live boundaries and store snapshots both update membership.
pub(crate) type LiveExecutions = HashMap<String, LiveExecution>;

impl From<Invocation> for LiveExecution {
    fn from(invocation: Invocation) -> Self {
        Self {
            run_id: invocation.run_id,
            stage: invocation.stage,
            stage_type: invocation.stage_type,
            stage_run_id: invocation.stage_run_id,
        }
    }
}

/// Returns whether the frame is a valid boundary, even if membership is unchanged.
pub(crate) fn apply_boundary(executions: &mut LiveExecutions, frame: &Value) -> bool {
    let Some((execution, active)) = boundary_from_frame(frame) else {
        return false;
    };
    let key = execution.key();
    if active {
        executions.insert(key, execution);
    } else {
        executions.remove(&key);
    }
    true
}

/// Boundary selectors remain payload data, while their run belongs to the record.
pub(crate) fn boundary_from_frame(frame: &Value) -> Option<(LiveExecution, bool)> {
    let record = gremlins::log_record::LogRecord::from_value(frame).ok()?;
    let gremlins::events::EventKind::StageBoundary {
        stage,
        stage_run_id,
        stage_type,
        active,
    } = record.event
    else {
        return None;
    };
    if [&stage, &stage_type, &stage_run_id]
        .iter()
        .any(|selector| selector.is_empty())
    {
        return None;
    }
    Some((
        LiveExecution {
            run_id: record.corr_id.run()?.to_owned(),
            stage,
            stage_run_id,
            stage_type,
        },
        active,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn boundaries_reject_missing_or_empty_payload_selectors() {
        let frame = json!({"ts": 1, "seq": 1, "corr_id": "r:A",
            "event": {"type": "stage_boundary", "stage": "work",
                "stage_run_id": "inv", "stage_type": "agent", "active": true}});
        let mut executions = LiveExecutions::new();
        for selector in ["stage", "stage_type", "stage_run_id"] {
            let mut invalid = frame.clone();
            invalid["event"][selector] = json!("");
            assert!(boundary_from_frame(&invalid).is_none());
            assert!(!apply_boundary(&mut executions, &invalid));
        }
        let mut missing = frame;
        missing["event"]
            .as_object_mut()
            .unwrap()
            .remove("stage_run_id");
        assert!(boundary_from_frame(&missing).is_none());
        assert!(!apply_boundary(&mut executions, &missing));
        assert!(executions.is_empty());
    }

    #[test]
    fn boundaries_keep_payload_selectors_and_take_run_from_record() {
        let mut executions = LiveExecutions::new();
        let mut frame = json!({"ts": 1, "seq": 1, "corr_id": "r:A",
            "event": {"type": "stage_boundary", "stage": "work",
                "stage_run_id": "inv", "stage_type": "agent", "active": true}});
        assert!(apply_boundary(&mut executions, &frame));
        let execution = executions.values().next().unwrap();
        assert_eq!(execution.run_id, "A");
        assert_eq!(execution.stage_run_id, "inv");
        frame["event"]["active"] = json!(false);
        assert!(apply_boundary(&mut executions, &frame));
        assert!(executions.is_empty());
    }
}
