//! Live execution membership follows exact invocation boundaries, without tombstones.

use std::collections::HashMap;

use serde_json::Value;

use super::super::{
    protocol::{invocation_from_frame, Invocation},
    render_context::LiveExecution,
};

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
    if frame["type"] != "stage_boundary" {
        return false;
    }
    let Some(execution) = invocation_from_frame(frame) else {
        return false;
    };
    let Some(active) = frame["active"].as_bool() else {
        return false;
    };
    let execution = LiveExecution::from(execution);
    let key = execution.key();
    if active {
        executions.insert(key, execution);
    } else {
        executions.remove(&key);
    }
    true
}
