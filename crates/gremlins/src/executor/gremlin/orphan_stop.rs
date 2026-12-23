//! Persisted stop policy under the registry's exact inactive-run authority.

use serde_json::{json, Value};

use super::Gremlin;
use crate::executor::state::{self, contracts::StateError};
use crate::executor::supervisor::run_registry::InactiveRunClaim;

pub(in crate::executor) enum PersistedStop {
    Unknown,
    AlreadyDone,
    AlreadyStopped,
    MarkedStopped,
    UpdateFailed(String),
}

impl Gremlin {
    pub(in crate::executor) fn stop_orphan_claimed(claim: &InactiveRunClaim) -> PersistedStop {
        let backing = match state::open_checkpoint_edit(claim.id()) {
            Ok(Some(backing)) => backing,
            Ok(None) | Err(_) => return PersistedStop::Unknown,
        };
        if let Ok(initial) = backing
            .read_snapshot()
            .and_then(|snapshot| snapshot.decode_object())
        {
            if initial.get("id").and_then(Value::as_str) != Some(claim.id()) {
                return PersistedStop::Unknown;
            }
            match initial.get("status").and_then(Value::as_str) {
                Some("done") => return PersistedStop::AlreadyDone,
                Some("stopped") => return PersistedStop::AlreadyStopped,
                _ => {}
            }
        }

        let update = || -> Result<PersistedStop, StateError> {
            let edit = backing.begin_edit()?;
            let mut checkpoint = edit.snapshot().decode_object()?;
            if checkpoint.get("id").and_then(Value::as_str) != Some(claim.id()) {
                return Ok(PersistedStop::Unknown);
            }
            checkpoint.insert("status".into(), json!("stopped"));
            checkpoint.insert("ended_at".into(), json!(state::now_stamp()));
            let bytes = serde_json::to_vec(&checkpoint)?;
            edit.install(&bytes)?;
            Ok(PersistedStop::MarkedStopped)
        };
        update().unwrap_or_else(|error| PersistedStop::UpdateFailed(error.to_string()))
    }
}
