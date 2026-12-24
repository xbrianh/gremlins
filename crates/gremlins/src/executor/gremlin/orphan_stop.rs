//! Persisted stop policy for an inactive run whose ID lock the caller holds.

use serde_json::{json, Value};

use super::Gremlin;
use crate::executor::state::{
    self,
    contracts::{CheckpointWrite, StateError},
};

pub(in crate::executor) enum PersistedStop {
    Unknown,
    AlreadyDone,
    AlreadyStopped,
    MarkedStopped,
    UpdateFailed(String),
}

impl Gremlin {
    pub(in crate::executor) fn stop_orphan(id: &str) -> PersistedStop {
        let store = match super::discovery::optional(id) {
            Ok(Some(store)) => store,
            Ok(None) | Err(_) => return PersistedStop::Unknown,
        };
        let update = || -> Result<PersistedStop, StateError> {
            loop {
                let snapshot = store.read_checkpoint()?;
                let mut checkpoint = snapshot.decode_object()?;
                if checkpoint.get("id").and_then(Value::as_str) != Some(id) {
                    return Ok(PersistedStop::Unknown);
                }
                match checkpoint.get("status").and_then(Value::as_str) {
                    Some("done") => return Ok(PersistedStop::AlreadyDone),
                    Some("stopped") => return Ok(PersistedStop::AlreadyStopped),
                    _ => {}
                }
                checkpoint.insert("status".into(), json!("stopped"));
                checkpoint.insert("ended_at".into(), json!(state::now_stamp()));
                let bytes = serde_json::to_vec(&checkpoint)?;
                if store.replace_checkpoint(snapshot.version(), &bytes)? == CheckpointWrite::Applied
                {
                    return Ok(PersistedStop::MarkedStopped);
                }
            }
        };
        update().unwrap_or_else(|error| PersistedStop::UpdateFailed(error.to_string()))
    }
}
