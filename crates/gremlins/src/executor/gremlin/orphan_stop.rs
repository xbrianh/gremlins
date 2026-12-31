//! Persisted stop policy for an inactive run whose ID lock the caller holds.

use serde_json::{json, Value};

use super::checkpoint_edit::{edit_checkpoint, Change};
use super::Gremlin;
use crate::executor::state::contracts::StateError;

pub(in crate::executor) enum PersistedStop {
    Unknown,
    AlreadyDone,
    AlreadyStopped,
    MarkedStopped,
    UpdateFailed(String),
}

impl Gremlin {
    pub(in crate::executor) async fn stop_orphan(id: &str) -> PersistedStop {
        let store = match super::discovery::optional(id).await {
            Ok(Some(store)) => store,
            Ok(None) => return PersistedStop::Unknown,
            Err(error) => return PersistedStop::UpdateFailed(error.to_string()),
        };
        edit_checkpoint(store.as_ref(), |checkpoint| {
            if checkpoint.get("id").and_then(Value::as_str) != Some(id) {
                return Ok(Change::Keep(PersistedStop::Unknown));
            }
            match checkpoint.get("status").and_then(Value::as_str) {
                Some("done") => return Ok(Change::Keep(PersistedStop::AlreadyDone)),
                Some("stopped") => return Ok(Change::Keep(PersistedStop::AlreadyStopped)),
                _ => {}
            }
            checkpoint.insert("status".into(), json!("stopped"));
            checkpoint.insert("ended_at".into(), json!(crate::core::clock::now_stamp()));
            Ok::<_, StateError>(Change::Write(PersistedStop::MarkedStopped))
        })
        .await
        .unwrap_or_else(|error| PersistedStop::UpdateFailed(error.to_string()))
    }
}
