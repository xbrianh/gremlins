//! Live-first state-store resolution shared by persisted reads and query handlers.

use std::sync::Arc;

use serde_json::Value;

use crate::executor::state::{self, FileSystemStateStore};

use super::error_response;
use super::run_registry::RunRegistry;

/// Prefer the registered store; otherwise require an existing persisted state file.
pub(crate) async fn resolve_store_for_id(
    id: &str,
    registry: &Arc<RunRegistry>,
) -> Result<Arc<dyn state::StateStore + Send + Sync>, Value> {
    if let Some(store) = registry.get_run_store(id).await {
        return Ok(store);
    }
    let state_store = match FileSystemStateStore::open(id) {
        Ok(store) => store,
        Err(_) => return Err(error_response(&format!("unknown gremlin {id:?}"))),
    };
    let state_dir = state_store.root_dir().to_path_buf();
    if !state_dir.join("state.json").is_file() {
        return Err(error_response(&format!("unknown gremlin {id:?}")));
    }
    state::StateData::open(id)
        .map(|sd| sd.store_handle())
        .map_err(|e| error_response(&format!("gremlin {id}: {e}")))
}
