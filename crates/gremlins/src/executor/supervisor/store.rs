//! Live-first state-store resolution shared by persisted reads and query handlers.

use std::sync::Arc;

use serde_json::Value;

use crate::definition::StaticDefinition;
use crate::executor::gremlin::definition_bytes_from_store;
use crate::executor::state::{self, FileSystemStateStore};

use super::error_response;
use super::run_registry::RunRegistry;

/// Prefer the registered store; otherwise require an existing persisted state file.
pub(crate) async fn resolve_store_for_id(
    id: &str,
    registry: &Arc<RunRegistry>,
) -> Result<Arc<dyn state::contracts::StateStore + Send + Sync>, Value> {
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

pub(super) async fn read_definition(
    id: &str,
    registry: &Arc<RunRegistry>,
) -> Result<StaticDefinition, Value> {
    let store = resolve_store_for_id(id, registry).await?;
    // A committed revision is authoritative; runs without one use the alias.
    tokio::task::spawn_blocking(move || -> Result<StaticDefinition, String> {
        let bytes =
            definition_bytes_from_store(store.as_ref()).map_err(|error| error.to_string())?;
        StaticDefinition::from_expanded_bytes(&bytes, None, None)
            .map_err(|e| format!("failed to parse definition: {e}"))
    })
    .await
    .map_err(|e| format!("task join error: {e}"))
    .and_then(|result| result)
    .map_err(|message| error_response(&message))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::state::contracts::StateStore;
    use crate::executor::state::FileSystemStateStore;
    use crate::test_support::Sandbox;
    use serde_json::json;

    fn fixture() -> (FileSystemStateStore, Arc<RunRegistry>) {
        let initial = json!({"id": "gr-store-definition"});
        let store = FileSystemStateStore::create(
            "gr-store-definition",
            initial.as_object().unwrap(),
            false,
        )
        .unwrap();
        let definition = json!({"default_model": "openai/true", "stages": [
            {"name": "build/a", "type": "exec", "options": {"cmds": ["true"]}},
            {"name": "build/ab", "type": "exec", "options": {"cmds": ["true"]}},
            {"name": "review", "type": "agent", "prompt": ["Review."]}
        ]});
        store
            .initialize_definition(&serde_json::to_vec(&definition).unwrap())
            .unwrap();
        let (shutdown, _) = tokio::sync::watch::channel(false);
        (store, Arc::new(RunRegistry::new(shutdown)))
    }

    #[tokio::test]
    async fn committed_definition_errors_do_not_fall_back_to_alias() {
        let _sandbox = Sandbox::new();
        let (store, registry) = fixture();
        for revision in [Value::Null, json!(123), json!("missing")] {
            store.patch(
                &[],
                json!({"definition_revision": revision})
                    .as_object()
                    .unwrap(),
            );
            let error = match read_definition("gr-store-definition", &registry).await {
                Ok(_) => panic!("invalid committed revision used the definition alias"),
                Err(error) => error,
            };
            let message = error.to_string();
            assert!(
                message.contains("invalid definition_revision")
                    || message.contains("failed to read definition revision"),
                "{message}"
            );
        }
    }
}
