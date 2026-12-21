//! Live-first read-only view resolution shared by definition and artifact readers.

use std::sync::Arc;

use serde_json::Value;

use crate::definition::StaticDefinition;
use crate::executor::gremlin::{GremlinStatus, GremlinView};
use crate::executor::RunError;

use super::error_response;
use super::run_registry::RunRegistry;

/// Prefer registered backing; map persisted absence and read errors to wire errors.
pub(crate) async fn resolve_view_for_id(
    id: &str,
    registry: &Arc<RunRegistry>,
) -> Result<GremlinView<Result<GremlinStatus, RunError>>, Value> {
    if let Some(view) = registry.get_run_view(id).await {
        return Ok(view);
    }
    GremlinView::persisted(id)
        .map_err(|e| error_response(&format!("gremlin {id}: {e}")))?
        .ok_or_else(|| error_response(&format!("unknown gremlin {id:?}")))
}

pub(super) async fn read_definition(
    id: &str,
    registry: &Arc<RunRegistry>,
) -> Result<StaticDefinition, Value> {
    let view = resolve_view_for_id(id, registry).await?;
    // Parse authoritative committed bytes away from the async executor.
    tokio::task::spawn_blocking(move || -> Result<StaticDefinition, String> {
        let bytes = view.definition_bytes().map_err(|error| error.to_string())?;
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
        crate::executor::gremlin::publication::initialize(
            &store,
            &serde_json::to_vec(&definition).unwrap(),
        )
        .unwrap();
        let (shutdown, _) = tokio::sync::watch::channel(false);
        (store, Arc::new(RunRegistry::new(shutdown)))
    }

    #[tokio::test]
    async fn committed_definition_errors_do_not_fall_back_to_alias() {
        let _sandbox = Sandbox::new();
        let (store, registry) = fixture();
        for revision in [Value::Null, json!(123), json!("missing")] {
            {
                let store = &store;
                let checkpoint = store.read_checkpoint().expect("read fixture checkpoint");
                let mut candidate = checkpoint
                    .decode_object()
                    .expect("decode fixture checkpoint");
                candidate.insert("definition_revision".into(), revision);
                let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
                assert_eq!(
                    store
                        .replace_checkpoint(checkpoint.version(), &bytes)
                        .expect("replace fixture checkpoint"),
                    crate::executor::state::contracts::CheckpointWrite::Applied
                );
            }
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
