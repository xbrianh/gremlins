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
        .await
        .map_err(|e| error_response(&format!("gremlin {id}: {e}")))?
        .ok_or_else(|| error_response(&format!("unknown gremlin {id:?}")))
}

pub(super) async fn read_definition(
    id: &str,
    registry: &Arc<RunRegistry>,
) -> Result<StaticDefinition, Value> {
    let view = resolve_view_for_id(id, registry).await?;
    let bytes = view
        .definition_bytes()
        .await
        .map_err(|error| error_response(&error.to_string()))?;
    // Parse authoritative committed bytes away from the async executor.
    tokio::task::spawn_blocking(move || -> Result<StaticDefinition, String> {
        StaticDefinition::from_expanded_bytes(&bytes)
            .map_err(|e| format!("failed to parse definition: {e}"))
    })
    .await
    .map_err(|e| format!("task join error: {e}"))
    .and_then(|result| result)
    .map_err(|message| error_response(&message))
}
