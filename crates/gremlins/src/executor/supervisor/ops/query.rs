//! Query and state-inspection op handlers: ls, status, info.
//! Also `snapshot` (publishes an immutable definition revision) and `artifact` (reads + the
//! `put` write path), which are query-like in that they inspect terminal
//! gremlins rather than driving lifecycle transitions.

use std::path::PathBuf;
use std::sync::Arc;

use serde_json::Value;

use crate::config;
use crate::definition::{GremlinDefinition, StaticDefinition};
use crate::executor::gremlin::{self, definition_bytes_from_store, Gremlin, GremlinStatus};
use crate::executor::state;
use crate::executor::state::FileSystemStateStore;
use crate::executor::str_field;

use super::super::run_registry::RunRegistry;
use super::super::store::resolve_store_for_id;
use super::super::{error_response, ok_response, valid_id};

async fn state_view_for_id(id: &str, registry: &Arc<RunRegistry>) -> Result<GremlinStatus, Value> {
    if let Some(store) = registry.get_run_store(id).await {
        let tree = store.state_tree();
        if tree.is_empty() {
            return Err(error_response(&format!("gremlin {id}: state is empty")));
        }
        return Ok(GremlinStatus::live(
            id,
            &tree,
            live_state_dir(&store, id),
            store.stage_error(),
        ));
    }
    let gremlin = Gremlin::from(id).map_err(|e| error_response(&format!("gremlin {id}: {e}")))?;
    Ok(gremlin.status_view())
}

fn live_state_dir(store: &Arc<dyn state::StateStore + Send + Sync>, id: &str) -> PathBuf {
    store
        .as_any()
        .and_then(|a| a.downcast_ref::<FileSystemStateStore>())
        .map(|fs| fs.root_dir().to_path_buf())
        .unwrap_or_else(|| config::state_root().join(format!("{id}-0001")))
}

// ---------------------------------------------------------------------------
// ls
// ---------------------------------------------------------------------------

#[cfg(test)]
mod query_tests {
    use super::*;
    use crate::test_support::Sandbox;
    use serde_json::json;

    #[tokio::test]
    async fn registry_view_keeps_running_even_when_persisted_status_is_terminal() {
        let _sandbox = Sandbox::new();
        let id = "gr-live-view";
        let initial = json!({"id": id, "status": "succeeded", "exit_code": 0});
        let store = FileSystemStateStore::create(id, initial.as_object().unwrap(), false).unwrap();
        let state_dir = store.root_dir().to_path_buf();
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let _gremlin = registry
            .register_chat_gremlin(
                id.to_owned(),
                Gremlin::from(id).unwrap(),
                crate::clients::cancel::CancelToken::new(),
            )
            .await;
        let view = state_view_for_id(id, &registry).await.unwrap();
        assert_eq!(view.status, "running");
        assert_eq!(view.exit_code(), Some(0));
        assert_eq!(view.common_json()["exit_code"], 0);
        assert_eq!(view.state_dir, state_dir);
        let persisted = Gremlin::from(id).unwrap().status_view();
        assert_eq!(persisted.status, "succeeded");
        assert_eq!(persisted.exit_code(), Some(0));
        registry.handle_run_finished(id.to_owned(), 0, false).await;
        let resolved = state_view_for_id(id, &registry).await.unwrap();
        assert_eq!(resolved.status, "done");
    }

    #[tokio::test]
    async fn status_reports_dead_persisted_process_as_orphan_unless_tracked() {
        let _sandbox = Sandbox::new();
        let mut child = std::process::Command::new("sh")
            .args(["-c", "exit 0"])
            .spawn()
            .unwrap();
        let pid = child.id();
        child.wait().unwrap();
        let id = "gr-dead-view";
        let initial = json!({"id": id, "status": "running", "pid": pid});
        let store = FileSystemStateStore::create(id, initial.as_object().unwrap(), false).unwrap();
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let request = json!({"id": id});
        let response = handle_status(&request, &registry).await;
        assert_eq!(response["status"], "orphan");
        let _gremlin = registry
            .register_chat_gremlin(
                id.to_owned(),
                Gremlin::from(id).unwrap(),
                crate::clients::cancel::CancelToken::new(),
            )
            .await;
        let response = handle_status(&request, &registry).await;
        assert_eq!(response["status"], "running");
        assert_eq!(state::StateStore::state_tree(&store)["status"], "running");
        registry.handle_run_finished(id.to_owned(), 0, false).await;
    }

    #[test]
    fn status_view_preserves_all_listing_usage_fields() {
        let tree = serde_json::json!({
            "token_usage": {
                "prompt_tokens": 123, "completion_tokens": 45, "reasoning_tokens": 6,
                "cached_input_tokens": 7, "cache_creation_input_tokens": 8, "turns": 9
            },
            "total_cost_usd": 1.25
        });
        let tree = tree.as_object().unwrap();
        let view = gremlin::GremlinStatus::from_tree("gr-usage", tree, Default::default());
        let expected = json!({
            "prompt_tokens": 123,
            "completion_tokens": 45,
            "reasoning_tokens": 6,
            "cached_input_tokens": 7,
            "cache_creation_input_tokens": 8,
            "turns": 9,
            "cost_usd": 1.25
        });
        assert_eq!(
            Value::Object(extract_token_cost_fields(
                view.token_usage.as_ref(),
                view.total_cost_usd,
            )),
            expected
        );
    }
}

fn extract_token_cost_fields(
    token_usage: Option<&Value>,
    total_cost_usd: Option<f64>,
) -> serde_json::Map<String, Value> {
    let mut fields = serde_json::Map::new();
    if let Some(tu) = token_usage.and_then(Value::as_object) {
        if let Some(v) = tu.get("prompt_tokens").and_then(|v| v.as_u64()) {
            fields.insert("prompt_tokens".into(), v.into());
        }
        if let Some(v) = tu.get("completion_tokens").and_then(|v| v.as_u64()) {
            fields.insert("completion_tokens".into(), v.into());
        }
        if let Some(v) = tu.get("reasoning_tokens").and_then(|v| v.as_u64()) {
            fields.insert("reasoning_tokens".into(), v.into());
        }
        if let Some(v) = tu.get("cached_input_tokens").and_then(|v| v.as_u64()) {
            fields.insert("cached_input_tokens".into(), v.into());
        }
        if let Some(v) = tu
            .get("cache_creation_input_tokens")
            .and_then(|v| v.as_u64())
        {
            fields.insert("cache_creation_input_tokens".into(), v.into());
        }
        if let Some(v) = tu.get("turns").and_then(|v| v.as_u64()) {
            fields.insert("turns".into(), v.into());
        }
    }
    if let Some(v) = total_cost_usd {
        fields.insert("cost_usd".into(), v.into());
    }
    fields
}

pub(crate) async fn handle_ls(_request: &Value, registry: &Arc<RunRegistry>) -> Value {
    let mut rows: Vec<Value> = Vec::new();

    let (ids, pairs) = registry.list_run_stores_with_ids().await;
    let live_ids: std::collections::HashSet<String> = ids.into_iter().collect();
    {
        for (id, store) in &pairs {
            let tree = store.state_tree();
            let stage = str_field(&tree, "stage");
            let started_at = str_field(&tree, "started_at");
            let project = str_field(&tree, "project_root");
            let launch = tree
                .get("metadata")
                .and_then(|v| v.get("cli"))
                .and_then(|v| v.get("launch_cmd"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();

            let mut row = serde_json::json!({
                "id": id,
                "status": "running",
                "stage": stage,
                "started_at": started_at,
                "project": project,
                "launch": launch,
            });
            if let Some(obj) = row.as_object_mut() {
                obj.extend(extract_token_cost_fields(
                    tree.get("token_usage"),
                    tree.get("total_cost_usd").and_then(Value::as_f64),
                ));
            }
            rows.push(row);
        }
    }

    for listing in gremlin::list_runs() {
        let view = listing.view;
        if live_ids.contains(&view.id) {
            continue;
        }
        let mut row = serde_json::json!({
            "id": view.id,
            "status": view.status,
            "stage": view.stage,
            "started_at": view.started_at,
            "project": view.project_root.to_string_lossy(),
            "launch": listing.launch_cmd,
        });
        if let Some(obj) = row.as_object_mut() {
            obj.extend(extract_token_cost_fields(
                view.token_usage.as_ref(),
                view.total_cost_usd,
            ));
        }
        rows.push(row);
    }

    rows.sort_by(|a, b| {
        a["started_at"]
            .as_str()
            .unwrap_or("")
            .cmp(b["started_at"].as_str().unwrap_or(""))
    });
    ok_response(serde_json::json!({"gremlins": rows}))
}

// ---------------------------------------------------------------------------
// status
// ---------------------------------------------------------------------------

pub(crate) async fn handle_status(request: &Value, registry: &Arc<RunRegistry>) -> Value {
    let id = match valid_id(request) {
        Ok(id) => id,
        Err(resp) => return resp,
    };
    match state_view_for_id(id, registry).await {
        Ok(view) => ok_response(Value::Object(view.common_json())),
        Err(resp) => resp,
    }
}

// ---------------------------------------------------------------------------
// info
// ---------------------------------------------------------------------------

pub(crate) async fn handle_definition(request: &Value, registry: &Arc<RunRegistry>) -> Value {
    let id = match valid_id(request) {
        Ok(id) => id,
        Err(response) => return response,
    };
    let _guard = registry.acquire_id_lock(id).await;
    let store = match resolve_store_for_id(id, registry).await {
        Ok(store) => store,
        Err(response) => return response,
    };
    let bytes = match definition_bytes_from_store(store.as_ref()) {
        Ok(bytes) => bytes,
        Err(error) => {
            return error_response(&format!(
                "gremlin {id}: cannot read definition: {}",
                error.query_message()
            ))
        }
    };
    match serde_json::from_slice::<Value>(&bytes) {
        Ok(definition) => ok_response(serde_json::json!({"id": id, "definition": definition})),
        Err(error) => error_response(&format!("gremlin {id}: invalid definition: {error}")),
    }
}

pub(crate) async fn handle_info(request: &Value, registry: &Arc<RunRegistry>) -> Value {
    let id = match valid_id(request) {
        Ok(id) => id,
        Err(resp) => return resp,
    };
    let view = match state_view_for_id(id, registry).await {
        Ok(view) => view,
        Err(resp) => return resp,
    };
    ok_response(Value::Object(view.info_json()))
}

// ---------------------------------------------------------------------------
// artifact
// ---------------------------------------------------------------------------

pub(crate) async fn handle_artifact(request: &Value, registry: &Arc<RunRegistry>) -> Value {
    let id = match valid_id(request) {
        Ok(id) => id,
        Err(resp) => return resp,
    };

    if request.get("exists").is_some() {
        return handle_artifact_exists(id, request, registry).await;
    }

    if request.get("scope").is_some() {
        return error_response("'scope' requires 'exists'");
    }

    if request.get("put").and_then(|v| v.as_str()).is_some() {
        let _guard = registry.acquire_id_lock(id).await;

        let is_running = registry.contains_run(id).await;
        if is_running {
            return error_response(&format!(
                "gremlin {id} is running — cannot write artifacts to an active gremlin"
            ));
        }

        let store = match state::StateData::open(id).map(|sd| sd.store_handle()) {
            Ok(s) => s,
            Err(e) => return error_response(&format!("gremlin {id}: {e}")),
        };

        let status = store.read_str("status");
        if status != "done" && status != "stopped" {
            return error_response(&format!(
                "gremlin {id}: status is {status:?} — artifact writes require done or stopped"
            ));
        }

        let artifact = request
            .get("artifact")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        if artifact.is_empty() {
            return error_response("missing 'artifact' field");
        }
        let content = request.get("put").and_then(|v| v.as_str()).unwrap();
        let uri = match crate::artifacts::uri::Uri::parse(artifact) {
            Ok(uri) => uri,
            Err(e) => return error_response(&format!("invalid artifact URI {artifact:?}: {e}")),
        };
        match store.write_into_registry(&uri, content).await {
            Ok(path) => {
                return ok_response(
                    serde_json::json!({ "id": id, "artifact": artifact, "path": path }),
                )
            }
            Err(e) => {
                return error_response(&format!("failed to write artifact {artifact:?}: {e}"))
            }
        }
    }

    let store = match resolve_store_for_id(id, registry).await {
        Ok(store) => store,
        Err(resp) => return resp,
    };

    let list = request
        .get("list")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    if list {
        let keys = store.keys().await;
        return ok_response(serde_json::json!({ "id": id, "keys": keys }));
    }

    let artifact = request
        .get("artifact")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    if artifact.is_empty() {
        return error_response("missing 'artifact' field");
    }

    let json_path = request.get("json_path").and_then(|v| v.as_str());
    match store.content(artifact, json_path).await {
        Ok(content) => ok_response(serde_json::json!({ "id": id, "content": content })),
        Err(e) => error_response(&format!("artifact {artifact:?}: {e}")),
    }
}

/// Validate one `--exists` URI: a file `artifact://` URI with a safe relative name.
fn valid_exists_uri(uri: &str) -> bool {
    uri.strip_prefix("artifact://").is_some_and(|name| {
        !name.contains(|c: char| c == '\\' || c.is_control())
            && name.split('/').all(|seg| !matches!(seg, "" | "." | ".."))
    })
}

/// Existence-only artifact query: replies with the missing URIs (request
/// order, deduplicated) or an operational error, which takes precedence.
async fn handle_artifact_exists(id: &str, request: &Value, registry: &Arc<RunRegistry>) -> Value {
    for conflicting in ["put", "list", "artifact", "json_path"] {
        if request.get(conflicting).is_some() {
            return error_response(&format!("'exists' conflicts with '{conflicting}'"));
        }
    }
    let Some(items) = request.get("exists").and_then(|v| v.as_array()) else {
        return error_response("'exists' must be an array of artifact URIs");
    };
    if items.is_empty() {
        return error_response("'exists' requires at least one artifact URI");
    }
    let mut uris: Vec<String> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for item in items {
        let Some(uri) = item.as_str() else {
            return error_response("'exists' entries must be strings");
        };
        if !valid_exists_uri(uri) {
            return error_response("expected an artifact:// URI with a safe relative name");
        }
        if seen.insert(uri) {
            uris.push(uri.to_string());
        }
    }

    let result = match request.get("scope") {
        None => {
            let store = match resolve_store_for_id(id, registry).await {
                Ok(store) => store,
                Err(resp) => return resp,
            };
            store
                .missing_artifacts(&uris)
                .await
                .map_err(|e| format!("gremlin {id}: {e}"))
        }
        Some(Value::String(token)) => registry.missing_in_scope(id, token, &uris),
        Some(_) => Err("'scope' must be a string".to_string()),
    };
    match result {
        Ok(missing) => ok_response(serde_json::json!({ "id": id, "missing": missing })),
        Err(e) => error_response(&e),
    }
}

#[cfg(test)]
#[path = "snapshot_tests.rs"]
mod snapshot_tests;

// ---------------------------------------------------------------------------
// snapshot
// ---------------------------------------------------------------------------

pub(crate) async fn handle_snapshot(request: &Value, registry: &Arc<RunRegistry>) -> Value {
    let id = match valid_id(request) {
        Ok(id) => id,
        Err(resp) => return resp,
    };

    let _guard = registry.acquire_id_lock(id).await;

    if let Err(e) = config::init_global() {
        return error_response(&format!("config init: {e}"));
    }

    let gremlin = match Gremlin::from(id) {
        Ok(g) => g,
        Err(e) => return error_response(&format!("gremlin {id}: {e}")),
    };

    let expected = gremlin.state.state_tree();
    let status = expected.get("status").and_then(Value::as_str).unwrap_or("");
    if status != "done" && status != "stopped" {
        return error_response(&format!(
            "gremlin {id}: status is {status:?} — snapshot requires done or stopped"
        ));
    }

    let definition_path = match gremlin.definition_path.clone() {
        Some(p) => p,
        None => {
            return error_response(&format!(
                "gremlin {id}: no definition path recorded in state"
            ))
        }
    };

    let default_model = config::global_config()
        .ok()
        .and_then(|c| c.default_model().map(String::from));

    let definition = match StaticDefinition::from_json5_file(
        &definition_path,
        gremlin.model_override.as_deref(),
        default_model.as_deref(),
    ) {
        Ok(d) => d,
        Err(e) => {
            return error_response(&format!(
                "gremlin {id}: failed to load definition from {}: {e}",
                definition_path.display()
            ))
        }
    };

    let bytes: Vec<u8> = match definition.serialize() {
        Ok(b) => b,
        Err(e) => {
            return error_response(&format!(
                "gremlin {id}: failed to serialize definition: {e}"
            ))
        }
    };

    if let Err(e) = gremlin
        .state
        .publish_snapshot_conditional(&expected, &bytes)
    {
        return error_response(&format!("gremlin {id}: failed to publish snapshot: {e}"));
    }

    ok_response(serde_json::json!({
        "id": id,
        "definition_path": definition_path.display().to_string(),
        "bytes": bytes.len(),
    }))
}
