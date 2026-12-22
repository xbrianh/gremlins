//! Status inspection, artifact reads and writes, and immutable definition snapshots.

use std::sync::Arc;

use serde_json::Value;

use crate::config;
use crate::executor::gremlin::{GremlinStatus, GremlinView};

use super::super::run_registry::RunRegistry;
use super::super::store::resolve_view_for_id;
use super::super::{error_response, ok_response, valid_id};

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

async fn state_view_for_id(id: &str, registry: &Arc<RunRegistry>) -> Result<GremlinStatus, Value> {
    if let Some(view) = registry.get_run_view(id).await {
        return view
            .status_view()
            .map_err(|e| error_response(&format!("gremlin {id}: {e}")));
    }
    let view = GremlinView::from(id).map_err(|e| error_response(&format!("gremlin {id}: {e}")))?;
    Ok(view.status_view())
}

#[cfg(test)]
fn launch_fixture(
    sandbox: &crate::test_support::Sandbox,
) -> (
    crate::executor::gremlin::Gremlin,
    std::path::PathBuf,
    &'static str,
) {
    use crate::definition::StaticDefinition;
    use crate::executor::gremlin::{Gremlin, GremlinConfig};

    let source = sandbox.join("pipeline.json");
    let original = r#"{"default_model": "openai/true", "stages": [{"name": "old", "type": "exec", "options": {"cmds": ["true"]}}]}"#;
    std::fs::write(&source, original).unwrap();
    let settings = Arc::new(config::Config::default());
    let definition = StaticDefinition::from_source_file(&source, None, &settings).unwrap();
    let writer = Gremlin::init(
        "pipeline",
        &source,
        &definition,
        &std::collections::HashMap::new(),
        None,
        &GremlinConfig::default(),
        settings,
    )
    .unwrap();
    (writer, source, original)
}

#[cfg(test)]
mod query_tests {
    use super::*;
    use crate::test_support::Sandbox;
    use serde_json::json;

    #[tokio::test]
    async fn registry_view_keeps_running_even_when_persisted_status_is_terminal() {
        let sandbox = Sandbox::new();
        let (gremlin, _, _) = launch_fixture(&sandbox);
        let id = gremlin.id.to_string();
        {
            let store = gremlin.state.store_ref();
            let checkpoint = store.read_checkpoint().expect("read fixture checkpoint");
            let mut candidate = checkpoint
                .decode_object()
                .expect("decode fixture checkpoint");
            candidate.insert("status".into(), json!("succeeded"));
            candidate.insert("exit_code".into(), json!(0));
            let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
            assert_eq!(
                store
                    .replace_checkpoint(checkpoint.version(), &bytes)
                    .expect("replace fixture checkpoint"),
                crate::executor::state::contracts::CheckpointWrite::Applied
            );
        }
        let state_location = gremlin.status_view().state_dir.display().to_string();
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let _gremlin = registry
            .register_chat_gremlin(
                id.to_owned(),
                gremlin,
                crate::clients::cancel::CancelToken::new(),
            )
            .await;
        let view = state_view_for_id(&id, &registry).await.unwrap();
        assert_eq!(view.status, "running");
        assert_eq!(view.exit_code(), Some(0));
        assert_eq!(view.common_json()["exit_code"], 0);
        assert_eq!(view.state_dir.display().to_string(), state_location);
        let persisted = GremlinView::from(&id).unwrap().status_view();
        assert_eq!(persisted.status, "succeeded");
        assert_eq!(persisted.exit_code(), Some(0));
        registry
            .handle_run_finished(
                id.to_owned(),
                crate::executor::run::RunCompletion::Exit(0),
                false,
            )
            .await;
        let resolved = state_view_for_id(&id, &registry).await.unwrap();
        assert_eq!(resolved.status, "done");
    }

    #[tokio::test]
    async fn status_reports_dead_persisted_process_as_orphan_unless_tracked() {
        let sandbox = Sandbox::new();
        let (gremlin, _, _) = launch_fixture(&sandbox);
        let id = gremlin.id.to_string();
        let mut child = std::process::Command::new("sh")
            .args(["-c", "exit 0"])
            .spawn()
            .unwrap();
        let pid = child.id();
        child.wait().unwrap();
        {
            let store = gremlin.state.store_ref();
            let checkpoint = store.read_checkpoint().expect("read fixture checkpoint");
            let mut candidate = checkpoint
                .decode_object()
                .expect("decode fixture checkpoint");
            candidate.insert("status".into(), json!("running"));
            candidate.insert("pid".into(), json!(pid));
            let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
            assert_eq!(
                store
                    .replace_checkpoint(checkpoint.version(), &bytes)
                    .expect("replace fixture checkpoint"),
                crate::executor::state::contracts::CheckpointWrite::Applied
            );
        }
        let pin = crate::executor::state::AttemptPin::select(&id);
        pin.assert_worker_backing(&gremlin.state);
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let request = json!({"id": id});
        let response = handle_status(&request, &registry).await;
        assert_eq!(response["status"], "orphan");
        let gremlin = registry
            .register_chat_gremlin(
                id.to_owned(),
                gremlin,
                crate::clients::cancel::CancelToken::new(),
            )
            .await;
        let response = handle_status(&request, &registry).await;
        assert_eq!(response["status"], "running");
        pin.assert_worker_backing(&gremlin.state);
        pin.assert_recorded_running();
        registry
            .handle_run_finished(
                id.to_owned(),
                crate::executor::run::RunCompletion::Exit(0),
                false,
            )
            .await;
    }
}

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

    if let Some(content) = request.get("put").and_then(|v| v.as_str()) {
        let artifact = request
            .get("artifact")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        return match registry.put_artifact(id, artifact, content).await {
            Ok(path) => {
                ok_response(serde_json::json!({ "id": id, "artifact": artifact, "path": path }))
            }
            Err(error) => error_response(&error),
        };
    }

    let view = match resolve_view_for_id(id, registry).await {
        Ok(view) => view,
        Err(response) => return response,
    };

    let list = request
        .get("list")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    if list {
        let keys = view.artifact_keys().await;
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
    match view.content(artifact, json_path).await {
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
            let view = match resolve_view_for_id(id, registry).await {
                Ok(view) => view,
                Err(response) => return response,
            };
            view.missing_artifacts(&uris)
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

pub(crate) async fn handle_snapshot(request: &Value, registry: &Arc<RunRegistry>) -> Value {
    let id = match valid_id(request) {
        Ok(id) => id,
        Err(resp) => return resp,
    };

    match config::init_global() {
        Ok(_) => {}
        Err(e) => return error_response(&format!("config init: {e}")),
    };

    match registry.snapshot_run(id).await {
        Ok((definition_path, bytes)) => ok_response(serde_json::json!({
            "id": id,
            "definition_path": definition_path.display().to_string(),
            "bytes": bytes,
        })),
        Err(error) => error_response(&error),
    }
}
