//! Lifecycle-mutating op handlers: launch, stop, resume, rm.
//! Also session-scoped stop helpers and runtime artifact key helpers.

use std::collections::HashMap;
#[cfg(test)]
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::Value;

use crate::config;
#[cfg(test)]
use crate::definition::StageSpec;
use crate::definition::StaticDefinition;
use crate::events::{emit_corr_event, CorrId, EventKind, RunLogLevel};
use crate::executor::gremlin::{Gremlin, GremlinConfig};
use crate::executor::state;

use super::super::run_registry::RunRegistry;
use super::super::session_task::SessionTaskHandle;
use super::super::{error_response, ok_response, valid_id, SessionRegistry};

pub(crate) async fn handle_session_stop(
    request: &Value,
    registry: &Arc<RunRegistry>,
    session_task: &SessionTaskHandle,
) -> Value {
    if let Some(id) = request.get("id").and_then(|v| v.as_str()) {
        // Relinquish ownership, drop the parked gremlin, then cancel the
        // in-flight turn and wait for it to drain.
        session_task.remove_chat_id(id).await;
        session_task.take_gremlin(id).await;
        if let Some(mut done) = session_task.cancel_turn(Some(id)).await {
            let _ = done.wait_for(|v| *v).await;
        }
    }
    handle_stop(request, registry).await
}

/// Remove a chat gremlin from whichever session owns it and cancel its turn.
pub(crate) async fn stop_session_chat_gremlin(
    id: &str,
    registry: &Arc<RunRegistry>,
    sessions: &SessionRegistry,
) {
    let live = registry.contains_run(id).await;

    // Snapshot the handles so the registry lock is not held across an await.
    let handles: Vec<SessionTaskHandle> = sessions.lock().unwrap().values().cloned().collect();
    for session_task in handles {
        if !session_task.remove_chat_id(id).await {
            continue;
        }
        session_task.take_gremlin(id).await;
        // Cancel the persistent task driving this gremlin (if it still belongs
        // to this id) so it exits promptly rather than lingering until the next
        // chat overwrites the session handle.
        session_task.cancel_chat_handle_if(id).await;
        let done = session_task.cancel_turn(Some(id)).await;
        if live {
            if let Some(mut done) = done {
                let _ = done.wait_for(|v| *v).await;
            }
        }
        return;
    }
}

// ---------------------------------------------------------------------------
// launch
// ---------------------------------------------------------------------------

pub(crate) async fn handle_launch(request: &Value, registry: &Arc<RunRegistry>) -> Value {
    handle_launch_inner(request, registry, None).await
}

/// Dedicated launch protocol: acknowledgement, then the retained first outcome.
/// Losing the client drops only the receiver, never the executor task.
pub(crate) async fn handle_launch_wait<R: tokio::io::AsyncBufRead + Unpin>(
    request: &Value,
    registry: &Arc<RunRegistry>,
    mut reader: R,
    writer: &super::super::rpc::ReplyWriter,
) {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let ack = handle_launch_inner(request, registry, Some(tx)).await;
    if writer.write_json_line(&ack).await.is_err() || ack["type"] != "ok" {
        return;
    }
    let id = ack["id"].clone();
    tokio::select! {
        outcome = rx => {
            // A dropped sender is not confirmation of any outcome.
            if let Ok(outcome) = outcome {
                let _ = writer.write_json_line(&serde_json::json!({
                    "type": "launch_outcome", "id": id, "outcome": outcome,
                })).await;
            }
        }
        _ = async {
            while let Ok(Some(_)) = crate::executor::socket::read_json_line(&mut reader).await {}
        } => {}
    }
}

async fn handle_launch_inner(
    request: &Value,
    registry: &Arc<RunRegistry>,
    outcome: Option<tokio::sync::oneshot::Sender<super::super::run_registry::LaunchOutcome>>,
) -> Value {
    let log_level = match parse_launch_log_level(request) {
        Ok(level) => level,
        Err(e) => return error_response(&e),
    };
    let definition = request
        .get("definition")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    if definition.is_empty() {
        return error_response("missing 'definition' field");
    }

    let raw_args: Vec<String> = request
        .get("args")
        .and_then(|v| v.as_array())
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();

    let stage_inputs = match parse_stage_inputs(&raw_args) {
        Ok(m) => m,
        Err(e) => return error_response(&e),
    };

    if let Err(e) = config::init_global() {
        return error_response(&format!("config init: {e}"));
    }

    let project_root = request
        .get("project_root")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(config::project_root);
    let definition_path =
        match crate::core::discovery::resolve_definition_path(definition, project_root.clone()) {
            Ok(p) => p,
            Err(e) => return error_response(&format!("definition not found: {e}")),
        };

    let default_model = config::global_config()
        .ok()
        .and_then(|c| c.default_model().map(String::from));
    let model_override = request
        .get("model")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty());
    let gremlin_def = match StaticDefinition::from_source_file(
        &definition_path,
        model_override,
        default_model.as_deref(),
    ) {
        Ok(d) => d,
        Err(e) => return error_response(&format!("invalid definition: {e}")),
    };

    let resolved_stage_inputs = match &gremlin_def.bootstrap.source {
        Some(source) => resolve_filepath_source_values(source, &stage_inputs, &project_root),
        None => stage_inputs.clone(),
    };

    if let Err(e) = validate_launch_inputs(&gremlin_def, &resolved_stage_inputs, &project_root) {
        return error_response(&e);
    }

    let definition_name = crate::core::discovery::definition_display_name(&definition_path)
        .unwrap_or_else(|| "gremlin".to_owned());

    let ephemeral = request
        .get("ephemeral")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let gremlin = match Gremlin::init(
        &definition_name,
        &definition_path,
        &gremlin_def,
        &resolved_stage_inputs,
        model_override,
        &GremlinConfig {
            ephemeral,
            extra_sandbox_roots: Vec::new(),
        },
    ) {
        Ok(g) => g,
        Err(e) => return error_response(&format!("failed to create gremlin: {e}")),
    };

    let launch_cmd = std::iter::once(definition.to_string())
        .chain(raw_args.iter().cloned())
        .map(|arg| shell_escape(&arg))
        .collect::<Vec<_>>()
        .join(" ");
    launch_initialized_with_outcome(
        registry,
        gremlin,
        &definition_name,
        launch_cmd,
        log_level,
        outcome,
    )
    .await
}

#[cfg(test)]
async fn launch_initialized(
    registry: &Arc<RunRegistry>,
    gremlin: Gremlin,
    definition_name: &str,
    launch_cmd: String,
    log_level: Option<RunLogLevel>,
) -> Value {
    launch_initialized_with_outcome(
        registry,
        gremlin,
        definition_name,
        launch_cmd,
        log_level,
        None,
    )
    .await
}

async fn launch_initialized_with_outcome(
    registry: &Arc<RunRegistry>,
    gremlin: Gremlin,
    definition_name: &str,
    launch_cmd: String,
    log_level: Option<RunLogLevel>,
    outcome: Option<tokio::sync::oneshot::Sender<super::super::run_registry::LaunchOutcome>>,
) -> Value {
    let mut patch = serde_json::json!({
        "metadata": { "cli": { "launch_cmd": launch_cmd } }
    });
    if let Some(level) = log_level {
        patch["log_level"] = Value::String(level.to_string());
    }
    if let Err(error) = gremlin.state.try_patch(&[], patch.as_object().unwrap()) {
        gremlin.clean(true).await;
        return error_response(&format!("failed to persist launch options: {error}"));
    }

    let id = gremlin.id.to_string();

    registry
        .launch_run_with_outcome(
            gremlin,
            "starting".into(),
            None,
            definition_name.into(),
            true,
            outcome,
        )
        .await;

    ok_response(serde_json::json!({"id": id}))
}

fn parse_launch_log_level(request: &Value) -> Result<Option<RunLogLevel>, String> {
    let value = request.get("log_level");
    RunLogLevel::from_json(value).map_err(|error| {
        if value.is_some_and(|value| !value.is_string()) {
            "'log_level' must be a string".to_string()
        } else {
            format!("invalid 'log_level': {error}")
        }
    })
}

#[cfg(test)]
#[path = "../tests/launch_log_level.rs"]
mod launch_log_level_tests;

// ---------------------------------------------------------------------------
// stop
// ---------------------------------------------------------------------------

pub(crate) async fn handle_stop(request: &Value, registry: &Arc<RunRegistry>) -> Value {
    let id = match valid_id(request) {
        Ok(id) => id,
        Err(resp) => return resp,
    };

    let _id_guard = registry.acquire_id_lock(id).await;

    // The registry owns the run map: it removes the entry, cancels the task,
    // publishes the terminal state and releases the log subscription. A
    // `Some` reply means the id was live and the reap below is still ours.
    let stopped = registry.stop_run(id).await;

    if stopped.is_some() {
        super::super::lifecycle::reap_client_for(id);
        emit_corr_event(&CorrId::new().with_run(id), EventKind::RunStopped {});
        return ok_response(serde_json::json!({"id": id, "status": "stopping"}));
    }

    let state_store = match state::FileSystemStateStore::open(id) {
        Ok(store) => store,
        Err(_) => return error_response(&format!("unknown gremlin {id:?}")),
    };
    let state_dir = state_store.root_dir().to_path_buf();
    let state_file = state_dir.join("state.json");
    if state_file.is_file() {
        let raw = state::read_state_json(Some(&state_file));
        let status = raw.get("status").and_then(|v| v.as_str()).unwrap_or("");
        if status == "done" || status == "stopped" {
            return ok_response(serde_json::json!({
                "id": id,
                "status": status,
                "message": "already terminal"
            }));
        }
        if let Err(e) = state::locked_update(&state_file, |data| {
            data.insert("status".to_string(), Value::String("stopped".to_string()));
            data.insert("ended_at".to_string(), Value::String(state::now_stamp()));
        }) {
            return error_response(&format!(
                "failed to update state for orphaned gremlin {id}: {e}"
            ));
        }
        return ok_response(serde_json::json!({
            "id": id,
            "status": "stopped",
            "message": "orphaned gremlin marked stopped"
        }));
    }
    error_response(&format!("unknown gremlin {id:?}"))
}

// ---------------------------------------------------------------------------
// resume
// ---------------------------------------------------------------------------

#[cfg(test)]
mod snapshot_tests {
    use super::*;
    use state::contracts::StateStore;

    #[test]
    fn snapshot_bail_lookup_distinguishes_missing_corrupt_and_unreadable() {
        let dir = tempfile::tempdir().unwrap();
        let store = state::FileSystemStateStore::from_path(dir.path().to_path_buf());
        let snapshot = serde_json::json!({"attempt": 1})
            .as_object()
            .unwrap()
            .clone();
        store.write_state(&snapshot).unwrap();
        let data = state::StateData::from_store(None, Box::new(store));
        assert!(!snapshot_has_bail(&data, &snapshot).unwrap());
        let path = dir.path().join("bail_1.json");
        std::fs::write(&path, b"broken json").unwrap();
        assert!(snapshot_has_bail(&data, &snapshot).is_err());
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&path).unwrap();
        assert!(snapshot_has_bail(&data, &snapshot).is_err());
    }

    #[test]
    fn snapshot_bail_lookup_keeps_the_snapshot_attempt() {
        let dir = tempfile::tempdir().unwrap();
        let store = state::FileSystemStateStore::from_path(dir.path().to_path_buf());
        let snapshot = serde_json::Map::from_iter([("attempt".into(), Value::from("A"))]);
        store.write_state(&snapshot).unwrap();
        let data = state::StateData::from_store(None, Box::new(store));
        data.record_stage_error("other", "A detail");
        data.write_state(&serde_json::Map::from_iter([(
            "attempt".into(),
            Value::from("B"),
        )]))
        .unwrap();
        data.record_stage_error("security", "B detail");
        assert_eq!(data.stage_error().unwrap()["detail"], "B detail");
        assert!(snapshot_has_bail(&data, &snapshot).unwrap());
        assert_eq!(
            data.stage_error_for_attempt("A").unwrap().unwrap()["detail"],
            "A detail"
        );
        data.clear_stage_error("A");
        data.clear_stage_error("A");
        assert!(!snapshot_has_bail(&data, &snapshot).unwrap());
        assert_eq!(data.stage_error().unwrap()["detail"], "B detail");
        assert!(!snapshot_has_bail(&data, &serde_json::Map::new()).unwrap());
    }

    #[tokio::test]
    async fn stale_resume_snapshot_is_rejected_at_publication_boundary() {
        let dir = tempfile::tempdir().unwrap();
        let store = state::FileSystemStateStore::from_path(dir.path().to_path_buf());
        let original = serde_json::json!({
            "status": "stopped", "stage": "review", "attempt": 1, "kind": "pipeline"
        })
        .as_object()
        .unwrap()
        .clone();
        store.write_state(&original).unwrap();
        let data = state::StateData::from_store(None, Box::new(store));
        let expected = data.state_tree();
        assert_eq!(snapshot_str(&expected, "status"), "stopped");
        assert_eq!(snapshot_str(&expected, "stage"), "review");

        data.record_stage_error("other", "old attempt");
        assert!(snapshot_has_bail(&data, &expected).unwrap());
        let changed = serde_json::json!({
            "status": "running", "stage": "implement", "attempt": 2, "kind": "changed"
        })
        .as_object()
        .unwrap()
        .clone();
        data.write_state(&changed).unwrap();

        // Bail lookup and all planning fields remain tied to the original attempt.
        assert!(snapshot_has_bail(&data, &expected).unwrap());
        assert!(data.stage_error().is_none());
        assert_eq!(snapshot_str(&expected, "attempt"), "1");
        assert_eq!(snapshot_str(&expected, "kind"), "pipeline");
        let fields = serde_json::json!({"status": "running"})
            .as_object()
            .unwrap()
            .clone();
        assert!(data
            .store_ref()
            .publish_resume_conditional(&expected, &fields, None, &serde_json::Map::new())
            .is_err());
        assert!(data
            .store_ref()
            .fork_to_stage_conditional(&expected, &[], &expected, None)
            .await
            .is_err());
        assert_eq!(data.state_tree(), changed);
    }
}

fn snapshot_str(snapshot: &serde_json::Map<String, Value>, field: &str) -> String {
    match snapshot.get(field) {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) if n.as_f64() != Some(0.0) => n.to_string(),
        Some(Value::Bool(true)) => "True".into(),
        _ => String::new(),
    }
}

fn snapshot_has_bail(
    state: &state::StateData,
    snapshot: &serde_json::Map<String, Value>,
) -> Result<bool, String> {
    let attempt = snapshot_str(snapshot, "attempt");
    if attempt.is_empty() {
        return Ok(false);
    }
    state
        .stage_error_for_attempt(&attempt)
        .map(|error| error.is_some())
}

fn resume_definition_bytes(
    gremlin: &Gremlin,
    snapshot: &serde_json::Map<String, Value>,
) -> Result<Vec<u8>, String> {
    let revision = snapshot
        .get("definition_revision")
        .and_then(Value::as_str)
        .ok_or("saved definition has no valid committed revision")?;
    gremlin.state.store_ref().read_definition_revision(revision)
}

fn load_definition_snapshot(
    gremlin: &Gremlin,
    snapshot: &serde_json::Map<String, Value>,
) -> Result<StaticDefinition, Value> {
    let bytes = resume_definition_bytes(gremlin, snapshot).map_err(|e| {
        error_response(&format!(
            "gremlin {}: failed to read definition snapshot: {e}",
            gremlin.id.as_str()
        ))
    })?;
    StaticDefinition::from_expanded_bytes(&bytes, None, None).map_err(|e| {
        error_response(&format!(
            "gremlin {}: invalid definition snapshot: {e}",
            gremlin.id.as_str()
        ))
    })
}

#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct ParallelRuntimeKeys {
    rerun_groups: HashSet<String>,
    rerun_children: HashSet<String>,
    kept_groups: HashSet<String>,
    kept_children: HashSet<String>,
}

#[cfg(test)]
impl ParallelRuntimeKeys {
    pub(crate) fn is_rerun(&self, key: &str) -> bool {
        let Some(rest) = key.strip_prefix("artifact://") else {
            return false;
        };
        if let Some((scope, _child)) = rest.split_once("/done/") {
            let group = scope.rsplit('/').next().unwrap_or(scope);
            if self.rerun_groups.contains(group) && !self.kept_groups.contains(group) {
                return true;
            }
        }
        if let Some((child, original)) = rest.split_once('/') {
            if !original.is_empty()
                && self.rerun_children.contains(child)
                && !self.kept_children.contains(child)
            {
                return true;
            }
        }
        false
    }
}

#[cfg(test)]
pub(crate) fn parallel_runtime_keys(stages: &[StageSpec], target: &str) -> ParallelRuntimeKeys {
    let mut keys = ParallelRuntimeKeys::default();
    let mut found_target = false;
    for stage in stages {
        if stage.name() == target {
            found_target = true;
        }
        collect_parallel_runtime_keys(stage, found_target, &mut keys);
    }
    keys
}

#[cfg(test)]
fn collect_parallel_runtime_keys(stage: &StageSpec, rerun: bool, keys: &mut ParallelRuntimeKeys) {
    match stage {
        StageSpec::Parallel { attrs, body, .. } => {
            for child in body {
                let child_name = child.name().to_string();
                if rerun {
                    keys.rerun_groups.insert(attrs.name.clone());
                    keys.rerun_children.insert(child_name);
                } else {
                    keys.kept_groups.insert(attrs.name.clone());
                    keys.kept_children.insert(child_name);
                }
            }
            for child in body {
                collect_parallel_runtime_keys(child, rerun, keys);
            }
        }
        StageSpec::Sequence { body, .. } => {
            for child in body {
                collect_parallel_runtime_keys(child, rerun, keys);
            }
        }
        StageSpec::Agent { .. } | StageSpec::Exec { .. } => {}
    }
}

fn prepare_resume_model(
    gremlin: &Gremlin,
    snapshot: &serde_json::Map<String, Value>,
    spec: &str,
) -> Result<(String, Vec<u8>), String> {
    let cfg = config::Config::load().map_err(|e| format!("config init: {e}"))?;
    let concrete = config::resolve_model_reference(spec, &cfg)?
        .trim()
        .to_owned();
    crate::clients::client::Client::parse(&concrete)?;
    let bytes = resume_definition_bytes(gremlin, snapshot)
        .map_err(|e| format!("failed to read definition snapshot: {e}"))?;
    let mut snapshot = crate::definition::r#static::expanded::parse_expanded_json(&bytes)
        .map_err(|e| e.to_string())?;
    let root = snapshot
        .as_object_mut()
        .ok_or("invalid definition snapshot: expected object")?;
    let mut selection = crate::definition::r#static::ResolvedModelSelection {
        requested: spec.trim().to_owned(),
        default_model: concrete.clone(),
        stage_models_exact: Default::default(),
        stage_models_prefix: Default::default(),
        task_models: None,
    };
    if let Some(name) = config::profile_name(spec.trim()) {
        let profile = cfg
            .model_profiles()
            .get(name)
            .ok_or("unknown model profile")?;
        if let Some(mappings) = &profile.model_by_stage {
            for (stage, model) in mappings {
                let model = config::resolve_model_reference(model, &cfg)?
                    .trim()
                    .to_owned();
                crate::clients::client::Client::parse(&model)?;
                if let Some(prefix) = stage.strip_suffix('*') {
                    selection
                        .stage_models_prefix
                        .insert(prefix.to_owned(), model);
                } else {
                    selection.stage_models_exact.insert(stage.clone(), model);
                }
            }
        }
        selection.task_models = profile
            .task_models
            .as_ref()
            .map(|models| {
                models
                    .iter()
                    .map(|(task, model)| {
                        let model = config::resolve_model_reference(model, &cfg)?
                            .trim()
                            .to_owned();
                        crate::clients::client::Client::parse(&model)?;
                        Ok((task.clone(), model))
                    })
                    .collect::<Result<_, String>>()
            })
            .transpose()?;
    }
    selection.validate()?;
    root.insert("default_model".into(), Value::String(concrete.clone()));
    root.insert(
        "resolved_model_selection".into(),
        serde_json::to_value(selection).map_err(|e| e.to_string())?,
    );
    let bytes = serde_json::to_vec(&snapshot).map_err(|e| e.to_string())?;
    StaticDefinition::from_expanded_bytes(&bytes, None, None).map_err(|e| e.to_string())?;
    Ok((concrete, bytes))
}

pub(crate) async fn handle_resume(request: &Value, registry: &Arc<RunRegistry>) -> Value {
    let id = match valid_id(request) {
        Ok(id) => id,
        Err(resp) => return resp,
    };

    // Keep the ID lock through recovery, publication, and worker launch.
    let _guard = registry.acquire_id_lock(id).await;

    if registry.contains_run(id).await {
        return error_response(&format!("gremlin {id} is already running"));
    }

    let mut gremlin = match Gremlin::from(id) {
        Ok(g) => g,
        Err(e) => return error_response(&format!("gremlin {id}: {e}")),
    };

    if gremlin.state.read_str("kind") == "chat" {
        return error_response(&format!(
            "gremlin {id} is a chat gremlin and cannot be resumed"
        ));
    }

    match gremlin.state.store_ref().recover_resume() {
        Ok(true) => {
            gremlin = match Gremlin::from(id) {
                Ok(g) => g,
                Err(e) => return error_response(&format!("gremlin {id}: {e}")),
            };
        }
        Ok(false) => {}
        Err(e) => return error_response(&format!("gremlin {id}: failed to recover resume: {e}")),
    }

    let expected_state = gremlin.state.state_tree();
    let status = snapshot_str(&expected_state, "status");
    if status == "running" {
        return error_response(&format!("gremlin {id} is already running — use stop first"));
    }

    let requested_stage = request
        .get("stage")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let resume_with_stage = requested_stage.is_some();

    if status == "done" && !resume_with_stage {
        return error_response(&format!("gremlin {id} is already done"));
    }

    let has_bail = match snapshot_has_bail(&gremlin.state, &expected_state) {
        Ok(has_bail) => has_bail,
        Err(e) => return error_response(&format!("gremlin {id}: failed to read bail record: {e}")),
    };
    if status != "stopped" && !has_bail && !(status == "done" && resume_with_stage) {
        return error_response(&format!(
            "gremlin {id} cannot be resumed — status is {status:?}"
        ));
    }

    let replacement = if let Some(spec) = request.get("model") {
        let Some(spec) = spec.as_str() else {
            return error_response("model must be a string");
        };
        match prepare_resume_model(&gremlin, &expected_state, spec) {
            Ok(prepared) => Some(prepared),
            Err(e) => return error_response(&format!("gremlin {id}: {e}")),
        }
    } else {
        None
    };

    let definition = match &replacement {
        Some((_, bytes)) => match StaticDefinition::from_expanded_bytes(bytes, None, None) {
            Ok(definition) => definition,
            Err(error) => return error_response(&format!("gremlin {id}: {error}")),
        },
        None => match load_definition_snapshot(&gremlin, &expected_state) {
            Ok(definition) => definition,
            Err(response) => return response,
        },
    };
    // A rewind also resumes an existing execution, so validate its cursor before
    // planning a replacement cursor or publishing any state.
    let Some(cursor) = expected_state.get("cursor") else {
        return error_response(&format!("gremlin {id}: no execution cursor to resume"));
    };
    if let Err(error) = crate::executor::run::validate_resume_cursor(&definition.stages, cursor) {
        return error_response(&format!("gremlin {id}: {error}"));
    }

    let mut running = serde_json::Map::new();
    let current_attempt = snapshot_str(&expected_state, "attempt");
    running.extend(serde_json::json!({
        "status": "running", "ended_at": null, "exit_code": null,
        "pid": std::process::id(), "pid_recorded_at": state::now_stamp(),
        "attempt": format!("{}-resume-{}", if current_attempt.is_empty() { "1" } else { &current_attempt }, state::token_hex(2)),
    }).as_object().unwrap().clone());
    if let Some((model, _)) = &replacement {
        running.insert("model_selection_profile".into(), Value::Null);
        running.insert("model_override".into(), Value::String(model.clone()));
        running.insert("model".into(), Value::String(model.clone()));
    }

    let resume_stage = if let Some(target) = requested_stage {
        let plan = match crate::executor::rewind::plan(
            gremlin.state.store_ref(),
            &definition.stages,
            &expected_state,
            &target,
        )
        .await
        {
            Ok(plan) => plan,
            Err(error) => return error_response(&format!("gremlin {id}: {error}")),
        };
        let root_stage = plan.cursor["name"]
            .as_str()
            .expect("planned root")
            .to_owned();
        let keys = plan.keys;

        let mut rewind_state = expected_state.clone();
        rewind_state.extend(running.clone());
        rewind_state.insert("stage".into(), Value::String(target.clone()));

        rewind_state.insert("exit_code".into(), Value::Null);
        rewind_state.insert("ended_at".into(), Value::Null);
        rewind_state.remove("parallel_attempts");
        rewind_state.insert("cursor".into(), plan.cursor);
        rewind_state.insert("progress_history".into(), plan.history);
        // Publications in the old timeline are no longer reachable outputs.
        rewind_state.remove("published_outputs");
        // Keep historical structural positions and production provenance for
        // subsequent rewinds; registry selection controls reachability.

        let fork_result = gremlin
            .state
            .store_ref()
            .fork_to_stage_conditional(
                &expected_state,
                &keys,
                &rewind_state,
                replacement.as_ref().map(|(_, bytes)| bytes.as_slice()),
            )
            .await;
        let forked = match fork_result {
            Ok(forked) => forked,
            Err(e) => return error_response(&format!("gremlin {id}: failed to fork state: {e}")),
        };
        gremlin.state.swap_store(forked);

        root_stage
    } else {
        let stage = expected_state["cursor"]["name"]
            .as_str()
            .expect("validated resume cursor")
            .to_owned();
        let metadata = replacement
            .as_ref()
            .map(|(_, bytes)| {
                let snapshot: Value = serde_json::from_slice(bytes).expect("validated snapshot");
                serde_json::json!({
                    "requested_selection": request.get("model"),
                    "resolved_selection": snapshot.get("resolved_model_selection"),
                })
                .as_object()
                .unwrap()
                .clone()
            })
            .unwrap_or_default();
        if let Err(e) = gremlin.state.store_ref().publish_resume_conditional(
            &expected_state,
            &running,
            replacement.as_ref().map(|(_, bytes)| bytes.as_slice()),
            &metadata,
        ) {
            return error_response(&format!(
                "gremlin {id}: failed to publish resume state: {e}"
            ));
        }
        stage
    };

    if let Some((model, _)) = replacement {
        gremlin.model_override = Some(model);
    }

    let definition_name = snapshot_str(&expected_state, "kind");

    registry
        .launch_run_detached(gremlin, &resume_stage, None, &definition_name, true)
        .await;

    ok_response(serde_json::json!({
        "id": id, "resume_from": resume_stage,
        "requested_stage": request.get("stage").and_then(Value::as_str)
    }))
}

// ---------------------------------------------------------------------------
// rm
// ---------------------------------------------------------------------------

pub(crate) async fn handle_rm(request: &Value, registry: &Arc<RunRegistry>) -> Value {
    let id = match valid_id(request) {
        Ok(id) => id,
        Err(resp) => return resp,
    };

    let purge = request
        .get("purge")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);

    let _guard = registry.acquire_id_lock(id).await;

    if registry.contains_run(id).await {
        return error_response(&format!(
            "gremlin {id} is running — use `gremlins stop {id}` first"
        ));
    }

    let gremlin = match Gremlin::from(id) {
        Ok(g) => g,
        Err(e) => return error_response(&format!("gremlin {id}: {e}")),
    };

    let mut gremlin = gremlin;
    if let Err(e) = gremlin.attach_clean_cmds() {
        log::warn!("gremlin {id}: could not load definition for clean commands: {e}");
    }

    gremlin.clean(purge).await;

    emit_corr_event(&CorrId::new().with_run(id), EventKind::RunRemoved {});

    ok_response(serde_json::json!({"id": id, "removed": true}))
}

pub(crate) fn shell_escape(arg: &str) -> String {
    let needs_quoting = arg.is_empty()
        || arg
            .chars()
            .any(|c| c.is_whitespace() || matches!(c, '"' | '\\' | '$' | '`' | '\''));
    if !needs_quoting {
        return arg.to_string();
    }
    let mut out = String::with_capacity(arg.len() + 2);
    out.push('"');
    for c in arg.chars() {
        match c {
            '"' | '\\' => {
                out.push('\\');
                out.push(c);
            }
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

pub(crate) fn parse_stage_inputs(raw: &[String]) -> Result<HashMap<String, String>, String> {
    let mut map = HashMap::new();
    let mut i = 0;
    while i < raw.len() {
        let key = raw[i]
            .strip_prefix("--")
            .ok_or_else(|| format!("expected --key value, got {}", raw[i]))?;
        if key.is_empty() {
            return Err("-- with no key name".to_string());
        }
        i += 1;
        let value = if i < raw.len() && !raw[i].starts_with("--") {
            let v = raw[i].clone();
            i += 1;
            v
        } else {
            return Err(format!(
                "--{key} requires a value (found {})",
                if i < raw.len() {
                    &raw[i]
                } else {
                    "end of arguments"
                }
            ));
        };
        map.insert(key.to_string(), value);
    }
    Ok(map)
}

pub(crate) fn resolve_filepath_source_values(
    source: &crate::schemas::bootstrap::InputSources,
    stage_inputs: &HashMap<String, String>,
    project_root: &Path,
) -> HashMap<String, String> {
    let mut resolved = stage_inputs.clone();
    for (key, src) in &source.sources {
        if !src.types.iter().any(|kind| kind == "filepath") {
            continue;
        }
        let Some(value) = stage_inputs.get(key) else {
            continue;
        };
        if value.is_empty() || Path::new(value).is_absolute() {
            continue;
        }
        let candidate = project_root.join(value);
        if candidate.is_file() {
            resolved.insert(key.clone(), candidate.to_string_lossy().into_owned());
        }
    }
    resolved
}

pub(crate) fn validate_launch_inputs(
    gremlin_def: &crate::definition::StaticDefinition,
    stage_inputs: &HashMap<String, String>,
    project_root: &Path,
) -> Result<(), String> {
    use crate::schemas::bootstrap;
    match &gremlin_def.bootstrap.source {
        Some(source) => {
            let declared: Vec<String> = source.all_sources();
            for key in stage_inputs.keys() {
                if !declared.iter().any(|d| d == key) {
                    return Err(format!(
                        "unknown input {key:?} — definition declares sources: {}",
                        declared.join(", ")
                    ));
                }
            }
            bootstrap::validate_source_values_under(source, stage_inputs, project_root)
                .map_err(|e| format!("{e}"))?;
        }
        None => {
            if !stage_inputs.is_empty() {
                return Err(
                    "definition declares no bootstrap.source — no --key args allowed".to_string(),
                );
            }
        }
    }
    Ok(())
}
