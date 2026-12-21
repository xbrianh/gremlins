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
use crate::executor::gremlin::{Gremlin, GremlinConfig, ResumeModelInput};
use crate::executor::state;

use super::super::run_registry::{RunRegistry, StoppedRun};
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

/// Register the first-attempt receipt before launching, even for immediate exits.
pub(crate) async fn handle_launch_wait(
    request: &Value,
    registry: &Arc<RunRegistry>,
) -> (
    Value,
    tokio::sync::oneshot::Receiver<super::super::run_registry::LaunchOutcome>,
) {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let ack = handle_launch_inner(request, registry, Some(tx)).await;
    (ack, rx)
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

    match config::init_global() {
        Ok(_) => {}
        Err(e) => return error_response(&format!("config init: {e}")),
    };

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

    let cfg =
        match config::Config::load_for_overlay(&StaticDefinition::overlay_for(&definition_path)) {
            Ok(cfg) => Arc::new(cfg),
            Err(e) => return error_response(&e.to_string()),
        };

    let model_override = request
        .get("model")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty());
    let gremlin_def =
        match StaticDefinition::from_source_file(&definition_path, model_override, &cfg) {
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
        cfg,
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

    if let Some(stopped) = stopped {
        return match stopped {
            StoppedRun::Published { model } => {
                super::super::lifecycle::reap_client_for(id, &model);
                emit_corr_event(&CorrId::new().with_run(id), EventKind::RunStopped {});
                ok_response(serde_json::json!({"id": id, "status": "stopping"}))
            }
            StoppedRun::PublicationFailed { model, message } => {
                super::super::lifecycle::reap_client_for(id, &model);
                error_response(&message)
            }
        };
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

pub(crate) async fn handle_resume(request: &Value, registry: &Arc<RunRegistry>) -> Value {
    let id = match valid_id(request) {
        Ok(id) => id,
        Err(resp) => return resp,
    };

    let requested_stage = request
        .get("stage")
        .and_then(Value::as_str)
        .map(str::to_string);
    let model = match request.get("model") {
        None => ResumeModelInput::Absent,
        Some(Value::String(selection)) => ResumeModelInput::Selection(selection.clone()),
        Some(_) => ResumeModelInput::Invalid,
    };

    match registry
        .resume_run(id, requested_stage.clone(), model)
        .await
    {
        Ok(stage) => ok_response(serde_json::json!({
            "id": id,
            "resume_from": stage,
            "requested_stage": requested_stage,
        })),
        Err(error) => error_response(&error),
    }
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

    match registry.remove_run(id, purge).await {
        Ok(()) => ok_response(serde_json::json!({"id": id, "removed": true})),
        Err(error) => error_response(&error),
    }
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
