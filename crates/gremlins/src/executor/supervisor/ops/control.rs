//! Lifecycle-mutating op handlers: launch, stop, resume, rm.
//! Also session-scoped stop helpers.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::Value;

use crate::config;
use crate::definition::StaticDefinition;
use crate::events::RunLogLevel;
use crate::executor::gremlin::{Gremlin, GremlinConfig, PersistedStop, PreparedPipeline};

use super::super::run_registry::{ControlStop, RunRegistry, StoppedRun};
use super::super::session_task::SessionTaskHandle;
use super::super::{error_response, ok_response, valid_id, SessionRegistry};

#[cfg(test)]
#[path = "session_stop_tests.rs"]
mod session_stop_tests;

pub(crate) async fn handle_session_stop(
    request: &Value,
    registry: &Arc<RunRegistry>,
    session_task: &SessionTaskHandle,
    sessions: &SessionRegistry,
) -> Value {
    if let Some(id) = request.get("id").and_then(|v| v.as_str()) {
        match session_task.retire_chat(id).await {
            Some(Some(mut done)) => {
                let _ = done.wait_for(|v| *v).await;
            }
            Some(None) => {}
            None => stop_session_chat_gremlin(id, registry, sessions).await,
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
    // Snapshot the handles so the registry lock is not held across an await.
    let handles: Vec<SessionTaskHandle> = sessions.lock().unwrap().values().cloned().collect();
    for session_task in handles {
        let Some(done) = session_task.retire_chat(id).await else {
            continue;
        };
        if registry.contains_run(id).await {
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
    let project = match config::resolve_project_identifier(
        &crate::executor::gremlin::project_root_for(&definition_path),
    ) {
        Ok(project) => project,
        Err(error) => return error_response(&error.to_string()),
    };
    let preparation = match Gremlin::prepare_daemon(
        registry,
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
        &project,
    )
    .await
    {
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
        preparation,
        &definition_name,
        launch_cmd,
        log_level,
        outcome,
    )
    .await
}

async fn launch_initialized_with_outcome(
    registry: &Arc<RunRegistry>,
    preparation: PreparedPipeline,
    definition_name: &str,
    launch_cmd: String,
    log_level: Option<RunLogLevel>,
    outcome: Option<tokio::sync::oneshot::Sender<super::super::run_registry::LaunchOutcome>>,
) -> Value {
    let ready = match preparation.save_options(&launch_cmd, log_level).await {
        Ok(ready) => ready,
        Err((preparation, error)) => {
            (*preparation).cleanup_failed_options().await;
            return error_response(&format!("failed to persist launch options: {error}"));
        }
    };
    match registry
        .launch_ready_with_outcome(
            ready,
            "starting".into(),
            None,
            definition_name.into(),
            true,
            outcome,
        )
        .await
    {
        Ok(id) => ok_response(serde_json::json!({"id": id})),
        Err(error) => error_response(&error),
    }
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

// ---------------------------------------------------------------------------
// stop
// ---------------------------------------------------------------------------

pub(crate) async fn handle_stop(request: &Value, registry: &Arc<RunRegistry>) -> Value {
    let id = match valid_id(request) {
        Ok(id) => id,
        Err(resp) => return resp,
    };

    match registry.stop_for_control(id).await {
        ControlStop::Live(StoppedRun::Published { .. }) => {
            ok_response(serde_json::json!({"id": id, "status": "stopping"}))
        }
        ControlStop::Live(
            StoppedRun::PublicationFailed { message, .. } | StoppedRun::ModelReadFailed { message },
        ) => error_response(&message),
        ControlStop::Persisted(PersistedStop::AlreadyDone) => ok_response(serde_json::json!({
            "id": id,
            "status": "done",
            "message": "already terminal"
        })),
        ControlStop::Persisted(PersistedStop::AlreadyStopped) => ok_response(serde_json::json!({
            "id": id,
            "status": "stopped",
            "message": "already terminal"
        })),
        ControlStop::Persisted(PersistedStop::MarkedStopped) => ok_response(serde_json::json!({
            "id": id,
            "status": "stopped",
            "message": "orphaned gremlin marked stopped"
        })),
        ControlStop::Persisted(PersistedStop::Unknown) => {
            error_response(&format!("unknown gremlin {id:?}"))
        }
        ControlStop::Persisted(PersistedStop::UpdateFailed(error)) => error_response(&format!(
            "failed to update state for orphaned gremlin {id}: {error}"
        )),
    }
}

// ---------------------------------------------------------------------------
// resume
// ---------------------------------------------------------------------------

pub(crate) async fn handle_resume(request: &Value, registry: &Arc<RunRegistry>) -> Value {
    let id = match valid_id(request) {
        Ok(id) => id,
        Err(resp) => return resp,
    };

    let requested_stage = request
        .get("stage")
        .and_then(Value::as_str)
        .map(str::to_string);

    match registry.resume_run(id, requested_stage.clone()).await {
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
    if !arg.is_empty()
        && arg
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "_-./:=,@%+".contains(c))
    {
        return arg.to_string();
    }
    format!("'{}'", arg.replace('\'', "'\\''"))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn launch_rejects_failed_options_write_before_registration() {
        let sandbox = crate::test_support::Sandbox::new();
        let (shutdown, _rx) = tokio::sync::watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let gremlin = crate::executor::gremlin::Gremlin::init_chat(
            &registry.reserve_chat_id().await.unwrap(),
            &crate::model_uri::ModelURI::parse("openai/true").unwrap(),
            "helpful",
            &sandbox.join("project"),
            &HashMap::new(),
            std::sync::Arc::new(crate::config::Config::default()),
            "test",
        )
        .await
        .unwrap();
        let id = gremlin.id().to_owned();
        let lock = registry.lock_inactive(&id).await.unwrap();
        let preparation = Gremlin::arrange_pipeline_preparation_for_test(gremlin, lock);
        let attempt = crate::executor::gremlin::Attempt::select(&id).await;
        let _blocked = crate::executor::gremlin::block_checkpoint_writes(&id).await;
        let response = launch_initialized_with_outcome(
            &registry,
            preparation,
            "test",
            "test".into(),
            Some(RunLogLevel::Debug),
            None,
        )
        .await;
        assert_eq!(response["type"], "error", "{response}");
        assert!(response["message"]
            .as_str()
            .unwrap()
            .contains("persist launch options"));
        assert!(!registry.contains_run(&id).await);
        attempt.assert_removed().await;
    }

    #[test]
    fn shell_escape_round_trips_arguments() {
        for arg in [
            "$HOME",
            "`printf expanded`",
            "first\nsecond",
            "it's quoted",
            "",
            "a;b",
        ] {
            let escaped = super::shell_escape(arg);
            let output = std::process::Command::new("sh")
                .args(["-c", &format!("printf %s {escaped}")])
                .output()
                .unwrap();
            assert!(output.status.success(), "shell failed for {arg:?}");
            assert_eq!(output.stdout, arg.as_bytes(), "argument {arg:?}");
        }
    }
}
