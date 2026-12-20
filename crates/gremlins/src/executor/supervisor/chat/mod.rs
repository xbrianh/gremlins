//! Chat turn lifecycle: chat request handling, turn execution, cancellation,
//! and chat gremlin lifecycle.
//!
//! A session's chat gremlin is driven by a persistent task
//! ([`turn::spawn_chat_gremlin`]); the session holds a
//! [`ChatGremlinHandle`] and queues one prompt per operator turn. All
//! terminal-path handling lives in [`turn`] alongside the task.
//!
//! All session state lives in the per-session task
//! ([`super::session_task`]) and all run-map state in [`super::run_registry`]; this
//! module reaches them exclusively through [`SessionTaskHandle`] and the
//! [`RunRegistry`]. There is no shared session handle and no `RUN_MAP`
//! lock — the session task serializes every session-scoped transition.

mod turn;
mod turn_runner;

pub(crate) use super::chat_handle::ChatGremlinHandle;
use super::prompt_msg::PromptMsg;
use crate::skills::SkillInvocation;
pub(crate) use turn::{handle_cancel_chat, spawn_chat_gremlin};

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, OnceLock};

use serde_json::{Map, Value};

use crate::clients::client::Client as ModelClient;
use crate::config;
use crate::definition::ChatDefinition;
use crate::executor::gremlin::{validate_gremlin_id, Gremlin};
use crate::executor::state;
use crate::model_uri::ModelURI;

use super::input_rules;
use super::rpc::ReplyWriter as SharedWriter;
use super::run_registry::RunRegistry;
use super::session_task::SessionTaskHandle;
use super::{error_response, ok_response};
use tokio::sync::watch;

use crate::clients::cancel::CancelToken;

/// Daemon process environment, captured once at startup. Requests without `env`
/// fall back to this snapshot.
static BASE_PROCESS_ENV: OnceLock<HashMap<String, String>> = OnceLock::new();

/// The in-flight chat turn for a connection, if any.
pub(crate) struct CurrentTurn {
    pub(crate) id: String,
    /// Client-generated turn id, used to match a `cancel_chat` to the turn
    /// it targets so a late cancel cannot hit a subsequent turn.
    pub(crate) turn: Option<String>,
    pub(crate) cancel: Arc<CancelToken>,
    /// Set to `true` once the turn has re-inserted its gremlin (or dropped
    /// it). A follow-up `chat` for the same id waits on this so it never
    /// sees the gremlin as "unknown" mid-turn. Waiters clone the receiver;
    /// the value is sticky so a waiter that subscribes after the turn
    /// finished still proceeds immediately.
    pub(crate) done: watch::Receiver<bool>,
    pub(crate) hard: Arc<AtomicBool>,
}

pub(crate) fn base_process_env() -> &'static HashMap<String, String> {
    BASE_PROCESS_ENV.get_or_init(|| std::env::vars().collect())
}

/// Resolve chat gremlin env: TUI-supplied JSON object wins, otherwise daemon baseline.
pub(crate) fn resolve_chat_env(
    request: &Value,
    base_env: &HashMap<String, String>,
) -> HashMap<String, String> {
    let mut env = match request.get("env") {
        Some(Value::Object(map)) => map
            .iter()
            .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
            .collect(),
        _ => base_env.clone(),
    };
    env.remove("GREMLINS_BIN");
    env
}

fn resolve_chat_compaction_threshold(
    env: &HashMap<String, String>,
    setting: Option<u64>,
) -> Option<u64> {
    env.get("GREMLINS_COMPACTION_THRESHOLD_TOKENS")
        .and_then(|value| value.parse::<u64>().ok())
        .or(setting)
        .filter(|threshold| *threshold != 0)
}

fn decode_requested_skills(request: &Value) -> Result<Vec<SkillInvocation>, String> {
    let Some(value) = request.get("skills") else {
        return Ok(Vec::new());
    };
    let entries = value
        .as_array()
        .ok_or_else(|| "skills must be an array".to_owned())?;
    entries
        .iter()
        .enumerate()
        .map(|(index, entry)| {
            if entry.is_object() {
                serde_json::from_value(entry.clone())
                    .map_err(|error| format!("skills[{index}]: {error}"))
            } else {
                Err(format!("skills[{index}] must be an object"))
            }
        })
        .collect()
}

pub(crate) async fn handle_chat(
    request: &Value,
    writer: &SharedWriter,
    registry: &Arc<RunRegistry>,
    session_task: &SessionTaskHandle,
) {
    let request_writer = writer.for_request(request);
    let writer = &request_writer;
    log::debug!("handle_chat: received chat request");

    if let Err(message) = input_rules::chat_preflight(request) {
        let _ = writer
            .write_json_line(&input_rules::error(request, &message))
            .await;
        return;
    }

    // The daemon owns the conversation; the session owns the gremlin. The
    // front-end never sends a gremlin id — it only addresses the session.
    let text = request.get("text").and_then(|v| v.as_str()).unwrap_or("");
    // Optional repository-context snapshot captured by the TUI. Kept separate
    // from `text` and appended to the system prompt as low-trust metadata.
    let context = request
        .get("context")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    // Client-generated turn id, echoed on every chat event so the TUI can
    // drop stale events from a superseded turn.
    let turn = request
        .get("turn")
        .and_then(|v| v.as_str())
        .map(String::from);
    // The operator's project root, supplied by the TUI. When absent (non-TUI
    // callers), fall back to the daemon's resolved project root — resolved
    // *after* `init_global()` so `paths.project-root` is visible.
    let project_root = request
        .get("project_root")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(std::path::PathBuf::from);

    // The operator's environment, supplied by the TUI as a JSON object. When
    // absent (non-TUI callers), fall back to the daemon's base process env
    // snapshot so commands still run with a sane environment. The map lives
    // only on the in-memory `Gremlin.env` — never persisted to state or logs.
    let env = resolve_chat_env(request, base_process_env());

    // ── Targeted message (correction for a live execution) ──────────
    //
    // When `target` is present the operator wants to correct a specific
    // in-flight execution without starting a new turn. The message goes
    // through the exact execution's input inbox — never through the
    // session's persistent chat-gremlin task queue.
    if request.get("target").is_some() {
        super::input::handle_correction(request, session_task, writer).await;
        return;
    }

    // Decode the entire payload before admitting any part of an ordinary turn.
    let requested_skills = match decode_requested_skills(request) {
        Ok(skills) => skills,
        Err(message) => {
            let _ = writer.write_json_line(&error_response(&message)).await;
            return;
        }
    };

    // ── Concurrent submission check ─────────────────────────────────
    // Fast-path advisory check: reject a second session chat prompt while a
    // turn is still in-flight. The real atomic gate is `SetCurrentTurn`
    // inside `run_turn`, which runs under the session task's single
    // dispatcher — two concurrent submissions cannot both pass that
    // compare-and-swap. This check merely avoids the wasted work of
    // config init / client setup when the session is already busy.
    //
    // Check `is_closed` first so a dead session gets an accurate message
    // rather than the misleading "session busy" error.
    let wake = request.get("wake").and_then(Value::as_bool) == Some(true);
    // Done reaches the UI before accounting and re-parking finish. Only
    // automatic wakes wait for that turn; ordinary prompts still fail fast.
    if wake {
        if let Some(mut current) = session_task.get_current_turn().await {
            let _ = current.done.wait_for(|done| *done).await;
        }
    }
    if session_task.is_closed().await {
        let resp = error_response("session closed");
        let _ = writer.write_json_line(&resp).await;
        return;
    }
    if !session_task.is_idle_for_chat().await {
        let resp =
            error_response("session busy: a turn is in progress; use target for corrections");
        let _ = writer.write_json_line(&resp).await;
        return;
    }

    // 1. Init config
    match config::init_global() {
        Ok(_) => {}
        Err(e) => {
            let resp = error_response(&format!("config init: {e}"));
            let _ = writer.write_json_line(&resp).await;
            return;
        }
    };

    let project_root = project_root.unwrap_or_else(config::project_root);
    let cfg = match config::Config::load_for_overlay(&config::project_overlay_dir(&project_root)) {
        Ok(cfg) => Arc::new(cfg),
        Err(error) => {
            let _ = writer
                .write_json_line(&error_response(&error.to_string()))
                .await;
            return;
        }
    };

    // 2. Resolve the chat model through the TUI model resolver:
    //    tui.json -> tui-model -> default-model. The resolver returns a
    //    concrete spec (profile references already resolved), so only the
    //    `ModelURI` shape check remains before the spec goes into the
    //    per-turn chat definition.
    let (chat_model, task_models) = match config::resolve_tui_chat_model(&cfg, &project_root) {
        Ok(Some((_source, spec, task_models, _profile))) => match ModelURI::parse(&spec) {
            Ok(uri) => (uri, task_models),
            Err(e) => {
                let resp = error_response(&format!("invalid chat model {spec:?}: {e}"));
                let _ = writer.write_json_line(&resp).await;
                return;
            }
        },
        Ok(None) => {
            let resp = error_response("no model configured");
            let _ = writer.write_json_line(&resp).await;
            return;
        }
        Err(e) => {
            let resp = error_response(&format!("invalid chat model: {e}"));
            let _ = writer.write_json_line(&resp).await;
            return;
        }
    };

    // 3. Gather per-turn inputs: skills and system prompt.
    let project_root_for_skills = project_root.clone();
    let config_for_skills = Arc::clone(&cfg);
    let all_skills = Arc::new(
        tokio::task::spawn_blocking(move || {
            crate::skills::discover(&project_root_for_skills, &config_for_skills)
        })
        .await
        .unwrap_or_default(),
    );
    let system_prompt =
        crate::executor::supervisor::chat_system_prompt::chat_system_prompt().to_string();

    // 4. Resolve the session's chat gremlin handle — reuse, resume, or fresh.
    //    `reusable_chat_gremlin_id` waits for any in-flight turn to finish, so
    //    model-loaded skills pushed by the running turn are visible before the
    //    turn task snapshots the active set below.
    let handle = match resolve_chat_handle(
        registry,
        session_task,
        &chat_model,
        &system_prompt,
        &project_root,
        &env,
        Arc::clone(&cfg),
    )
    .await
    {
        Ok(handle) => handle,
        Err(resp) => {
            let _ = writer.write_json_line(&resp).await;
            return;
        }
    };

    if session_task.is_closed().await {
        let resp = error_response("session closed");
        let _ = writer.write_json_line(&resp).await;
        return;
    }

    // 5. Queue the turn onto the persistent task. The task takes the gremlin
    //    out of the session, installs a fresh per-turn cancel token, runs the
    //    stage, and re-parks it. A `false` reply means the task has exited —
    //    drop the stale handle and report the failure.
    let (wake_decision, decision_rx) = if wake {
        let (decision, decided) = tokio::sync::oneshot::channel();
        (Some(decision), Some(decided))
    } else {
        (None, None)
    };
    let mut limits = cfg.limits().clone();
    limits.compaction_threshold_tokens =
        resolve_chat_compaction_threshold(&env, cfg.chat_compaction_threshold_tokens());
    let prompt = PromptMsg {
        wake_decision,
        text: text.to_string(),
        context: context.to_string(),
        turn: turn.clone(),
        chat_model: chat_model.clone(),
        task_models,
        limits,
        clear_scratchpad: cfg.clear_scratchpad_after_chat_turn(),
        tool_hooks: (!cfg.hooks().is_empty())
            .then(|| crate::config::StageHooks::Settings(cfg.hooks().clone())),
        system_prompt,
        project_root,
        env,
        requested_skills,
        all_skills,
    };
    if !handle.send(prompt).await {
        session_task.set_chat_handle(None).await;
        let resp = error_response("chat gremlin task exited");
        let _ = writer.write_json_line(&resp).await;
        return;
    }

    let release = if let Some(decision_rx) = decision_rx {
        use super::prompt_msg::WakeDecision;
        match decision_rx.await {
            Ok(WakeDecision::Empty) => {
                let _ = writer
                    .write_json_line(&ok_response(serde_json::json!({"started": false})))
                    .await;
                return;
            }
            Ok(WakeDecision::Admitted(release)) => Some(release),
            Err(_) => {
                let _ = writer
                    .write_json_line(&error_response("chat gremlin stopped before wake decision"))
                    .await;
                return;
            }
        }
    } else {
        None
    };

    // Acknowledge enqueue only. The bus carries output correlated with this
    // caller's token; an execution identity exists only when its stage starts.
    let ack = serde_json::json!({"chat_run_id": handle.id, "enqueued": true, "turn": turn, "req_id": request.get("req_id")});
    let _ = writer.write_json_line(&ok_response(ack)).await;
    if let Some(release) = release {
        let _ = release.send(());
    }
}

/// Resolve the session's chat gremlin handle — reuse, resume, or fresh.
///
/// The decision is a flat early-return chain:
/// 1. If the session holds a live handle whose task is running and whose id
///    matches a parked gremlin or the setup handoff, return it.
/// 2. If a parked gremlin id exists but the handle is stale (task exited),
///    re-drive the parked gremlin under the same id.
/// 3. Otherwise reserve a fresh id and spawn a brand-new chat gremlin task.
///
/// On failure returns the already-formatted error response (the caller
/// is responsible for writing it).
#[allow(clippy::too_many_arguments)]
pub(super) async fn resolve_chat_handle(
    registry: &Arc<RunRegistry>,
    session_task: &SessionTaskHandle,
    chat_model: &ModelURI,
    system_prompt: &str,
    project_root: &Path,
    env: &HashMap<String, String>,
    cfg: Arc<config::Config>,
) -> Result<ChatGremlinHandle, Value> {
    // Run-map reads (`contains_run`, `reserve_chat_id`) go through the
    // registry; every session-scoped operation uses `session_task`.
    let id = reusable_chat_gremlin_id(session_task).await;

    if let Some(existing_id) = &id {
        // The gremlin may have been removed from the run map by a control-side
        // `stop`. Treat it as gone and let the next message start fresh.
        if !registry.contains_run(existing_id).await {
            let _ = session_task.take_gremlin(existing_id).await;
            let _ = session_task.remove_chat_id(existing_id).await;
            session_task.set_chat_handle(None).await;
        } else {
            // Live handle with matching id: reuse.
            if let Some(handle) = session_task.get_chat_handle().await {
                if !handle.is_finished() && handle.id == *existing_id {
                    return Ok(handle);
                }
            }
            // Stale handle (task exited): re-drive the parked gremlin.
            session_task.set_chat_handle(None).await;
            if let Some(handle) =
                spawn_resumed_chat_gremlin(existing_id, session_task, registry).await
            {
                return Ok(handle);
            }
            // Parked gremlin is gone — remove stale ownership.
            let _ = session_task.remove_chat_id(existing_id).await;
        }
    }

    // Fresh gremlin.
    spawn_fresh_chat_gremlin(
        session_task,
        registry,
        chat_model,
        system_prompt,
        project_root,
        env,
        Arc::clone(&cfg),
    )
    .await
}

/// Re-drive a parked chat gremlin whose task has exited.
///
/// A permanent cancel ends a task but leaves the gremlin parked (the turn's
/// terminal path re-inserts it before the loop breaks). Re-driving it under the
/// same id keeps its run-map entry owned and avoids an orphan. Returns `None`
/// when no gremlin is parked or its run was removed (the caller builds fresh).
async fn spawn_resumed_chat_gremlin(
    id: &str,
    session_task: &SessionTaskHandle,
    registry: &Arc<RunRegistry>,
) -> Option<ChatGremlinHandle> {
    let gremlin = session_task.take_gremlin(id).await?;
    // Re-check under the registry lock: stop may have won since resolve's check.
    turn::spawn_redriven_chat_gremlin(gremlin, Arc::clone(registry), session_task.clone()).await
}

/// Reserve an id, build a fresh chat gremlin, and spawn its persistent task.
///
/// On success the handle is stored on the session and returned. On failure the
/// already-formatted error response is returned for the caller to write.
#[allow(clippy::too_many_arguments)]
async fn spawn_fresh_chat_gremlin(
    session_task: &SessionTaskHandle,
    registry: &Arc<RunRegistry>,
    chat_model: &ModelURI,
    system_prompt: &str,
    project_root: &Path,
    env: &HashMap<String, String>,
    cfg: Arc<config::Config>,
) -> Result<ChatGremlinHandle, Value> {
    let chat_run_id = session_task.get_chat_run_id().await;
    let id = match &chat_run_id {
        Some(id) => id.clone(),
        None => registry
            .reserve_chat_id()
            .await
            .map_err(|error| error_response(&error))?,
    };
    // Parking commits the reservation atomically; every setup failure leaves
    // the advertised identity owned by the session until retry or teardown.
    let gremlin = create_chat_gremlin(&id, chat_model, system_prompt, project_root, env, cfg)
        .map_err(|error| error_response(&error))?;
    if session_task.is_closed().await {
        return Err(error_response("session closed"));
    }
    let handle = spawn_chat_gremlin(gremlin, Arc::clone(registry), session_task.clone())
        .await
        .ok_or_else(|| error_response("session closed"))?;
    // Ownership is registered by `spawn_chat_gremlin` as part of parking.
    Ok(handle)
}

/// Return the session's reusable session chat, waiting for an installed turn to
/// re-park or retaining the live task's identity during setup.
pub(crate) async fn reusable_chat_gremlin_id(session_task: &SessionTaskHandle) -> Option<String> {
    loop {
        // Parked gremlin wins; otherwise look at the in-flight turn.
        let (ids, turn) = tokio::join!(
            session_task.get_chat_gremlin_keys(),
            session_task.get_current_turn(),
        );

        if let Some(id) = ids.into_iter().next() {
            return Some(id);
        }

        let done = match turn {
            Some(turn) if !*turn.done.borrow() => Some(turn.done),
            // A turn with `done == true` completed but left no parked gremlin
            // (e.g. a stop removed it after a soft interrupt). Waiting on it
            // would spin forever, so report "no reusable gremlin".
            Some(_) => {
                // The turn finished but its done watch may have fired
                // before the gremlin was re-parked. Recheck.
                let ids = session_task.get_chat_gremlin_keys().await;
                return ids.into_iter().next();
            }
            None => {
                // The persistent task may own the gremlin during setup,
                // before CurrentTurn is installed. Its live handle still owns
                // the session chat; queue on it rather than creating a replacement.
                if let Some(handle) = session_task.get_chat_handle().await {
                    if !handle.is_finished() {
                        return Some(handle.id);
                    }
                }
                return session_task
                    .get_chat_gremlin_keys()
                    .await
                    .into_iter()
                    .next();
            }
        };

        let mut done = done.expect("in-flight turn checked above");
        if done.wait_for(|v| *v).await.is_err() {
            // Sender dropped without publishing. Re-check the session: the
            // turn may have been cleared by another path and re-inserted the
            // gremlin in the meantime.
            return session_task
                .get_chat_gremlin_keys()
                .await
                .into_iter()
                .next();
        }
        // The turn finished — loop to re-check the parked set.
    }
}

pub(crate) fn create_chat_gremlin(
    id: &str,
    default_model: &ModelURI,
    system_prompt: &str,
    project_root: &Path,
    env: &HashMap<String, String>,
    cfg: Arc<config::Config>,
) -> Result<Gremlin, String> {
    use crate::executor::gremlin::RuntimeConfig;
    use crate::executor::state::StateData;

    let project_root = project_root.to_path_buf();

    // Id is pre-reserved through the actor, so no collision check needed.
    let gremlin_id = validate_gremlin_id(id).map_err(|e| format!("invalid id: {e}"))?;

    // Build initial state and create StateData (which writes state.json).
    let initial: Map<String, Value> = serde_json::json!({
        "id": gremlin_id.as_str(),
        "kind": "chat",
        "project_root": project_root.to_string_lossy(),
        "workdir": "",
        "status": "running",
        "started_at": state::now_stamp(),
        "model": default_model.to_string(),
        "stage": "chat",
        "pid": std::process::id(),
        "pid_recorded_at": state::now_stamp(),
        "attempt": "",
        "exit_code": null,
        "definition_path": "",
        "description": "",
        "parent_id": "",
        "definition_args": [],
        "stage_inputs": {},
        "group_name": "",
        "child_key": "",
        "metadata": {},
    })
    .as_object()
    .unwrap()
    .clone();

    let state = StateData::new(gremlin_id.as_str(), &initial, /* ephemeral */ false)
        .map_err(|e| format!("failed to write state: {e}"))?;

    // Chat definitions are never serialized — skip the definition.json blob.

    let runtime_config = RuntimeConfig::snapshot(cfg, None);
    ModelClient::from_uri(default_model.clone())
        .map_err(|e| format!("invalid default model '{default_model}': {e}"))?;

    let scratchpad = crate::executor::gremlin::scratchpad(&gremlin_id, false)
        .map_err(|e| format!("failed to prepare scratchpad: {e}"))?;

    Ok(Gremlin {
        id: gremlin_id,
        definition_path: None,
        model_override: None,
        definition: Box::new(ChatDefinition::new(
            "chat".to_string(),
            PathBuf::from("."),
            default_model.clone(),
            system_prompt.to_string(),
        )),
        workdir: None,
        scratchpad,
        project_root,
        state,
        env: env.clone(),
        scripts: None,
        loop_iter: "1".to_string(),
        stage_inputs: HashMap::new(),
        runtime_config,
        cancel_token: None,
        background_commands: Some(crate::clients::tools::BackgroundCommands::for_run(id)),
        interactive_sessions: None,
        is_daemon_run: false,
        execution_inputs: Default::default(),
        accounting: Arc::new(std::sync::OnceLock::new()),
        run_log: None,
        clean_cmds: Vec::new(),
        enclosing_task_models: None,
        enclosing_model: None,
        session_access: Default::default(),
        extra_sandbox_roots: Vec::new(),
        native_definition: None,
        resume_cursor: None,
    })
}

#[cfg(test)]
mod compaction_policy_tests {
    use super::*;

    #[test]
    fn chat_compaction_policy_uses_submission_environment_then_file_setting() {
        for (setting, override_value, expected) in [
            (Some(1000), Some("10"), Some(10)),
            (Some(1000), Some("0"), None),
            (Some(1000), Some("invalid"), Some(1000)),
            (Some(1000), None, Some(1000)),
            (Some(0), None, None),
            (None, None, None),
        ] {
            let pipeline_limits = config::RunLimits {
                compaction_threshold_tokens: Some(5),
                ..Default::default()
            };
            let request = serde_json::json!({"env": override_value.map(|value| {
                HashMap::from([("GREMLINS_COMPACTION_THRESHOLD_TOKENS", value)])
            }).unwrap_or_default()});
            let baseline = HashMap::from([(
                "GREMLINS_COMPACTION_THRESHOLD_TOKENS".to_owned(),
                "999".to_owned(),
            )]);
            let env = resolve_chat_env(&request, &baseline);
            let mut limits = pipeline_limits.clone();
            limits.compaction_threshold_tokens = resolve_chat_compaction_threshold(&env, setting);
            assert_eq!(limits.compaction_threshold_tokens, expected);
            assert_eq!(pipeline_limits.compaction_threshold_tokens, Some(5));
        }
    }
}
