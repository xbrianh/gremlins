//! Op handlers for the control and session sockets.
//! Re-exports from focused submodules.

pub(crate) mod control;
pub(crate) mod log_level;
pub(crate) mod model;
mod oneshot;
pub(crate) mod query;
mod settings;

// Control ops
pub(crate) use control::{
    handle_launch, handle_resume, handle_rm, handle_session_stop, handle_stop,
    stop_session_chat_gremlin,
};

use serde_json::Value;
use std::sync::Arc;

use crate::config;

use crate::executor::socket;

use super::run_registry::RunRegistry;
use super::session::run_session_listener;
use super::session_task::{spawn_session_task, SessionTaskHandle};
use super::{error_response, ok_response, SessionRegistry};

// Create session stays here — it's the coordinating factory, not purely
// control or query.
pub(crate) async fn handle_create_session(
    _request: &Value,
    registry: &Arc<RunRegistry>,
    sessions: &SessionRegistry,
) -> Value {
    // Session ids use the same charset as gremlin ids but a distinct prefix
    // so a session id can never collide with a gremlin id. The registry lock
    // is held across both the collision check and the insert, so two
    // concurrent `create_session` calls cannot reserve the same id.
    let state_root = config::state_root();
    let registry_for_session = Arc::clone(registry);
    let (session_id, session_handle) = {
        let mut registry = sessions.lock().unwrap();
        loop {
            let candidate = format!("sess-{}", crate::core::entropy::token_hex(8));
            if !registry.contains_key(&candidate) {
                let handle: SessionTaskHandle = spawn_session_task(
                    state_root.clone(),
                    candidate.clone(),
                    Arc::clone(&registry_for_session),
                    Some(sessions.clone()),
                );
                registry.insert(candidate.clone(), handle.clone());
                break (candidate, handle);
            }
        }
    };

    let listener = match socket::bind_session_socket(&state_root, &session_id) {
        Ok(listener) => listener,
        Err(e) => {
            // Roll the session back so a failed bind does not leak a
            // registry entry or a session task.
            session_handle.teardown(false).await;
            return error_response(&e);
        }
    };

    let chat_run_id = match registry.reserve_chat_id().await {
        Ok(id) => id,
        Err(error) => {
            session_handle.teardown(false).await;
            return error_response(&error);
        }
    };
    if !session_handle
        .reserve_chat_run_id(chat_run_id.clone())
        .await
    {
        session_handle.teardown(false).await;
        return error_response("session closed");
    }

    let listener_registry = Arc::clone(registry);
    let listener_session_id = session_id.clone();
    let listener_session_task = session_handle.clone();
    let listener_sessions = Arc::clone(sessions);
    let listener_task = tokio::spawn(async move {
        run_session_listener(
            listener,
            listener_session_id,
            listener_registry,
            listener_session_task,
            listener_sessions,
        )
        .await;
    });

    // Stash the listener handle with the session task so teardown can abort it.
    session_handle.set_listener_task(listener_task).await;

    ok_response(serde_json::json!({
        "session_id": session_id,
        "chat_run_id": chat_run_id,
        "socket": format!("{session_id}.sock"),
    }))
}

// Query ops
pub(crate) use query::{handle_artifact, handle_snapshot, handle_status};

pub(crate) use log_level::handle_log_level;

pub(crate) use settings::handle_config;

// Model ops
pub(crate) use model::{handle_chat_model, handle_compact, handle_model};
pub(super) use oneshot::handle_oneshot;

fn project_config(
    request: &Value,
) -> Result<(std::path::PathBuf, config::Config), config::ConfigError> {
    let project_root = request
        .get("project_root")
        .and_then(Value::as_str)
        .filter(|root| !root.is_empty())
        .map(std::path::PathBuf::from)
        .unwrap_or_else(config::project_root);
    let cfg = config::Config::load_for_overlay(&config::project_overlay_dir(&project_root))?;
    Ok((project_root, cfg))
}
