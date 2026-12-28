//! Model configuration op handlers: model, chat_model, compact.

use serde_json::Value;

use crate::clients::client::Client as LlmClient;
use crate::config;

use super::super::session_task::SessionTaskHandle;
use super::super::{error_response, ok_response};

/// Show, set, or clear the TUI chat model override.
pub(crate) async fn handle_model(request: &Value) -> Value {
    match config::init_global() {
        Ok(_) => {}
        Err(e) => return error_response(&format!("config init: {e}")),
    };

    let project_root = request
        .get("project_root")
        .and_then(Value::as_str)
        .filter(|root| !root.is_empty())
        .map(std::path::PathBuf::from)
        .unwrap_or_else(config::project_root);
    let cfg = match config::Config::load_for_overlay(&config::project_overlay_dir(&project_root)) {
        Ok(cfg) => cfg,
        Err(error) => return error_response(&error.to_string()),
    };

    let clear = request
        .get("clear")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);

    if clear {
        if let Err(e) = config::clear_tui_model_override(&project_root) {
            return error_response(&e);
        }
    } else if let Some(spec) = request.get("model").and_then(|v| v.as_str()) {
        let spec = spec.trim();
        if spec.is_empty() {
            return error_response("missing 'model' field");
        }

        let (_, resolved, _, _) =
            match config::resolve_tui_model_spec(config::TuiModelLayer::Override, spec, &cfg) {
                Ok(selection) => selection,
                Err(e) => return error_response(&format!("invalid model: {e}")),
            };
        if let Err(e) = LlmClient::parse(&resolved) {
            return error_response(&format!("invalid model spec {resolved:?}: {e}"));
        }
        if let Err(e) = config::write_tui_model_override(&project_root, spec) {
            return error_response(&e);
        }
    }

    match config::resolve_tui_chat_model(&cfg, &project_root) {
        Ok(Some((source, spec, task_models, profile))) => ok_response(serde_json::json!({
            "model": spec,
            "source": source.as_str(),
            "profile": profile,
            "task_models": task_models,
        })),
        Ok(None) => ok_response(serde_json::json!({
            "model": Value::Null,
            "source": Value::Null,
            "profile": Value::Null,
            "task_models": Value::Null,
            "message": "chat model: not configured",
        })),
        Err(e) => error_response(&format!("invalid model: {e}")),
    }
}

/// Read the session chat's effective model label.
pub(crate) async fn handle_chat_model(_request: &Value, session_task: &SessionTaskHandle) -> Value {
    match session_task.get_chat_model().await {
        Ok(Some(model)) => ok_response(serde_json::json!({ "model": model })),
        Ok(None) => ok_response(serde_json::json!({ "model": Value::Null })),
        Err(error) => error_response(&error),
    }
}

/// Handle the `/compact` TUI command.
pub(crate) async fn handle_compact(_request: &Value, session_task: &SessionTaskHandle) -> Value {
    let ids = session_task.get_chat_ids().await;
    let Some(id) = ids.into_iter().next() else {
        return error_response("no active chat session to compact");
    };

    let turn_active = session_task
        .get_current_turn()
        .await
        .is_some_and(|cur| cur.id == id);
    if turn_active {
        return error_response("cannot compact while a chat turn is active");
    }

    let Some(mut gremlin) = session_task.take_gremlin(&id).await else {
        return error_response("active chat gremlin not found");
    };

    let chat = gremlin
        .definition
        .as_any_mut()
        .and_then(|a| a.downcast_mut::<crate::definition::ChatDefinition>())
        .expect("chat gremlin must carry a ChatDefinition");
    let compaction_state = chat.compaction_state();
    if chat.interrupted() {
        session_task.reinsert_gremlin(&id, gremlin).await;
        return error_response("cannot compact an interrupted chat turn");
    }

    let result = gremlin
        .compact_chat(
            compaction_state,
            super::super::chat_system_prompt::chat_system_prompt(),
        )
        .await;
    session_task.reinsert_gremlin(&id, gremlin).await;
    match result {
        Ok(Some(report)) => ok_response(serde_json::to_value(&report).unwrap_or_default()),
        Ok(None) => {
            ok_response(serde_json::json!({"compacted": false, "reason": "nothing to compact"}))
        }
        Err(error) => error_response(&error),
    }
}
