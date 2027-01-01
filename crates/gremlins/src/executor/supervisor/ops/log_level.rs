//! Live run log-level control; daemon-level control stays in dispatch.

use serde_json::Value;
use std::sync::Arc;

use crate::events::RunLogLevel;

use super::super::run_registry::RunRegistry;
use super::super::{error_response, ok_response, valid_id};

pub(crate) async fn handle_log_level(request: &Value, registry: &Arc<RunRegistry>) -> Value {
    let id = match valid_id(request) {
        Ok(id) => id,
        Err(response) => return response,
    };
    let request = request.clone();
    match registry
        .apply_run_log_level(id, move || parse_level(&request))
        .await
    {
        Err(message) => error_response(&message),
        Ok((previous, Some(level))) => ok_response(serde_json::json!({
            "id": id, "level": level.to_string(), "previous": previous.to_string()
        })),
        Ok((previous, None)) => {
            ok_response(serde_json::json!({"id": id, "level": previous.to_string()}))
        }
    }
}

fn parse_level(request: &Value) -> Result<Option<RunLogLevel>, String> {
    RunLogLevel::from_json(request.get("level"))
        .map_err(|_| "accepted log levels: off, error, warn, info, debug".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::run_log_level;
    use serde_json::json;
    use tokio::sync::watch;

    #[tokio::test]
    async fn rejects_missing_and_invalid_ids() {
        let (shutdown, _rx) = watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        for request in [
            json!({}),
            json!({"id": null}),
            json!({"id": false}),
            json!({"id": 1}),
            json!({"id": []}),
            json!({"id": {}}),
            json!({"id": ""}),
            json!({"id": "../escape"}),
            json!({"id": " spaced "}),
        ] {
            assert_eq!(handle_log_level(&request, &registry).await["type"], "error");
        }
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn live_chat_round_trip_and_dead_id_rejection() {
        let _daemon_lock = crate::executor::daemon_log_level::TEST_LEVEL_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let daemon_level = crate::executor::daemon_log_level::current();
        use crate::clients::cancel::CancelToken;
        use crate::executor::gremlin::Attempt;
        use crate::model_uri::ModelURI;
        use crate::test_support::Sandbox;
        use std::collections::HashMap;
        use std::sync::Arc;

        let _sandbox = Sandbox::new();
        let project = tempfile::TempDir::new().unwrap();
        let (shutdown, _rx) = watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let gremlin = crate::executor::gremlin::Gremlin::init_chat(
            &registry.reserve_chat_id().await.unwrap(),
            &ModelURI::parse("openai/echo").unwrap(),
            "helpful",
            project.path(),
            &HashMap::new(),
            std::sync::Arc::new(crate::config::Config::default()),
            "test",
        )
        .await
        .unwrap();
        let id = gremlin.id().to_owned();
        let id = id.as_str();
        let pin = Attempt::select(id).await;
        gremlin.assert_attempt(&pin).await;
        let gremlin = registry
            .register_chat_for_test(gremlin, CancelToken::new())
            .await;
        gremlin.assert_attempt(&pin).await;
        assert_eq!(
            handle_log_level(&json!({"id": id}), &registry).await,
            json!({"type": "ok", "id": id, "level": "info"})
        );
        for (level, previous) in [("debug", "info"), ("off", "debug"), ("warn", "off")] {
            assert_eq!(
                handle_log_level(&json!({"id": id, "level": level}), &registry).await,
                json!({"type": "ok", "id": id, "level": level, "previous": previous})
            );
            pin.assert_recorded_log_level(level).await;
            assert_eq!(run_log_level(id).to_string(), level);
            assert_eq!(crate::executor::daemon_log_level::current(), daemon_level);
        }
        let assert_live_unchanged = pin.bind_rejected_log_level_assertion().await;
        for level in [json!(null), json!(false), json!("trace"), json!("INFO")] {
            assert_eq!(
                handle_log_level(&json!({"id": id, "level": level}), &registry).await["type"],
                "error"
            );
            assert_live_unchanged().await;
            assert_eq!(run_log_level(id), RunLogLevel::Warn);
        }
        registry.stop_run(id).await;
        assert_eq!(run_log_level(id), RunLogLevel::Info);
        assert_eq!(crate::executor::daemon_log_level::current(), daemon_level);
        let assert_stopped_unchanged = pin.bind_rejected_log_level_assertion().await;
        for request in [json!({"id": id}), json!({"id": id, "level": "debug"})] {
            assert_eq!(handle_log_level(&request, &registry).await["type"], "error");
            assert_stopped_unchanged().await;
        }
        drop(gremlin);
    }
}
