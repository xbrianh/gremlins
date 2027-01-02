//! A single model completion outside any run or chat.

use std::path::PathBuf;

use serde_json::{json, Value};

use super::super::{error_response, ok_response};
use crate::clients::run_naked;
use crate::config;
use crate::events::CorrId;

pub(in crate::executor::supervisor) async fn handle_oneshot(request: &Value) -> Value {
    match complete(request).await {
        Ok(answer) => ok_response(answer),
        Err(error) => error_response(&error),
    }
}

async fn complete(request: &Value) -> Result<Value, String> {
    let model = required_text(request, "model")?.trim();
    let message = required_text(request, "message")?;
    let cfg = project_config(request)?;
    let model = config::resolve_model_reference(model, &cfg)
        .map_err(|error| format!("invalid model: {error}"))?;

    let corr = CorrId::new().with_daemon(format!("oneshot-{}", uuid::Uuid::new_v4()));
    let answer = run_naked(&model, vec![], message, None, false, &corr, cfg.limits())
        .await
        .map_err(|error| format!("one-shot request for {model:?} failed: {error}"))?;
    if answer.text.trim().is_empty() {
        return Err(format!("model {model:?} returned no visible text"));
    }
    Ok(json!({
        "model": model,
        "text": answer.text,
        "input_tokens": answer.input_tokens,
        "output_tokens": answer.output_tokens,
        "truncated": answer.truncated,
    }))
}

fn required_text<'a>(request: &'a Value, field: &str) -> Result<&'a str, String> {
    request
        .get(field)
        .and_then(Value::as_str)
        .filter(|text| !text.trim().is_empty())
        .ok_or_else(|| format!("missing or blank '{field}' field"))
}

fn project_config(request: &Value) -> Result<config::Config, String> {
    config::init_global().map_err(|error| format!("config init: {error}"))?;
    let project_root = request
        .get("project_root")
        .and_then(Value::as_str)
        .filter(|root| !root.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(config::project_root);
    config::Config::load_for_overlay(&config::project_overlay_dir(&project_root))
        .map_err(|error| format!("project config: {error}"))
}
