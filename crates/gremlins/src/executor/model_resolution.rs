//! Stage model selection and client resolution.

use crate::clients::client::{Client, ModelURI};
use crate::definition::ExecutorStage;
use crate::executor::gremlin::RuntimeConfig;
use crate::executor::state::StateStore;
use crate::executor::RunError;

/// Display the already-resolved client without resolving again before dispatch.
pub(crate) fn stage_event_model(client: Option<&Result<Client, RunError>>) -> Option<String> {
    client
        .and_then(|result| result.as_ref().ok())
        .map(ToString::to_string)
}

/// Resolve a model using a resolved selection first, then the stage model,
/// enclosing model, profile mappings, runtime mappings, and definition default.
pub(crate) fn resolve_model_spec(
    stage: &ExecutorStage,
    runtime_config: &RuntimeConfig,
    state: &dyn StateStore,
    default_model: &ModelURI,
    enclosing_model: Option<&ModelURI>,
) -> Result<ModelURI, RunError> {
    if let Some(selection) = &runtime_config.resolved_model_selection {
        let path = state.read_str("model_stage_path");
        let path = if path.is_empty() { stage.name() } else { &path };
        return ModelURI::parse(selection.model_for_stage(path))
            .map_err(|error| RunError::stage_failed(stage.name(), error));
    }
    if let Some(spec) = stage.model() {
        return Ok(spec.clone());
    }
    if let Some(model) = enclosing_model {
        return Ok(model.clone());
    }

    let stage_name = stage.name();
    let parse =
        |spec: &str| ModelURI::parse(spec).map_err(|m| RunError::stage_failed(stage_name, m));

    let cfg = runtime_config;
    for (exact, prefix) in [
        (
            &cfg.profile_stage_models_exact,
            &cfg.profile_stage_models_prefix,
        ),
        (&cfg.stage_models_exact, &cfg.stage_models_prefix),
    ] {
        // Exact beats prefix; longest prefix wins.
        if let Some(spec) = exact.get(stage_name).or_else(|| {
            prefix
                .iter()
                .filter(|(k, _)| stage_name.starts_with(k.as_str()))
                .max_by_key(|(k, _)| k.len())
                .map(|(_, v)| v)
        }) {
            return parse(spec);
        }
    }

    Ok(default_model.clone())
}

/// Resolve the client for a stage.
pub(crate) fn resolve_client_with_context(
    stage: &ExecutorStage,
    runtime_config: &RuntimeConfig,
    state: &dyn StateStore,
    default_model: &ModelURI,
    enclosing_model: Option<&ModelURI>,
    default_client: &Client,
) -> Result<Client, RunError> {
    let spec = resolve_model_spec(stage, runtime_config, state, default_model, enclosing_model)?;
    if &spec == default_model {
        Ok(default_client.clone())
    } else {
        Client::from_uri(spec).map_err(|m| RunError::stage_failed(stage.name(), m))
    }
}
