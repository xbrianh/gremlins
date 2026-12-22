//! Stage model selection and client resolution.

use crate::artifacts::resolve::collect_checkout_keys;
use crate::clients::client::Client;
use crate::definition::ExecutorStage;
use crate::executor::agent_runner::{agent_prepare_err, prepare_agent, AgentPrepared};
use crate::executor::checkout::Checkout;
use crate::executor::gremlin::{Gremlin, RuntimeConfig};
use crate::executor::state::contracts::StateStore;
use crate::executor::RunError;
use crate::model_uri::ModelURI;

pub(crate) struct AgentClient {
    pub(crate) client: Client,
    pub(in crate::executor) preparation: Option<(AgentPrepared, Checkout)>,
}

impl From<Client> for AgentClient {
    fn from(client: Client) -> Self {
        Self {
            client,
            preparation: None,
        }
    }
}

impl Gremlin {
    pub(crate) async fn resolve_agent_client(
        &self,
        stage: &ExecutorStage,
        enclosing_model: Option<&ModelURI>,
    ) -> Result<AgentClient, RunError> {
        let client = self.resolve_client(stage, enclosing_model)?;
        let ExecutorStage::Agent { stage: agent, .. } = stage else {
            return Ok(client.into());
        };
        if self.runtime_config.resolved_model_selection.is_some()
            || !agent
                .options
                .get("model")
                .is_some_and(|model| model.is_string())
        {
            return Ok(client.into());
        }
        let framework_subs = self.framework_subs(&agent.name);
        let checkout_keys = collect_checkout_keys(
            self.state.store_ref(),
            &agent.interpolation_map,
            &agent.outputs_map,
            &agent.options,
            &self.loop_iter,
            &framework_subs,
        )
        .await
        .map_err(|error| RunError::artifact_resolution(error, &agent.name))?;
        let checkout = Checkout::new(self.state.store_ref(), &checkout_keys)
            .await
            .map_err(|error| RunError::stage_failed(&agent.name, error))?;
        let prepared = prepare_agent(
            agent,
            self.state.store_ref(),
            &checkout,
            &self.loop_iter,
            &framework_subs,
        )
        .await
        .map_err(|error| agent_prepare_err(error, &agent.name))?;
        let client = client
            .with_request_model(prepared.model.as_deref())
            .map_err(|error| RunError::stage_failed(&agent.name, error))?;
        Ok(AgentClient {
            client,
            preparation: Some((prepared, checkout)),
        })
    }
}

/// Display the already-resolved client without resolving again before dispatch.
pub(crate) fn stage_event_model(client: Option<&Result<AgentClient, RunError>>) -> Option<String> {
    client
        .and_then(|result| result.as_ref().ok())
        .map(|resolved| resolved.client.to_string())
}

/// Resolve a model using a resolved selection first, then the stage model,
/// enclosing model, profile mappings, runtime mappings, and definition default.
pub(crate) fn resolve_model_spec(
    stage: &ExecutorStage,
    runtime_config: &RuntimeConfig,
    state: &dyn StateStore,
    default_model: Option<&ModelURI>,
    enclosing_model: Option<&ModelURI>,
) -> Result<ModelURI, RunError> {
    if let Some(selection) = &runtime_config.resolved_model_selection {
        let path = super::state::projection::string(super::state::projection::field(
            state
                .read_checkpoint()
                .and_then(|snapshot| snapshot.decode_object())
                .unwrap_or_default(),
            "model_stage_path",
        ));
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

    default_model
        .cloned()
        .ok_or_else(|| RunError::stage_failed(stage.name(), "no model configured for agent stage"))
}

/// Resolve the client for a stage.
pub(crate) fn resolve_client_with_context(
    stage: &ExecutorStage,
    runtime_config: &RuntimeConfig,
    state: &dyn StateStore,
    default_model: Option<&ModelURI>,
    enclosing_model: Option<&ModelURI>,
) -> Result<Client, RunError> {
    let spec = resolve_model_spec(stage, runtime_config, state, default_model, enclosing_model)?;
    Client::from_uri(spec).map_err(|m| RunError::stage_failed(stage.name(), m))
}
