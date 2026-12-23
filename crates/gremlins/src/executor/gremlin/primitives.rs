//! Worker-owned primitive preparation on the exact retained backing.

use std::collections::HashMap;

use crate::artifacts::resolve::collect_checkout_keys;
use crate::clients::client::Client;
use crate::definition::{Agent, Exec, ExecutorStage};
use crate::executor::agent_runner::{agent_prepare_err, prepare_agent, AgentPrepared};
use crate::executor::checkout::Checkout;
use crate::executor::exec_runner::{exec_prepare_err, prepare_exec, ExecPrepared};
use crate::executor::RunError;
use crate::model_uri::ModelURI;

use super::{projection, Gremlin};

impl Gremlin {
    pub(crate) fn resolve_model_spec(
        &self,
        stage: &ExecutorStage,
        enclosing_model: Option<&ModelURI>,
    ) -> Result<ModelURI, RunError> {
        if let Some(selection) = &self.runtime_config.resolved_model_selection {
            let checkpoint = self
                .state
                .as_ref()
                .read_checkpoint()
                .and_then(|snapshot| snapshot.decode_object())
                .unwrap_or_default();
            let path = projection::model_path(&checkpoint);
            let path = path
                .as_deref()
                .filter(|path| !path.is_empty())
                .unwrap_or(stage.name());
            return ModelURI::parse(selection.model_for_stage(path))
                .map_err(|error| RunError::stage_failed(stage.name(), error));
        }
        if let Some(model) = stage.model().or(enclosing_model) {
            return Ok(model.clone());
        }
        let cfg = &self.runtime_config;
        for (exact, prefix) in [
            (
                &cfg.profile_stage_models_exact,
                &cfg.profile_stage_models_prefix,
            ),
            (&cfg.stage_models_exact, &cfg.stage_models_prefix),
        ] {
            if let Some(spec) = exact.get(stage.name()).or_else(|| {
                prefix
                    .iter()
                    .filter(|(key, _)| stage.name().starts_with(key.as_str()))
                    .max_by_key(|(key, _)| key.len())
                    .map(|(_, value)| value)
            }) {
                return ModelURI::parse(spec)
                    .map_err(|error| RunError::stage_failed(stage.name(), error));
            }
        }
        self.definition.default_model().cloned().ok_or_else(|| {
            RunError::stage_failed(stage.name(), "no model configured for agent stage")
        })
    }

    pub(crate) fn resolve_client(
        &self,
        stage: &ExecutorStage,
        enclosing_model: Option<&ModelURI>,
    ) -> Result<Client, RunError> {
        let model = self.resolve_model_spec(stage, enclosing_model)?;
        Client::from_uri(model).map_err(|error| RunError::stage_failed(stage.name(), error))
    }

    pub(in crate::executor) async fn prepare_agent_primitive(
        &self,
        agent: &Agent,
        framework_subs: &HashMap<String, String>,
        loop_iter: &str,
    ) -> Result<(AgentPrepared, Checkout), RunError> {
        let checkout_keys = collect_checkout_keys(
            &crate::executor::gremlin::ArtifactReader::new(self.state.as_ref()),
            &agent.interpolation_map,
            &agent.outputs_map,
            &agent.options,
            loop_iter,
            framework_subs,
        )
        .await
        .map_err(|error| RunError::artifact_resolution(error, &agent.name))?;
        let checkout = Checkout::new(
            &crate::executor::gremlin::ArtifactReader::new(self.state.as_ref()),
            &checkout_keys,
        )
        .await
        .map_err(|error| RunError::stage_failed(&agent.name, error))?;
        let prepared = prepare_agent(
            agent,
            &crate::executor::gremlin::ArtifactReader::new(self.state.as_ref()),
            &checkout,
            loop_iter,
            framework_subs,
        )
        .await
        .map_err(|error| agent_prepare_err(error, &agent.name))?;
        Ok((prepared, checkout))
    }

    pub(in crate::executor) async fn prepare_exec_primitive(
        &self,
        exec: &Exec,
        framework_subs: &HashMap<String, String>,
        loop_iter: &str,
    ) -> Result<(ExecPrepared, Checkout), RunError> {
        let checkout_keys = collect_checkout_keys(
            &crate::executor::gremlin::ArtifactReader::new(self.state.as_ref()),
            &exec.interpolation_map,
            &exec.outputs_map,
            &exec.options,
            loop_iter,
            framework_subs,
        )
        .await
        .map_err(|error| RunError::artifact_resolution(error, &exec.name))?;
        let checkout = Checkout::new(
            &crate::executor::gremlin::ArtifactReader::new(self.state.as_ref()),
            &checkout_keys,
        )
        .await
        .map_err(|error| RunError::stage_failed(&exec.name, error))?;
        let prepared = prepare_exec(
            exec,
            &crate::executor::gremlin::ArtifactReader::new(self.state.as_ref()),
            &checkout,
            loop_iter,
            framework_subs,
        )
        .await
        .map_err(|error| exec_prepare_err(error, &exec.name))?;
        Ok((prepared, checkout))
    }
}
