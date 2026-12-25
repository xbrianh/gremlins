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

use super::Gremlin;

impl Gremlin {
    /// The stage's model, which launch resolved into the snapshot, else the
    /// definition default.
    pub(crate) fn resolve_model_spec(&self, stage: &ExecutorStage) -> Result<ModelURI, RunError> {
        stage
            .model()
            .or_else(|| self.definition.default_model())
            .cloned()
            .ok_or_else(|| {
                RunError::stage_failed(stage.name(), "no model configured for agent stage")
            })
    }

    pub(crate) fn resolve_client(&self, stage: &ExecutorStage) -> Result<Client, RunError> {
        let model = self.resolve_model_spec(stage)?;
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
