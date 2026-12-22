//! Cached-client coordination and display of the same retained result.
//!
//! Delegates worker selection and preparation to `gremlin::primitives` without
//! storage access. Dispatch announces and executes that exact client/preparation pair.

use crate::clients::client::Client;
use crate::definition::ExecutorStage;
use crate::executor::agent_runner::AgentPrepared;
use crate::executor::checkout::Checkout;
use crate::executor::gremlin::Gremlin;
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
        let loop_iter = self.loop_iter.clone();
        let (prepared, checkout) = self
            .prepare_agent_primitive(agent, &framework_subs, &loop_iter)
            .await?;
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
