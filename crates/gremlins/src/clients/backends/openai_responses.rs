use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use rig_core::driver::DynModel;
use rig_core::http_client::DynHttpClient;
use rig_core::operation::Completion;
use rig_core::providers::openai::wire::OPENAI;
use rig_core::providers::openai::{OpenAI, OpenAIConfig, Route};

use crate::clients::backend::{Backend, ClientError, RunParams};
use crate::clients::interactive::InteractiveSession;
use crate::clients::native::{NativeRunState, PreserveReasoning};
use crate::clients::openai_protocol;
use crate::clients::protocol::CompletedRun;

pub(crate) struct OpenAiResponsesBackend {
    state: NativeRunState<OpenAI>,
}

impl OpenAiResponsesBackend {
    pub(crate) fn with_transport(
        provider: &'static str,
        base_url: &str,
        http_client: DynHttpClient,
        model: &str,
        native_block: &HashMap<String, Vec<String>>,
        extra_params: &indexmap::IndexMap<String, String>,
    ) -> Result<Arc<dyn Backend>, String> {
        let client = OpenAIConfig::with_key(&OPENAI, "unused")
            .with_route(Route::Responses)
            .with_base_url(base_url)
            .connect(http_client);
        Ok(Arc::new(Self {
            state: NativeRunState::new(
                client,
                model.to_string(),
                crate::clients::config::tool_filter(native_block),
                openai_protocol::resolve_openai_protocol(provider, extra_params)?,
                "OpenAiResponsesBackend",
                provider,
            ),
        }))
    }
}

#[async_trait]
impl Backend for OpenAiResponsesBackend {
    async fn run(
        &self,
        params: RunParams,
        interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        let model_name = self.state.effective_model(params.model.as_deref());
        let make_model = async { Ok(self.state.client_state.completion(&model_name).erase()) };

        self.state
            .run_attempt(params, interactive, PreserveReasoning::Yes, make_model)
            .await
    }

    super::delegate_native_run_state!(state);

    fn model(&self) -> &str {
        &self.state.model
    }

    fn name(&self) -> &'static str {
        self.state.provider()
    }

    fn build_model(&self, spec: &str) -> Option<DynModel<Completion>> {
        let (provider, model) = crate::model_uri::provider_and_model(spec)?;
        (provider == self.state.provider())
            .then(|| self.state.client_state.completion(&model).erase())
    }
}
