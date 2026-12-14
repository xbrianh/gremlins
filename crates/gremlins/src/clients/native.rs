//! Shared run-state scaffolding for native provider backends.
//!
//! [`NativeRunState`] holds the per-backend state common to every provider
//! that drives the agent loop through a [`DynModel<Completion>`]. Each backend plugs
//! its own client construction into [`NativeRunState::single_attempt`] by
//! passing the future that builds the per-attempt model.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use rig_core::driver::DynModel;
use rig_core::operation::Completion;

use crate::clients::agent::agent_loop::{run_agent_loop, LoopOpts, RunContext};
use crate::clients::backend::ClientError;
use crate::clients::cancel::{default_classify, CancelToken, ErrorClassifier};
use crate::clients::cancels::CancelsMap;
use crate::clients::interactive::InteractiveSession;
use crate::clients::params::ResolvedParams;
use crate::clients::protocol::CompletedRun;

/// Whether the agent loop should replay structured reasoning items in
/// persistent turn history.
///
/// The Azure OpenAI Responses backend validates `function_call` → `reasoning`
/// id references and therefore needs the id-bearing items kept in history.
/// Other backends omit reasoning from replay to avoid re-billing it as input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PreserveReasoning {
    /// Omit structured reasoning items from persistent turn history.
    No,
    /// Keep structured reasoning items (Azure OpenAI Responses backend).
    Yes,
}

impl PreserveReasoning {
    pub(crate) fn as_bool(self) -> bool {
        matches!(self, Self::Yes)
    }
}

/// Per-backend state shared by every native provider backend.
///
/// `C` is the backend-specific client state (for example an enum of a
/// statically-built client versus the ingredients to build one dynamically
/// per attempt).
pub(crate) struct NativeRunState<C> {
    pub(crate) client_state: C,
    pub(crate) model: String,
    tool_filter: Option<Vec<String>>,
    pub(crate) resolved: ResolvedParams,
    pub(crate) cancels: CancelsMap,
    next_id: AtomicU64,
    log_label: &'static str,
    provider: &'static str,
}

impl<C> NativeRunState<C> {
    pub(crate) fn new(
        client_state: C,
        model: String,
        tool_filter: Option<Vec<String>>,
        resolved: ResolvedParams,
        log_label: &'static str,
        provider: &'static str,
    ) -> Self {
        Self {
            client_state,
            model,
            tool_filter,
            resolved,
            cancels: CancelsMap::default(),
            next_id: AtomicU64::new(1),
            log_label,
            provider,
        }
    }

    /// The backend's `additional_params` object, or `None` when empty.
    pub(crate) fn extra_params(&self) -> Option<serde_json::Value> {
        self.resolved.additional_value()
    }

    /// The model to use for a run: the caller's override when non-empty,
    /// otherwise the backend's configured default model.
    pub(crate) fn effective_model(&self, override_model: Option<&str>) -> String {
        match override_model {
            Some(m) if !m.is_empty() => m.to_string(),
            _ => self.model.clone(),
        }
    }

    /// Cancel every in-flight token for `gremlin_id`.
    pub(crate) fn reap(&self, gremlin_id: &str) {
        self.cancels
            .reap_all(gremlin_id, self.log_label, &self.model);
    }

    /// Execute a single agent-loop attempt, registering and cleaning up a
    /// cancel token for the given `gremlin_id`.
    ///
    /// `make_model` is awaited to obtain the [`DynModel<Completion>`] for this
    /// attempt; the caller is responsible for building it, including resolving
    /// the effective model name. Once the model is available the agent loop
    /// runs once with the backend's error classifier and request options.
    pub(crate) async fn single_attempt(
        &self,
        prompt: &str,
        ctx: RunContext,
        cancel: Arc<CancelToken>,
        interactive: InteractiveSession,
        preserve_reasoning: PreserveReasoning,
        make_model: impl std::future::Future<Output = Result<DynModel<Completion>, ClientError>>,
    ) -> Result<CompletedRun, ClientError> {
        let gremlin_id = ctx.params.gremlin_id.clone().unwrap_or_default();
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.cancels.insert(&gremlin_id, id, cancel.clone())?;

        let result = async {
            let model = make_model.await?;
            run_agent_loop(
                model,
                prompt,
                ctx,
                cancel,
                LoopOpts {
                    provider: self.provider,
                    extra: self.extra_params(),
                    tool_filter: self.tool_filter.as_deref(),
                    tool_mode: crate::clients::tools::tool_specs::ToolMode::Full,
                    classify_error: Some(default_classify as ErrorClassifier),
                    temperature: self.resolved.temperature,
                    max_tokens: self.resolved.max_tokens,
                    preserve_reasoning_in_history: preserve_reasoning.as_bool(),
                    preamble: None,
                    single_turn: false,
                    compaction: false,
                },
                interactive,
            )
            .await
        }
        .await;

        self.cancels.remove(&gremlin_id, id);
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clients::agent::agent_loop::loop_opts;
    use crate::clients::agent::scripted::{ContextProbe, LoopFixture};
    use crate::clients::backend::Backend;
    use crate::conversation::standard::StandardConversation;
    use std::sync::Mutex;

    #[tokio::test]
    async fn configured_provider_is_only_a_fallback_and_never_inferred_from_model() {
        for (configured, selected, has_key) in [
            ("chatgpt", None, true),
            ("openai", None, true),
            ("xai", None, true),
            ("azure-openai", None, false),
            ("anthropic", None, false),
            ("chatgpt", Some("azure-openai"), false),
            ("azure-openai", Some("openai"), true),
        ] {
            let backend = selected.map(|provider| {
                Arc::new(ContextProbe {
                    provider,
                    seen: Arc::new(Mutex::new(Vec::new())),
                }) as Arc<dyn Backend>
            });
            let mut fixture = LoopFixture::new();
            fixture.conversation(Box::new(StandardConversation::new(
                "work", false, None, backend,
            )));
            fixture.script([crate::clients::agent::scripted::reply_turn(
                "finished", "done",
            )]);
            fixture
                .run_with_opts(
                    "work",
                    LoopOpts {
                        provider: configured,
                        ..loop_opts(None)
                    },
                )
                .await;
            let requests = fixture.model.requests();
            assert_eq!(requests.len(), 1);
            assert_eq!(
                requests[0].options.cache_key.is_some(),
                has_key,
                "configured={configured}, selected={selected:?}"
            );
        }
    }
}
