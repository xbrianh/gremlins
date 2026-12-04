use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use rig_core::providers::openai::OpenAI;

use crate::clients::backend::{Backend, ClientError, RunParams};
use crate::clients::cancel::CancelToken;
use crate::clients::interactive::InteractiveSession;
use crate::clients::native::NativeRunState;
use crate::clients::params::{self, ResolvedParams};
use crate::clients::protocol::CompletedRun;
use rig_core::driver::DynModel;
use rig_core::operation::Completion;

const DEFAULT_MODEL: &str = "gpt-4o";

mod auth;
mod catalog;
#[cfg(test)]
mod test_support;
pub use auth::{
    check_copilot_github_token, check_copilot_oauth_credential, CopilotCredentialStatus,
};
use auth::{resolve_auth, BlockingCopilotTokenExchanger, CopilotTokenExchanger, PROVIDER_NAME};
pub(super) use catalog::list_models;

// ── CopilotRunState ──────────────────────────────────────────────────────

struct CopilotRunState {
    client: OpenAI,
    strict_tools: bool,
    tool_result_array_content: bool,
    native: NativeRunState<()>,
}

/// Parse Copilot-specific typed flags from the model-spec parameter map.
///
/// `strict_tools` and `tool_result_array_content` are strict bools.  A
/// malformed value is a build-time error, never a silent fallback.
///
/// The Copilot `intent` (edits/panel) concept was removed in rig 0.46:
/// Copilot is now configured as an `OpenAI` provider with the copilot dialect.
fn parse_extra_params(
    extra_params: &indexmap::IndexMap<String, String>,
) -> Result<(bool, bool), String> {
    if let Some(v) = extra_params.get("intent") {
        return Err(format!(
            "copilot: the \"intent\" client param ({v:?}) was removed in rig 0.46; \
             Copilot is now configured as an OpenAI provider with the copilot dialect"
        ));
    }
    let strict_tools = match extra_params.get("strict_tools") {
        Some(v) => params::parse_bool("copilot", "strict_tools", v)?,
        None => false,
    };
    let tool_result_array_content = match extra_params.get("tool_result_array_content") {
        Some(v) => params::parse_bool("copilot", "tool_result_array_content", v)?,
        None => false,
    };
    Ok((strict_tools, tool_result_array_content))
}

// ── CopilotBackend ───────────────────────────────────────────────────────

pub struct CopilotBackend {
    state: CopilotRunState,
}

impl CopilotBackend {
    /// Build a Copilot backend.
    ///
    /// Auth precedence: `GITHUB_COPILOT_API_KEY` → `COPILOT_API_KEY` →
    /// `providers.yaml` `"copilot"` entry → `GITHUB_TOKEN` → `GH_TOKEN` →
    /// error.
    pub fn build(
        model: &str,
        native_block: &HashMap<String, Vec<String>>,
        extra_params: &indexmap::IndexMap<String, String>,
    ) -> Result<Arc<dyn Backend>, String> {
        Self::build_with_exchanger(model, native_block, extra_params, || {
            Ok(Arc::new(BlockingCopilotTokenExchanger::new()) as Arc<dyn CopilotTokenExchanger>)
        })
    }

    /// Shared construction path; `make_exchanger` is a parameter so tests can
    /// drive the backend without network access.
    fn build_with_exchanger(
        model: &str,
        native_block: &HashMap<String, Vec<String>>,
        extra_params: &indexmap::IndexMap<String, String>,
        make_exchanger: impl FnOnce() -> Result<Arc<dyn CopilotTokenExchanger>, String>,
    ) -> Result<Arc<dyn Backend>, String> {
        let client = resolve_auth(make_exchanger)?;

        let model = if model.is_empty() {
            DEFAULT_MODEL.to_string()
        } else {
            model.to_string()
        };

        let tool_filter = crate::clients::config::tool_filter(native_block);

        let resolved = Self::resolve_params(extra_params)?;
        let (strict_tools, tool_result_array_content) = parse_extra_params(extra_params)?;

        Ok(Arc::new(Self {
            state: CopilotRunState {
                client,
                strict_tools,
                tool_result_array_content,
                native: NativeRunState::new((), model, tool_filter, resolved, "CopilotBackend"),
            },
        }))
    }
}

#[async_trait]
impl Backend for CopilotBackend {
    fn build_model(&self, spec: &str) -> Option<DynModel<Completion>> {
        let (provider, model) = crate::model_uri::provider_and_model(spec)?;
        if provider == PROVIDER_NAME {
            let mut mdl = self.state.client.completion(&model);
            if self.state.strict_tools {
                mdl.wire = mdl.wire.with_strict_tools();
            }
            if self.state.tool_result_array_content {
                mdl.wire = mdl.wire.with_tool_result_array_content();
            }
            Some(mdl.erase())
        } else {
            None
        }
    }

    async fn run(
        &self,
        params: RunParams,
        interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        let ctx = crate::clients::agent::agent_loop::RunContext::from_params(params.clone());
        let cancel = params.cancel_token.clone().unwrap_or_else(CancelToken::new);
        let model_name = self
            .state
            .native
            .effective_model(ctx.params.model.as_deref());

        let client = &self.state.client;
        let strict_tools = self.state.strict_tools;
        let tool_result_array_content = self.state.tool_result_array_content;

        let make_model = async move {
            let mut mdl = client.completion(&model_name);
            if strict_tools {
                mdl.wire = mdl.wire.with_strict_tools();
            }
            if tool_result_array_content {
                mdl.wire = mdl.wire.with_tool_result_array_content();
            }
            Ok(mdl.erase())
        };

        self.state
            .native
            .single_attempt(
                &params.prompt,
                ctx,
                cancel,
                interactive,
                crate::clients::native::PreserveReasoning::No,
                make_model,
            )
            .await
    }

    super::delegate_native_run_state!(state.native);

    fn model(&self) -> &str {
        &self.state.native.model
    }

    fn name(&self) -> &'static str {
        "copilot"
    }

    fn resolve_params(raw: &indexmap::IndexMap<String, String>) -> Result<ResolvedParams, String> {
        // Validate the typed flags strictly (so a malformed value errors at
        // build time), then resolve temperature/max_tokens and passthrough.
        parse_extra_params(raw)?;

        let mut additional = serde_json::Map::new();
        let mut temperature = None;
        let mut max_tokens = None;

        for (k, v) in raw {
            match k.as_str() {
                "temperature" => temperature = Some(params::parse_f64("copilot", k, v)?),
                "max_tokens" => max_tokens = Some(params::parse_u64("copilot", k, v)?),
                "intent" | "strict_tools" | "tool_result_array_content" => {}
                _ => {
                    additional.insert(k.clone(), params::coerce(v));
                }
            }
        }

        Ok(ResolvedParams {
            temperature,
            max_tokens,
            additional,
        })
    }
}

// ── tests ────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clients::cancel::CancelToken;
    use super::test_support::isolated_env;
    use rig_core::providers::copilot::DIALECT as COPILOT_DIALECT;
    use rig_core::providers::openai::OpenAIConfig;

    #[test]
    fn provider_constants() {
        assert_eq!(PROVIDER_NAME, "copilot");
        assert_eq!(DEFAULT_MODEL, "gpt-4o");
    }

    #[test]
    fn reap_all_cancels_only_own_tokens() {
        let client = OpenAIConfig::with_key(&COPILOT_DIALECT, "tid=1;exp=9999999999").client();
        let backend = CopilotBackend {
            state: CopilotRunState {
                client,
                strict_tools: false,
                tool_result_array_content: false,
                native: NativeRunState::new(
                    (),
                    "gpt-4o".into(),
                    None,
                    ResolvedParams::default(),
                    "test",
                ),
            },
        };
        let a = CancelToken::new();
        let b = CancelToken::new();
        let sibling = CancelToken::new();
        let cancels = &backend.state.native.cancels;
        cancels.insert("gr-test", 1, a.clone()).unwrap();
        cancels.insert("gr-test", 2, b.clone()).unwrap();
        cancels.insert("gr-sibling", 3, sibling.clone()).unwrap();
        backend.reap_all("gr-test");
        assert!(a.is_cancelled());
        assert!(b.is_cancelled());
        assert!(!sibling.is_cancelled());
    }

    #[test]
    fn build_rejects_missing_credentials() {
        let _guard = isolated_env();

        let result = CopilotBackend::build_with_exchanger(
            "gpt-4o",
            &HashMap::new(),
            &indexmap::IndexMap::new(),
            || Err("token exchanger should not be constructed".into()),
        );
        let err = result.expect_err("should be an error");
        assert!(err.contains("no credentials for provider"), "got: {err}");
    }

    // ── parse_extra_params tests ─────────────────────────────────────

    #[test]
    fn extra_params_strict_tools_true() {
        let mut ep: indexmap::IndexMap<String, String> = indexmap::IndexMap::new();
        ep.insert("strict_tools".into(), "true".into());
        let (strict_tools, _) = parse_extra_params(&ep).unwrap();
        assert!(strict_tools);
    }

    #[test]
    fn extra_params_strict_tools_one() {
        let mut ep: indexmap::IndexMap<String, String> = indexmap::IndexMap::new();
        ep.insert("strict_tools".into(), "1".into());
        let (strict_tools, _) = parse_extra_params(&ep).unwrap();
        assert!(strict_tools);
    }

    #[test]
    fn extra_params_strict_tools_malformed_is_error() {
        let mut ep: indexmap::IndexMap<String, String> = indexmap::IndexMap::new();
        ep.insert("strict_tools".into(), "yes".into());
        let err = parse_extra_params(&ep).unwrap_err();
        assert!(err.contains("strict_tools"), "{err}");
    }

    #[test]
    fn extra_params_strict_tools_false_by_default() {
        let (strict_tools, _) = parse_extra_params(&indexmap::IndexMap::new()).unwrap();
        assert!(!strict_tools);
    }

    #[test]
    fn extra_params_tool_result_array_content_true() {
        let mut ep: indexmap::IndexMap<String, String> = indexmap::IndexMap::new();
        ep.insert("tool_result_array_content".into(), "true".into());
        let (_, tool_result_array_content) = parse_extra_params(&ep).unwrap();
        assert!(tool_result_array_content);
    }

    #[test]
    fn extra_params_tool_result_array_content_one() {
        let mut ep: indexmap::IndexMap<String, String> = indexmap::IndexMap::new();
        ep.insert("tool_result_array_content".into(), "1".into());
        let (_, tool_result_array_content) = parse_extra_params(&ep).unwrap();
        assert!(tool_result_array_content);
    }

    #[test]
    fn extra_params_tool_result_array_content_false_by_default() {
        let (_, tool_result_array_content) =
            parse_extra_params(&indexmap::IndexMap::new()).unwrap();
        assert!(!tool_result_array_content);
    }

    #[test]
    fn extra_params_intent_rejected_with_helpful_error() {
        let mut ep: indexmap::IndexMap<String, String> = indexmap::IndexMap::new();
        ep.insert("intent".into(), "edits".into());
        let err = parse_extra_params(&ep).unwrap_err();
        assert!(err.contains("intent"), "{err}");
        assert!(err.contains("removed in rig 0.46"), "{err}");
    }
}
