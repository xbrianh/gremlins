use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use indexmap::IndexMap;
use rig_core::driver::DynModel;
use rig_core::http_client::DynHttpClient;
use rig_core::operation::Completion;
use rig_core::providers::openai::wire::Dialect;
use rig_core::providers::openai::{OpenAI, OpenAIConfig};

use super::agent::agent_loop::{run_agent_loop, LoopOpts, RunContext};
use super::backend::{ClientError, RunParams};
use super::cancel::{CancelToken, ErrorClassifier};
use super::cancels::CancelsMap;
use super::interactive::InteractiveSession;
use super::params::{self, ResolvedParams};
use super::protocol::CompletedRun;
use crate::model_uri::provider_and_model;

/// Shared state for OpenAI-protocol backends.
///
/// Every field that was duplicated between `OpenAiBackend` and
/// `OpenRouterBackend` lives here.  The two backends differ only in their
/// error classifier and provider name, which are passed as parameters to
/// [`run_openai_compat`] and [`reap_openai_compat`].
pub(crate) struct OpenAiRunState {
    pub(crate) client: OpenAI,
    pub(crate) model: String,
    pub(crate) tool_filter: Option<Vec<String>>,
    pub(crate) resolved: ResolvedParams,
    pub(crate) cancels: CancelsMap,
    pub(crate) next_id: AtomicU64,
    pub(crate) log_label: String,
}

impl OpenAiRunState {
    pub(crate) fn new(
        client: OpenAI,
        model: String,
        tool_filter: Option<Vec<String>>,
        resolved: ResolvedParams,
        log_label: String,
    ) -> Self {
        Self {
            client,
            model,
            tool_filter,
            resolved,
            cancels: CancelsMap::default(),
            next_id: AtomicU64::new(1),
            log_label,
        }
    }

    pub(crate) fn extra_params(&self) -> Option<serde_json::Value> {
        self.resolved.additional_value()
    }

    pub(crate) fn effective_model(&self, override_model: Option<&str>) -> String {
        match override_model {
            Some(m) if !m.is_empty() => m.to_string(),
            _ => self.model.clone(),
        }
    }
}

// ── run_openai_compat ────────────────────────────────────────────────────

/// Execute a full run through an OpenAI-compatible backend.
///
/// This is the single retry-loop + cancel-token implementation shared by
/// [`OpenAiBackend`] and [`OpenRouterBackend`].  The two differ only in
/// `classify_error` (the per-attempt error classifier passed through to
/// [`run_with_agent_loop`]) and `provider_name` (the fallback request provider).
pub(crate) async fn run_openai_compat(
    state: &OpenAiRunState,
    params: RunParams,
    interactive: InteractiveSession,
    classify_error: Option<ErrorClassifier>,
    provider_name: &str,
) -> Result<CompletedRun, ClientError> {
    let ctx = RunContext::from_params(params.clone());

    // Use the supervisor's cancel token when available; otherwise create one.
    let cancel = params.cancel_token.clone().unwrap_or_else(CancelToken::new);

    let gremlin_id = params.gremlin_id.clone().unwrap_or_default();
    let id = state.next_id.fetch_add(1, Ordering::Relaxed);
    state.cancels.insert(&gremlin_id, id, cancel.clone())?;

    let model_name = state.effective_model(params.model.as_deref());
    let result = run_with_agent_loop(
        &state.client,
        provider_name,
        &model_name,
        &params.prompt,
        &ctx,
        cancel,
        state.extra_params(),
        state.tool_filter.as_deref(),
        classify_error,
        state.resolved.temperature,
        state.resolved.max_tokens,
        interactive,
    )
    .await;

    state.cancels.remove(&gremlin_id, id);
    result
}

/// Cancel every in-flight token for `gremlin_id`.
pub(crate) fn reap_openai_compat(state: &OpenAiRunState, gremlin_id: &str) {
    state
        .cancels
        .reap_all(gremlin_id, &state.log_label, &state.model);
}

// ── HTTP client pool + builder ──────────────────────────────────────────

fn http_client_pool() -> &'static Mutex<HashMap<(String, String), DynHttpClient>> {
    static POOL: OnceLock<Mutex<HashMap<(String, String), DynHttpClient>>> = OnceLock::new();
    POOL.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Return the last `n` characters of `s`, or the whole string if it's shorter.
///
/// This is character-aware: it will never split a multi-byte UTF-8 sequence.
fn last_n_chars(s: &str, n: usize) -> &str {
    let char_count = s.chars().count();
    if char_count <= n {
        s
    } else {
        let skip = char_count - n;
        s.char_indices()
            .nth(skip)
            .map(|(idx, _)| &s[idx..])
            .unwrap_or(s)
    }
}

/// Build the rig OpenAI-compatible client shared by openai, xai and openrouter.
///
/// HTTP clients are pooled by `(base_url, api_key)` so that every backend
/// targeting the same provider endpoint shares one connection pool.  The pool
/// lock is held across construction so that concurrent callers cannot race to
/// build duplicate clients.
pub(crate) fn build_openai_client(
    api_key: &str,
    base_url: &str,
    dialect: &Dialect,
) -> Result<OpenAI, String> {
    let cache_key = (base_url.to_string(), api_key.to_string());

    let http_client = {
        let mut pool = http_client_pool()
            .lock()
            .expect("http client pool poisoned");
        if let Some(client) = pool.get(&cache_key) {
            log::debug!(
                "HTTP client cache hit for {base_url} (key ...{})",
                last_n_chars(api_key, 4)
            );
            client.clone()
        } else {
            log::info!("Creating new HTTP client for provider at {base_url}");
            let client = DynHttpClient::new(rig_reqwest::ReqwestClient::default());
            pool.insert(cache_key, client.clone());
            client
        }
    };

    Ok(OpenAIConfig::with_key(dialect, api_key)
        .with_base_url(base_url)
        .connect(http_client))
}

#[cfg(test)]
pub(crate) fn with_test_http_client<T>(
    api_key: &str,
    base_url: &str,
    http: DynHttpClient,
    build: impl FnOnce() -> T,
) -> T {
    struct Remove((String, String));
    impl Drop for Remove {
        fn drop(&mut self) {
            http_client_pool().lock().unwrap().remove(&self.0);
        }
    }
    let key = (base_url.to_owned(), api_key.to_owned());
    assert!(http_client_pool()
        .lock()
        .unwrap()
        .insert(key.clone(), http)
        .is_none());
    let _remove = Remove(key);
    build()
}

// ── shared helpers ───────────────────────────────────────────────────────

/// Resolve raw client params for an OpenAI-protocol backend.
///
/// `temperature` and `max_tokens` are typed top-level fields, and
/// `parallel_tool_calls` is a typed bool defaulted to `true`. Every other key,
/// including `reasoning`, passes through JSON-coerced.
pub(crate) fn resolve_openai_protocol(
    provider: &str,
    raw: &IndexMap<String, String>,
) -> Result<ResolvedParams, String> {
    let mut additional = serde_json::Map::new();
    // Default: parallel tool calls enabled.
    additional.insert(
        "parallel_tool_calls".to_string(),
        serde_json::Value::Bool(true),
    );

    let mut temperature = None;
    let mut max_tokens = None;

    for (k, v) in raw {
        match k.as_str() {
            "temperature" => temperature = Some(params::parse_f64(provider, k, v)?),
            "max_tokens" => max_tokens = Some(params::parse_u64(provider, k, v)?),
            "parallel_tool_calls" => {
                let b = params::parse_bool(provider, k, v)?;
                additional.insert(k.clone(), serde_json::Value::Bool(b));
            }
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

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_with_agent_loop(
    client: &OpenAI,
    provider_name: &str,
    model_name: &str,
    prompt: &str,
    ctx: &RunContext,
    cancel: Arc<CancelToken>,
    extra: Option<serde_json::Value>,
    tool_filter: Option<&[String]>,
    classify_error: Option<ErrorClassifier>,
    temperature: Option<f64>,
    max_tokens: Option<u64>,
    interactive: InteractiveSession,
) -> Result<CompletedRun, ClientError> {
    let model = client.completion(model_name).erase();
    let mut ctx = ctx.clone();
    ctx.params.model = Some(model_name.to_string());

    run_agent_loop(
        model,
        prompt,
        ctx,
        cancel,
        LoopOpts {
            provider: provider_name,
            extra,
            tool_filter,
            tool_mode: crate::clients::tools::tool_specs::ToolMode::Full,
            classify_error,
            temperature,
            max_tokens,
            preserve_reasoning_in_history: false,
            preamble: None,
            single_turn: false,
            compaction: false,
        },
        interactive,
    )
    .await
}

/// Build a [`DynModel<Completion>`] for `spec` when it names this provider.
///
/// This is the single implementation shared by every OpenAI-protocol backend;
/// the generated `Backend::make_model` impls just delegate here with their
/// provider name.
pub(crate) fn make_model(
    state: &OpenAiRunState,
    provider: &str,
    spec: &str,
) -> Option<DynModel<Completion>> {
    let (parsed_provider, model) = provider_and_model(spec)?;
    if parsed_provider == provider {
        Some(state.client.completion(&model).erase())
    } else {
        None
    }
}

#[cfg(test)]
#[path = "openai_protocol_route_tests.rs"]
mod route_tests;
#[cfg(test)]
pub(crate) use route_tests::assert_registered_cache_key_routes;

// ── tests ────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    fn resolve(raw: &[(&str, &str)]) -> ResolvedParams {
        let map: IndexMap<String, String> = raw
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        resolve_openai_protocol("openai", &map).unwrap()
    }

    #[test]
    fn empty_model_params() {
        for provider in ["openai", "azure-openai", "openrouter", "xai"] {
            let resolved = resolve_openai_protocol(provider, &IndexMap::new()).unwrap();
            assert!(!resolved.additional.contains_key("reasoning"));
        }
    }

    #[test]
    fn model_spec_reasoning_passthrough() {
        let cases = [
            (
                r#"reasoning={"effort":"high"}"#,
                serde_json::json!({
                    "reasoning": {"effort": "high"},
                    "parallel_tool_calls": true,
                }),
            ),
            (
                r#"reasoning={"effort":"high","summary":"auto","exclude":true},parallel_tool_calls=false"#,
                serde_json::json!({
                    "reasoning": {"effort": "high", "summary": "auto", "exclude": true},
                    "parallel_tool_calls": false,
                }),
            ),
            (
                "reasoning=high",
                serde_json::json!({"reasoning": "high", "parallel_tool_calls": true}),
            ),
        ];
        for provider in ["openai", "azure-openai", "openrouter", "xai"] {
            for (query, expected) in &cases {
                let spec =
                    crate::model_uri::ModelURI::parse(&format!("{provider}/test-model?{query}"))
                        .unwrap();
                let resolved = resolve_openai_protocol(provider, spec.extra_params()).unwrap();
                assert_eq!(resolved.additional_value().unwrap(), *expected);
            }
        }
    }

    #[test]
    fn client_passthrough() {
        let r = resolve(&[("thinking", "deepseek"), ("foo", "bar")]);
        let additional = r.additional_value().unwrap();
        assert_eq!(additional["thinking"], "deepseek");
        assert_eq!(additional["foo"], "bar");
        assert!(additional.get("reasoning").is_none());
    }

    #[test]
    fn typed_fields_not_in_passthrough() {
        let r = resolve(&[
            ("temperature", "0.7"),
            ("max_tokens", "4096"),
            ("top_p", "0.95"),
            ("stream", "true"),
            ("stop", "[\"END\"]"),
        ]);
        assert_eq!(r.temperature, Some(0.7));
        assert_eq!(r.max_tokens, Some(4096));
        let additional = r.additional_value().unwrap();
        assert!(additional.get("temperature").is_none());
        assert!(additional.get("max_tokens").is_none());
        assert_eq!(additional["top_p"], serde_json::json!(0.95));
        assert_eq!(additional["stream"], serde_json::json!(true));
        assert_eq!(additional["stop"], serde_json::json!(["END"]));
    }

    #[test]
    fn parallel_tool_calls_override_and_malformed() {
        let r = resolve(&[("parallel_tool_calls", "false")]);
        assert_eq!(r.additional_value().unwrap()["parallel_tool_calls"], false);

        let map: IndexMap<String, String> =
            [("parallel_tool_calls".to_string(), "notabool".to_string())]
                .into_iter()
                .collect();
        let err = resolve_openai_protocol("openai", &map).unwrap_err();
        assert!(err.contains("parallel_tool_calls"), "{err}");
        assert!(err.contains("notabool"), "{err}");
    }

    #[test]
    fn malformed_temperature_and_max_tokens_fail() {
        let map: IndexMap<String, String> = [("temperature".to_string(), "hot".to_string())]
            .into_iter()
            .collect();
        let err = resolve_openai_protocol("openai", &map).unwrap_err();
        assert!(err.contains("temperature"), "{err}");

        let map: IndexMap<String, String> = [("max_tokens".to_string(), "lots".to_string())]
            .into_iter()
            .collect();
        let err = resolve_openai_protocol("openai", &map).unwrap_err();
        assert!(err.contains("max_tokens"), "{err}");
    }

    #[test]
    fn reap_all_cancels_only_own_tokens() {
        let client = OpenAI::new("sk-test");
        let backlog = CancelsMap::default();
        let a = CancelToken::new();
        let b = CancelToken::new();
        let sibling = CancelToken::new();
        backlog.insert("gr-test", 1, a.clone()).unwrap();
        backlog.insert("gr-test", 2, b.clone()).unwrap();
        backlog.insert("gr-sibling", 3, sibling.clone()).unwrap();

        let mut state = OpenAiRunState::new(
            client,
            "gpt-4o".into(),
            None,
            ResolvedParams::default(),
            "test".into(),
        );
        state.cancels = backlog;
        reap_openai_compat(&state, "gr-test");
        assert!(a.is_cancelled());
        assert!(b.is_cancelled());
        assert!(!sibling.is_cancelled());
    }

    #[test]
    fn make_model_guards_provider_name() {
        let client = OpenAI::new("sk-test");
        let state = OpenAiRunState::new(
            client,
            "gpt-4o".into(),
            None,
            ResolvedParams::default(),
            "test".into(),
        );
        // Matching provider.
        assert!(make_model(&state, "openai", "openai/gpt-4o").is_some());
        // Wrong provider.
        assert!(make_model(&state, "openai", "xai/grok-4").is_none());
        // Malformed spec.
        assert!(make_model(&state, "openai", "").is_none());
        assert!(make_model(&state, "openai", "garbage").is_none());
    }
}
