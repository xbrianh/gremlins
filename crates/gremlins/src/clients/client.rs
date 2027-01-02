//! Client specifiers and lazy backend construction.
//!
//! The model specifier grammar lives in [`crate::model_uri::ModelURI`].
//! This module owns the providers the harness can construct ([`is_known_provider`]) and
//! [`Client`], which turns a [`ModelURI`] into a live [`Backend`] on first use.
//!
//! Backends are built lazily and memoised behind [`Client::get_or_build_backend`]
//! so that parsing a definition never requires credentials: whichever process
//! eventually runs a stage is the one that pays for resolving the API key.

use crate::model_uri::ModelURI;

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use indexmap::IndexMap;

use crate::clients::backend::{Backend, ClientError, RunParams};
use crate::clients::backends;
use crate::clients::protocol::CompletedRun;
use crate::clients::InteractiveSession;
use crate::events::CorrId;

use super::agent::agent_loop::{run_agent_loop, LoopOpts, RunContext};
use super::cancel::CancelToken;
use super::config::{with_providers_revision, ProvidersRevision};
use super::conversation::Conversation;

/// The seven tools every native agent may call.
///
/// The allowlist is deliberately fixed per-client rather than configurable:
/// the harness's safety story is that a native agent can edit the worktree and
/// run commands, and nothing else.
pub fn default_native_block() -> HashMap<String, Vec<String>> {
    HashMap::from([(
        "allowed_tools".to_string(),
        vec![
            "Bash".to_string(),
            "Edit".to_string(),
            "Read".to_string(),
            "Write".to_string(),
            "Grep".to_string(),
            "Glob".to_string(),
            "Landscape".to_string(),
        ],
    )])
}

/// True when `provider` names a provider in the registry.
///
/// Callers use this to reject a bad spec early, before any work is queued.
pub fn is_known_provider(provider: &str) -> bool {
    super::provider_names().any(|name| name == provider)
}

type BackendPool = HashMap<String, HashMap<ProvidersRevision, Arc<dyn Backend>>>;

fn backend_pool() -> &'static Mutex<BackendPool> {
    static POOL: OnceLock<Mutex<BackendPool>> = OnceLock::new();
    POOL.get_or_init(|| Mutex::new(HashMap::new()))
}

#[cfg(test)]
pub(crate) fn install_test_backend(spec: &str, backend: Arc<dyn Backend>) {
    with_providers_revision(|revision| {
        backend_pool()
            .lock()
            .expect("backend pool poisoned")
            .entry(spec.to_owned())
            .or_default()
            .insert(revision, backend);
        Ok(())
    })
    .expect("failed to read providers revision");
}

/// A resolved model reference plus the harness-side runtime handle.
///
/// Clients with the same [`ModelURI`] share a [`Backend`] for each revision
/// of `providers.yaml`. [`Display`](Client::fmt) renders through the URI, so
/// stub and canonical spellings of the same model share the same spec key.
#[derive(Clone)]
pub struct Client {
    uri: ModelURI,
    native_block: HashMap<String, Vec<String>>,
}

impl Client {
    /// Direct constructor. Validates the reference shape through
    /// [`ModelURI::from_parts`] and the provider name through
    /// [`is_known_provider`]. `native_block` is the default allowlist.
    ///
    /// Prefer [`Client::parse`] when the spec came from user input; this
    /// constructor exists for callers that already hold the parts.
    pub fn new(
        provider: String,
        model: String,
        extra_params: IndexMap<String, String>,
    ) -> Result<Self, String> {
        Self::from_uri(ModelURI::from_parts(provider, model, extra_params)?)
    }

    /// Wrap an already-parsed [`ModelURI`], validating its provider name.
    pub fn from_uri(uri: ModelURI) -> Result<Self, String> {
        if !is_known_provider(uri.provider()) {
            return Err(format!("unknown provider '{}'", uri.provider()));
        }
        Ok(Client {
            uri,
            native_block: default_native_block(),
        })
    }

    /// Parse a model spec in either the `model://provider/model[?params]`
    /// canonical form or the `provider/model[?params]` stub form.
    pub fn parse(spec: &str) -> Result<Self, String> {
        Self::from_uri(ModelURI::parse(spec)?)
    }

    /// Replace only the request model, retaining the selected provider and options.
    pub(crate) fn with_request_model(&self, model: Option<&str>) -> Result<Self, String> {
        match model.filter(|model| !model.is_empty()) {
            Some(model) => Self::new(
                self.provider().to_string(),
                model.to_string(),
                self.extra_params().clone(),
            ),
            None => Ok(self.clone()),
        }
    }

    /// Run one task through this client's backend, building it if needed.
    /// Use [`InteractiveSession::unattached`] when no operator controls the run.
    pub async fn run(
        &self,
        mut params: RunParams,
        interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        let client = self
            .with_request_model(params.model.as_deref())
            .map_err(|message| ClientError::Runtime { message })?;
        params.model = Some(client.model().to_string());
        params.event_model = Some(client.to_string());
        let backend = client
            .get_or_build_backend()
            .map_err(|message| ClientError::Runtime { message })?;
        backend.run(params, interactive).await
    }

    /// Return the pooled backend for this spec and the current revision of
    /// `providers.yaml`, constructing it on first use.
    ///
    /// The pool lock is never held across an `.await`. Configuration read and
    /// build errors surface as [`ClientError::Runtime`] at the [`Client::run`]
    /// boundary.
    pub fn get_or_build_backend(&self) -> Result<Arc<dyn Backend>, String> {
        let spec = self.to_string();
        with_providers_revision(|revision| {
            let mut pool = backend_pool().lock().expect("backend pool poisoned");
            let backends = pool.entry(spec.clone()).or_default();
            if let Some(backend) = backends.get(&revision) {
                log::debug!("Backend cache hit for spec {spec}");
                return Ok(backend.clone());
            }

            // Build under the lock so concurrent callers cannot duplicate a backend.
            let backend = self.build_backend()?;

            let base_url = match self.uri.provider() {
                "openai" => "https://api.openai.com/v1",
                "xai" => "https://api.x.ai/v1",
                "openrouter" => "https://openrouter.ai/api/v1",
                _ => "(unknown)",
            };
            log::info!(
                "Built new backend: provider={}, model={}, base_url={base_url}",
                self.uri.provider(),
                self.uri.model(),
            );

            backends.insert(revision, backend.clone());
            Ok(backend)
        })
    }

    /// Construct the backend this client's spec names, without memoising it.
    ///
    /// Looks up the provider name in [`backends::registry`] and delegates to
    /// the registered `build` function.  An unknown provider is caught by
    /// [`Client::from_uri`] long before this runs, so the fallthrough arm is a
    /// guard against a future constructor that forgets to validate.
    fn build_backend(&self) -> Result<Arc<dyn Backend>, String> {
        for entry in backends::registry() {
            if entry.name == self.uri.provider() {
                return (entry.build)(
                    self.uri.model(),
                    &self.native_block,
                    self.uri.extra_params(),
                );
            }
        }
        Err(format!("unknown provider '{}'", self.uri.provider()))
    }

    /// Cancel this gremlin's in-flight processes across every pooled revision
    /// of this spec. A task may still be using an older backend.
    pub fn reap_all(&self, gremlin_id: &str) {
        log::debug!(
            "Client::reap_all: gremlin_id={gremlin_id}, provider={}, model={}",
            self.uri.provider(),
            self.uri.model(),
        );
        let spec = self.to_string();
        let pool = backend_pool().lock().expect("backend pool poisoned");
        if let Some(backends) = pool.get(&spec) {
            for backend in backends.values() {
                backend.reap_all(gremlin_id);
            }
        }
    }

    /// The model half of the spec, after any parameter suffix was stripped.
    pub fn model(&self) -> &str {
        self.uri.model()
    }

    /// The provider half of the spec.
    pub fn provider(&self) -> &str {
        self.uri.provider()
    }

    /// The trailing `key=value` parameters, in spec order.
    pub fn extra_params(&self) -> &IndexMap<String, String> {
        self.uri.extra_params()
    }
}

impl std::fmt::Display for Client {
    /// Renders through [`ModelURI`], so `to_string().parse()` round-trips and
    /// stub/canonical inputs share a single backend-pool key.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.uri)
    }
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("uri", &self.uri)
            .field("native_block", &self.native_block)
            .finish_non_exhaustive()
    }
}

impl PartialEq for Client {
    /// Two clients are the same when they would build the same backend.
    ///
    /// `native_block` is excluded: it is always the default allowlist.
    fn eq(&self, other: &Self) -> bool {
        self.uri == other.uri
    }
}

impl Eq for Client {}

/// Validate a concrete `provider/model[?k=v]` string for use as a
/// `task-models` entry.
///
/// This is the cheap, settings-free check run at definition load. It parses
/// the spec with [`ModelURI::parse`] and rejects any provider absent from
/// [`backends::registry`]. It deliberately performs no
/// backend or credential resolution so loading a definition stays lazy.
pub(crate) fn validate_task_model_spec(spec: &str) -> Result<ModelURI, String> {
    let uri = ModelURI::parse(spec)?;
    if !is_known_provider(uri.provider()) {
        return Err(format!(
            "task-model spec {spec:?} names unknown provider '{}'",
            uri.provider()
        ));
    }
    Ok(uri)
}

/// Provider-agnostic model resolver for `task-models` entries.
///
/// Parses `spec` with [`Client`], builds or looks up the provider's backend in
/// the shared lazy pool, and delegates to [`Backend::make_model`] and
/// [`Backend::resolved_params`]. The returned [`TaskModel`] carries the target
/// provider's own request options, so a cross-provider override never inherits
/// the parent model's `temperature`/`max_tokens`/`extra`. Every failure —
/// malformed spec, unknown provider, and backend-build failure — is
/// returned as an `Err` with a reason instead of a silent fallback.
pub(crate) async fn resolve_model(spec: &str) -> Result<super::agent::task::TaskModel, String> {
    let uri = validate_task_model_spec(spec)?;
    let client = Client::from_uri(uri)?;
    let backend = client.get_or_build_backend()?;
    let model = backend
        .select_task_model(spec)
        .await
        .map_err(|e| {
            format!(
                "backend for provider '{}' failed to build {spec:?}: {e}",
                client.provider()
            )
        })?
        .ok_or_else(|| {
            format!(
                "backend for provider '{}' could not build a model for {spec:?}",
                client.provider()
            )
        })?;
    let resolved = backend.resolved_params().ok_or_else(|| {
        format!(
            "backend for provider '{}' could not resolve request options for {spec:?}",
            client.provider()
        )
    })?;
    // The Responses backends (Azure OpenAI, Anthropic) replay structured
    // reasoning items in history; Chat Completions backends do not. Carry that
    // preference on the selected TaskModel so a cross-provider task override
    // does not inherit the parent's opposite setting.
    let super::backend::TaskModelSelection {
        model,
        preserve_reasoning,
    } = model;
    Ok(super::agent::task::TaskModel {
        model,
        event_model: Some(client.to_string()),
        backend: Some(backend),
        temperature: resolved.temperature,
        max_tokens: resolved.max_tokens,
        extra: resolved.additional_value(),
        preserve_reasoning: Some(preserve_reasoning),
    })
}

#[derive(Debug)]
pub(crate) struct NakedResponse {
    pub text: String,
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    finish_reason: Option<rig_core::completion::FinishReason>,
}

impl NakedResponse {
    pub(crate) fn is_truncated(&self) -> bool {
        matches!(
            self.finish_reason,
            Some(rig_core::completion::FinishReason::Length)
        )
    }
}

/// A single-turn completion with no tools.
///
/// The caller supplies the history, the next user message, and an optional
/// system prompt, and chooses whether to label usage as compaction. The model
/// spec sets the output-token ceiling. The agent loop supplies its usual
/// retry, backoff, timeout, and cancellation behavior.
pub(crate) async fn run_naked(
    spec: &str,
    messages: Vec<rig_core::completion::Message>,
    prompt: &str,
    preamble: Option<String>,
    compaction: bool,
    corr_id: &CorrId,
    limits: &crate::config::RunLimits,
) -> Result<NakedResponse, ClientError> {
    let task_model = resolve_model(spec)
        .await
        .map_err(|e| ClientError::Runtime { message: e })?;

    let cancel = CancelToken::new(); // inert — single turn, no interactive

    let mut params = RunParams::empty(corr_id.clone());
    params.model = Some(spec.to_string());

    let mut conv: Box<dyn Conversation> =
        Box::new(super::naked_conversation::NakedConversation::with_history(
            prompt,
            messages,
            limits.clone(),
        ));
    conv.set_preserve_reasoning(task_model.preserve_reasoning.unwrap_or(false));

    let ctx = RunContext {
        params,
        idle_timeout: crate::config::stream_idle_timeout(),
        expected_artifact_paths: vec![],
        reminder_budget: 0,
        completion_nudge_budget: 0,
        prepopulated_conversation: conv,
    };

    let opts = LoopOpts {
        provider: "",
        extra: task_model.extra,
        tool_filter: Some(&[]),
        tool_mode: crate::clients::tools::ToolMode::NoTools,
        classify_error: None,
        temperature: task_model.temperature,
        max_tokens: task_model.max_tokens,
        preserve_reasoning_in_history: task_model.preserve_reasoning.unwrap_or(false),
        preamble,
        single_turn: true,
        compaction,
    };

    let completed = run_agent_loop(
        task_model.model,
        prompt,
        ctx,
        cancel,
        opts,
        InteractiveSession::unattached(),
    )
    .await?;

    Ok(NakedResponse {
        text: completed.text_result.unwrap_or_default(),
        finish_reason: completed.finish_reason,
        input_tokens: completed.token_usage.as_ref().and_then(|u| u.prompt_tokens),
        output_tokens: completed
            .token_usage
            .as_ref()
            .and_then(|u| u.completion_tokens),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_provider_rejected() {
        assert!(Client::new("fake".into(), "m".into(), IndexMap::new()).is_err());
        assert!(Client::parse("fake/m").is_err());
        assert!(Client::from_uri(ModelURI::parse("fake/m").unwrap()).is_err());
    }

    #[tokio::test]
    async fn resolve_model_returns_err_for_malformed_specs() {
        for spec in ["no-slash", "/model", "openai/", "model://openai"] {
            assert!(
                resolve_model(spec).await.is_err(),
                "malformed spec {spec:?} must not resolve"
            );
        }
    }

    #[tokio::test]
    async fn resolve_model_returns_err_for_unknown_provider() {
        assert!(resolve_model("fake/model").await.is_err());
    }

    #[test]
    fn validate_task_model_spec_rejects_malformed_and_unknown() {
        assert!(validate_task_model_spec("no-slash").is_err());
        assert!(validate_task_model_spec("fake/model").is_err());
    }

    #[test]
    fn validate_task_model_spec_accepts_registered_providers() {
        for spec in [
            "openai/gpt-4o",
            "model://anthropic/claude-sonnet-4-20250514",
            "model://foundry/some-deployment",
            "openrouter/deepseek/deepseek-v4-pro?reasoning=high",
        ] {
            let uri = validate_task_model_spec(spec).unwrap();
            assert_eq!(uri, ModelURI::parse(spec).unwrap(), "{spec:?}");
        }
    }

    #[test]
    fn client_new_revalidates_shape_invariants() {
        assert!(Client::new("openai".into(), String::new(), IndexMap::new()).is_err());
        assert!(Client::new("openai".into(), "gpt?x=1".into(), IndexMap::new()).is_err());
        assert!(Client::new(String::new(), "gpt".into(), IndexMap::new()).is_err());
        assert!(Client::new("openai/x".into(), "gpt".into(), IndexMap::new()).is_err());

        let err = Client::new(
            "openai".into(),
            "gpt-4o".into(),
            IndexMap::from([("bad-key".to_string(), "1".to_string())]),
        )
        .unwrap_err();
        assert!(err.contains("invalid client params"), "{err:?}");

        // `profile` is rejected by `ModelURI::from_parts` before
        // `Client::new` ever runs the provider allowlist check.
        let err = Client::new("profile".into(), "foo".into(), IndexMap::new()).unwrap_err();
        assert!(err.contains("reserved profile-reference prefix"), "{err:?}");
    }

    #[test]
    fn client_display_and_equality() {
        let a = Client::parse("xai/grok-4?reasoning=low").unwrap();
        assert_eq!(a.to_string(), "model://xai/grok-4?reasoning=low");
        assert_eq!(a.provider(), "xai");
        assert_eq!(a.model(), "grok-4");
        assert_eq!(a.extra_params().get("reasoning").unwrap(), "low");

        let b = Client::parse("model://xai/grok-4?reasoning=low").unwrap();
        assert_eq!(a, b);
        assert_eq!(a.to_string(), b.to_string());

        let c = Client::parse("xai/grok-5?reasoning=low").unwrap();
        assert_ne!(a, c);

        let plain = Client::parse("openai/gpt-4o-mini").unwrap();
        assert_eq!(plain.to_string(), "model://openai/gpt-4o-mini");
        assert_eq!(plain.provider(), "openai");
        assert_eq!(plain.model(), "gpt-4o-mini");
        assert!(plain.extra_params().is_empty());
    }

    #[test]
    fn selects_and_reaps_backends_across_provider_revisions() {
        use crate::test_support::Sandbox;

        #[derive(Default)]
        struct RecordingBackend {
            reaped: Mutex<Vec<String>>,
        }

        #[async_trait::async_trait]
        impl Backend for RecordingBackend {
            fn model(&self) -> &str {
                "pool-rotation"
            }

            async fn run(
                &self,
                _: RunParams,
                _: InteractiveSession,
            ) -> Result<CompletedRun, ClientError> {
                unreachable!("backend selection does not run a task")
            }

            fn reap_all(&self, gremlin_id: &str) {
                self.reaped.lock().unwrap().push(gremlin_id.to_owned());
            }
        }

        const ORIGINAL: &str = "openai:\n  api-key: before\n";
        let sandbox = Sandbox::with_providers(ORIGINAL);
        let client = Client::parse("openai/pool-rotation").unwrap();
        let spec = client.to_string();
        let first = Arc::new(RecordingBackend::default());
        let second = Arc::new(RecordingBackend::default());
        let first_backend: Arc<dyn Backend> = first.clone();
        let second_backend: Arc<dyn Backend> = second.clone();

        install_test_backend(&spec, first_backend.clone());
        let assert_selected = |expected: &Arc<dyn Backend>| {
            assert!(Arc::ptr_eq(
                expected,
                &client.get_or_build_backend().unwrap()
            ));
        };
        assert_selected(&first_backend);
        assert_selected(&first_backend);

        let path = sandbox.join("config/providers.yaml");
        std::fs::write(&path, "openai:\n  api-key: after\n").unwrap();
        install_test_backend(&spec, second_backend.clone());
        assert_selected(&second_backend);

        std::fs::write(&path, ORIGINAL).unwrap();
        assert_selected(&first_backend);

        client.reap_all("rotation-run");
        assert_eq!(*first.reaped.lock().unwrap(), ["rotation-run"]);
        assert_eq!(*second.reaped.lock().unwrap(), ["rotation-run"]);
    }

    #[test]
    fn backend_is_built_once_under_concurrency() {
        let mut env = crate::test_support::EnvGuard::lock();
        env.set("OPENAI_API_KEY", "test-pool-key");
        // Every racer must receive the same lazily constructed backend.
        let client = std::sync::Arc::new(Client::parse("openai/pool-concurrency").unwrap());
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let client = std::sync::Arc::clone(&client);
                std::thread::spawn(move || client.get_or_build_backend().unwrap())
            })
            .collect();
        let backends: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        for backend in &backends[1..] {
            assert!(std::sync::Arc::ptr_eq(&backends[0], backend));
        }
    }
}
