//! Shared resolved request inputs and signed-compaction replay helpers.
//!
//! Compaction orchestration state lives in
//! [`crate::conversation::compaction::CompactionState`].
//! Local-compaction helpers live in [`crate::conversation::compaction`].

use crate::events::EventRoute;
use rig_core::completion::message::{Api, Origin};
use rig_core::completion::{CompletionRequest, Message, ToolDefinition};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Ephemeral request ownership; never persisted in provider request context.
#[derive(Clone, Debug)]
pub(crate) struct UsageAttribution {
    pub route: EventRoute,
    pub agent_id: String,
}

/// The resolved inputs shared by normal completion and server compaction.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ResolvedRequestContext {
    pub(crate) provider: String,
    #[serde(skip)]
    pub(crate) usage_attribution: Option<UsageAttribution>,
    #[serde(default)]
    pub(crate) prompt_cache_key: Option<String>,
    pub(crate) model: String,
    pub(crate) system: Option<String>,
    pub(crate) tools: Vec<ToolDefinition>,
    pub(crate) extra: Option<Value>,
    pub(crate) temperature: Option<f64>,
    pub(crate) max_tokens: Option<u64>,
}

impl ResolvedRequestContext {
    pub(crate) fn request(&self, messages: Vec<Message>) -> CompletionRequest {
        let mut request = CompletionRequest::from(messages).tools(self.tools.clone());
        if let Some(system) = &self.system {
            request = request.preamble(system.clone());
        }
        if let Some(extra) = &self.extra {
            request = request.additional_params(extra.clone());
        }
        if let Some(temperature) = self.temperature {
            request = request.temperature(temperature);
        }
        if let Some(max_tokens) = self.max_tokens {
            request = request.max_tokens(max_tokens);
        }
        request.options.cache_key = self.prompt_cache_key.clone();
        request
    }

    pub(crate) fn resolve_prompt_cache_key(&mut self, conversation_key: &str) {
        self.prompt_cache_key = if matches!(self.provider.as_str(), "chatgpt" | "openai" | "xai") {
            if let Some(extra) = self.extra.as_mut().and_then(Value::as_object_mut) {
                if extra
                    .get("prompt_cache_key")
                    .is_some_and(|key| !key.is_string())
                {
                    extra.remove("prompt_cache_key");
                }
            }
            self.extra
                .as_ref()
                .and_then(|extra| extra.get("prompt_cache_key"))
                .and_then(Value::as_str)
                .or_else(|| (!conversation_key.is_empty()).then_some(conversation_key))
                .map(str::to_owned)
        } else {
            None
        };
    }
}

use crate::clients::protocol::CompactionBlock;

/// The Anthropic wire's replay identity, as
/// [`ReplayTarget::api`](rig_core::completion::ReplayTarget::api) and
/// [`provider`](rig_core::completion::ReplayTarget::provider) report it.
const ANTHROPIC_API: Api = Api::from_static("anthropic.messages");
const ANTHROPIC_PROVIDER: &str = "anthropic";

/// Wrap a [`CompactionBlock`] as an assistant [`Message`] suitable for
/// inclusion in the message history.
///
/// The block is stored as an assistant message whose `Text` content carries
/// the full compaction block as its native provider item, so rig's Anthropic
/// wire code resends the raw `type: "compaction"` content block during
/// serialization. The `text` field holds the unmodified signed content for
/// signature preservation.
///
/// # Why the origin matters
///
/// In rig-core 0.46 a native item is only replayed when the turn it sits on
/// [`Origin`]s to the model the request addresses: `adapt` strips provider
/// items from a turn whose origin is absent or names another model. A native
/// item on an origin-less turn is therefore dropped silently — the compaction
/// block would never reach the wire, and the model would receive a summary it
/// never signed. `model` is the model the backend is configured for, which is
/// the one both the compaction call and every subsequent turn address.
///
/// The `Text` block, not [`Opaque`](rig_core::completion::message::Opaque),
/// carries the item on purpose: when the origin stops matching — the model was
/// switched under a resumed transcript — a `Text` block degrades to its
/// canonical text, so the summary survives as ordinary assistant text. An
/// `Opaque` block would instead delete the whole message, losing the summary.
pub(crate) fn compaction_block_as_message(block: &CompactionBlock, model: &str) -> Message {
    use rig_core::completion::message::{AssistantContent, AssistantMessage, Text};

    // Build the full Anthropic wire content block. This is attached as the
    // Text block's native provider item so the Anthropic request encoder
    // resends it verbatim instead of the canonical text projection.
    let mut raw_block = serde_json::Map::new();
    raw_block.insert(
        "type".into(),
        serde_json::Value::String("compaction".into()),
    );
    raw_block.insert(
        "content".into(),
        serde_json::Value::String(block.content.clone()),
    );
    raw_block.insert(
        "signature".into(),
        serde_json::Value::String(block.signature.clone()),
    );
    if let Some(ref ec) = block.encrypted_content {
        raw_block.insert(
            "encrypted_content".into(),
            serde_json::Value::String(ec.clone()),
        );
    }
    if let Some(ref tc) = block.tool_changes {
        raw_block.insert(
            "tool_changes".into(),
            serde_json::to_value(tc).unwrap_or_default(),
        );
    }
    // cache_control enables prompt caching for the compaction block.
    let mut cache = serde_json::Map::new();
    cache.insert("type".into(), serde_json::Value::String("ephemeral".into()));
    raw_block.insert("cache_control".into(), serde_json::Value::Object(cache));

    // The text is the signed summary itself: it is what the turn falls back
    // to if the native item stops replaying.
    let text = Text::new(block.content.clone());
    let origin = Origin::new(ANTHROPIC_API, ANTHROPIC_PROVIDER, model);
    Message::Assistant(
        AssistantMessage::new(vec![
            AssistantContent::Text(text).with_native(serde_json::Value::Object(raw_block))
        ])
        .with_origin(origin),
    )
}

#[cfg(test)]
mod prompt_cache_tests {
    use super::*;
    use crate::clients::{backends, openai_protocol};
    use rig_core::operation::Completion;
    use rig_core::wire::{Body, Mode, Operation, Wire};
    use serde_json::json;

    fn context(provider: &str, extra: Option<Value>) -> ResolvedRequestContext {
        ResolvedRequestContext {
            provider: provider.into(),
            usage_attribution: None,
            prompt_cache_key: Some("stale-key".into()),
            model: "test-model".into(),
            system: Some("saved system".into()),
            tools: vec![ToolDefinition {
                name: rig_core::completion::message::ToolName::new("Lookup").unwrap(),
                description: "saved tool".into(),
                parameters: json!({"type": "object", "properties": {}}),
                annotations: Default::default(),
            }],
            extra,
            temperature: Some(0.25),
            max_tokens: Some(512),
        }
    }

    #[test]
    fn resolver_supports_exactly_chatgpt_openai_and_xai() {
        let mut supported = vec![];
        for entry in backends::registry().into_iter().filter(|e| e.name != "cmd") {
            let supports_cache = matches!(entry.name, "chatgpt" | "openai" | "xai");
            if supports_cache {
                supported.push(entry.name);
            }
            for (raw, conversation, expected) in [
                (None, "conversation-key", Some("conversation-key")),
                (None, "", None),
                (
                    Some(json!("explicit-key")),
                    "conversation-key",
                    Some("explicit-key"),
                ),
                (Some(json!("")), "conversation-key", Some("")),
                (
                    Some(json!(42)),
                    "conversation-key",
                    Some("conversation-key"),
                ),
                (Some(Value::Null), "", None),
            ] {
                let extra = raw.map(|key| json!({"prompt_cache_key": key, "other": true}));
                let mut context = context(entry.name, extra.clone());
                context.resolve_prompt_cache_key(conversation);
                assert_eq!(
                    context.prompt_cache_key.as_deref(),
                    if supports_cache { expected } else { None },
                    "provider={}, extra={extra:?}",
                    entry.name,
                );
                let mut expected_extra = extra;
                if supports_cache {
                    if let Some(extra) = expected_extra.as_mut().and_then(Value::as_object_mut) {
                        if extra
                            .get("prompt_cache_key")
                            .is_some_and(|key| !key.is_string())
                        {
                            extra.remove("prompt_cache_key");
                        }
                    }
                }
                assert_eq!(context.extra, expected_extra);
                assert_eq!(
                    context.request(vec![]).options.cache_key,
                    context.prompt_cache_key
                );
            }
        }
        supported.sort_unstable();
        assert_eq!(supported, ["chatgpt", "openai", "xai"]);
        for provider in ["", "unknown", "cmd"] {
            let mut context = context(provider, Some(json!({"prompt_cache_key": "explicit"})));
            context.resolve_prompt_cache_key("conversation-key");
            assert!(context.prompt_cache_key.is_none());
        }
    }

    #[test]
    fn malformed_raw_keys_are_removed_without_changing_unrelated_options() {
        for provider in ["chatgpt", "openai", "xai"] {
            for malformed in [json!(42), Value::Null, json!(false), json!([]), json!({})] {
                let mut context = context(
                    provider,
                    Some(json!({"prompt_cache_key": malformed, "parallel_tool_calls": false})),
                );
                context.resolve_prompt_cache_key("conversation-key");
                let request = context.request(vec![Message::user("next turn")]);
                assert_eq!(
                    request.options.cache_key.as_deref(),
                    Some("conversation-key")
                );
                assert_eq!(
                    request.additional_params,
                    Some(json!({"parallel_tool_calls": false}))
                );
                context.resolve_prompt_cache_key("conversation-key");
                assert_eq!(
                    context.request(vec![]).additional_params,
                    request.additional_params
                );
            }
        }
    }

    #[test]
    fn saved_context_rebuilds_cache_key_and_request_options() {
        for provider in ["chatgpt", "openai", "xai"] {
            for extra in [
                None,
                Some(json!({"prompt_cache_key": "explicit-key", "parallel_tool_calls": false})),
            ] {
                let mut original = context(provider, extra);
                original.resolve_prompt_cache_key("conversation-key");
                let saved = serde_json::to_vec(&original).unwrap();
                let restored: ResolvedRequestContext = serde_json::from_slice(&saved).unwrap();
                assert_eq!(
                    serde_json::to_value(&restored).unwrap(),
                    serde_json::to_value(&original).unwrap()
                );
                let messages = vec![
                    Message::user("retained history"),
                    Message::user("next prompt"),
                ];
                let request = restored.request(messages.clone());
                assert_eq!(request.options.cache_key, original.prompt_cache_key);
                assert_eq!(request.additional_params, original.extra);
                assert_eq!(
                    serde_json::to_value(&request.tools).unwrap(),
                    serde_json::to_value(&original.tools).unwrap()
                );
                assert_eq!(request.temperature, original.temperature);
                assert_eq!(request.max_tokens, original.max_tokens);
                assert_eq!(
                    request
                        .chat_history
                        .iter()
                        .map(|m| m.as_ref().clone())
                        .collect::<Vec<_>>(),
                    std::iter::once(Message::system("saved system"))
                        .chain(messages)
                        .collect::<Vec<_>>()
                );
            }
        }
    }

    #[tokio::test]
    async fn production_openai_and_xai_routes_encode_context_cache_key() {
        crate::clients::openai_protocol::assert_registered_cache_key_routes().await;
    }

    #[test]
    fn restored_openai_and_xai_context_encodes_cache_key() {
        for (provider, dialect, base, path) in [
            (
                "openai",
                &rig_core::providers::openai::wire::OPENAI,
                "https://api.openai.com/v1",
                "/v1/responses",
            ),
            (
                "xai",
                &rig_core::providers::xai::DIALECT,
                "https://api.x.ai",
                "/v1/responses",
            ),
        ] {
            assert!(backends::registry()
                .iter()
                .any(|entry| entry.name == provider));
            let client =
                openai_protocol::build_openai_client("offline-test-key", base, dialect).unwrap();
            let driver = client.completion("test-model");
            for explicit in [false, true] {
                let raw = indexmap::IndexMap::from_iter(
                    [
                        ("reasoning".into(), r#"{"effort":"low"}"#.into()),
                        ("parallel_tool_calls".into(), "false".into()),
                    ]
                    .into_iter()
                    .chain(explicit.then(|| ("prompt_cache_key".into(), "explicit-key".into()))),
                );
                let resolved = openai_protocol::resolve_openai_protocol(provider, &raw).unwrap();
                let mut context = context(provider, resolved.additional_value());
                context.resolve_prompt_cache_key("conversation-key");
                let expected = if explicit {
                    "explicit-key"
                } else {
                    "conversation-key"
                };
                let restored: ResolvedRequestContext =
                    serde_json::from_value(serde_json::to_value(&context).unwrap()).unwrap();
                let request = restored.request(vec![Message::user("next prompt")]);
                assert_eq!(request.options.cache_key.as_deref(), Some(expected));
                let prepared =
                    <Completion as Operation>::prepare(request, &driver.wire.describe()).unwrap();
                let encoded = driver.wire.encode(prepared, Mode::Streaming).unwrap();
                assert_eq!(encoded.request.uri().path(), path, "{provider}");
                let Body::Bytes(bytes) = encoded.request.body() else {
                    panic!("expected JSON body")
                };
                let body: Value = serde_json::from_slice(bytes).unwrap();
                assert_eq!(body["prompt_cache_key"], expected, "{provider}");
                assert_eq!(body["parallel_tool_calls"], false, "{provider}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::{CorrId, EventContext};
    use rig_core::completion::message::{AssistantContent, ToolName};
    use rig_core::completion::{CompletionRequest, ToolDefinition};
    use rig_core::operation::Completion;
    use rig_core::wire::{Body, Mode, Operation, Wire};

    use crate::clients::backend::{Backend, RunParams};
    use crate::clients::conversation::Conversation;
    use crate::clients::error::ClientError;
    use crate::clients::interactive::InteractiveSession;
    use crate::clients::protocol::{CompactionResult, CompletedRun};
    use crate::conversation::standard::StandardConversation;
    use rig_core::completion::message::{
        AssistantMessage, Opaque, Reasoning, Text, ToolCall, ToolFunction,
    };
    use serde_json::{json, Value};
    use std::sync::{Arc, Mutex};

    const MODEL: &str = "claude-sonnet-4-6";
    const NEXT: &str = "DISTINCT NEXT PROMPT";

    #[derive(Clone, Copy)]
    enum ServerBehavior {
        Success,
        Declined,
        Failed,
        Unsupported,
    }

    struct CompactionBackend {
        provider: &'static str,
        received: Mutex<Vec<Message>>,
        behavior: ServerBehavior,
    }

    #[async_trait::async_trait]
    impl Backend for CompactionBackend {
        async fn run(
            &self,
            _: RunParams,
            _: InteractiveSession,
        ) -> Result<CompletedRun, ClientError> {
            panic!("offline compaction tests must not run a model")
        }
        fn name(&self) -> &'static str {
            self.provider
        }
        fn model(&self) -> &str {
            "configured-model-not-effective-model"
        }
        fn supports_compaction(&self) -> bool {
            !matches!(self.behavior, ServerBehavior::Unsupported)
        }
        async fn compact(
            &self,
            messages: &[Message],
            context: &ResolvedRequestContext,
            instructions: Option<&str>,
        ) -> Result<Option<CompactionResult>, ClientError> {
            assert_eq!(context.system.as_deref(), Some("system"));
            assert_eq!(context.model, MODEL);
            assert_eq!(
                serde_json::to_value(context).unwrap(),
                serde_json::to_value(crate::clients::compaction::tests::context()).unwrap()
            );
            assert_eq!(instructions, None);
            *self.received.lock().unwrap() = messages.to_vec();
            match self.behavior {
                ServerBehavior::Declined => return Ok(None),
                ServerBehavior::Failed => {
                    return Err(ClientError::Runtime {
                        message: "fixture server error".into(),
                    })
                }
                ServerBehavior::Unsupported => panic!("unsupported backend must not be called"),
                ServerBehavior::Success => {}
            }
            Ok(Some(CompactionResult {
                block: Some(full_block()),
                input_tokens: Some(123),
                output_tokens: Some(45),
            }))
        }
    }

    fn backend(provider: &'static str) -> Arc<CompactionBackend> {
        Arc::new(CompactionBackend {
            provider,
            received: Mutex::new(vec![]),
            behavior: ServerBehavior::Success,
        })
    }

    #[test]
    fn usage_attribution_is_ephemeral() {
        let mut request = context();
        request.usage_attribution = Some(UsageAttribution {
            route: EventRoute::new(CorrId::new().with_run("live-run"), EventContext::default()),
            agent_id: "parent/child".into(),
        });
        let persisted = serde_json::to_value(&request).unwrap();
        assert!(persisted.get("usage_attribution").is_none());
        let restored: ResolvedRequestContext = serde_json::from_value(persisted).unwrap();
        assert!(restored.usage_attribution.is_none());
    }

    fn context() -> ResolvedRequestContext {
        ResolvedRequestContext {
            usage_attribution: None,
            prompt_cache_key: None,
            provider: "anthropic".into(),
            model: MODEL.into(),
            system: Some("system".into()),
            tools: vec![ToolDefinition {
                name: ToolName::new("Do").unwrap(),
                description: "resolved tool".into(),
                parameters: json!({"type": "object", "properties": {}}),
                annotations: Default::default(),
            }],
            extra: Some(json!({"thinking": {"type": "adaptive"}})),
            temperature: Some(0.7),
            max_tokens: Some(4096),
        }
    }

    #[test]
    fn resolved_request_uses_exact_history_and_roundtrips() {
        let context: ResolvedRequestContext =
            serde_json::from_value(serde_json::to_value(context()).unwrap()).unwrap();
        for messages in [vec![], older_prefix(), retained()] {
            let request = context.request(messages.clone());
            assert_eq!(
                request
                    .chat_history
                    .iter()
                    .map(|m| m.as_ref().clone())
                    .collect::<Vec<_>>(),
                std::iter::once(Message::system("system"))
                    .chain(messages)
                    .collect::<Vec<_>>()
            );
            let json = serde_json::to_value(request).unwrap();
            assert_eq!(json["tools"], serde_json::to_value(&context.tools).unwrap());
            assert_eq!(json["additional_params"], context.extra.clone().unwrap());
            assert_eq!(json["temperature"], 0.7);
            assert_eq!(json["max_tokens"], 4096);
        }
    }

    fn full_block() -> CompactionBlock {
        CompactionBlock {
            encrypted_content: Some("ENCRYPTED SUMMARY".into()),
            tool_changes: Some(vec![json!({"name": "Do", "change": "preserved"})]),
            ..block()
        }
    }

    fn assistant(content: Vec<AssistantContent>) -> Message {
        Message::Assistant(AssistantMessage::new(content).with_origin(Origin::new(
            ANTHROPIC_API,
            ANTHROPIC_PROVIDER,
            MODEL,
        )))
    }

    fn thinking() -> Value {
        json!({"type": "thinking", "thinking": "SIGNED REASONING", "signature": "THINKING SIG"})
    }

    fn retained() -> Vec<Message> {
        let call = ToolCall::from_wire(
            "call-1",
            ToolFunction::new(ToolName::new("Do").unwrap(), json!({})),
        );
        let mut messages = vec![
            Message::user("RETAINED USER"),
            assistant(vec![
                AssistantContent::Reasoning(Reasoning::new("REASONING WITHOUT NATIVE")),
                AssistantContent::Reasoning(Reasoning::new("SIGNED REASONING"))
                    .with_native(thinking()),
                AssistantContent::Text(Text::new("redacted projection"))
                    .with_native(json!({"type": "redacted_thinking", "data": "SEALED"})),
                AssistantContent::Opaque(Opaque {
                    item: thinking(),
                    replay: true,
                }),
                AssistantContent::Opaque(Opaque {
                    item: json!({"type": "redacted_thinking", "data": "OPAQUE SEALED"}),
                    replay: true,
                }),
                AssistantContent::Text(Text::new("thinking projection")).with_native(thinking()),
                AssistantContent::Text(Text::new("RETAINED TEXT"))
                    .with_native(json!({"type": "text", "text": "RETAINED TEXT"})),
                AssistantContent::ToolCall(call.clone()).with_native(
                    json!({"type": "tool_use", "id": "call-1", "name": "Do", "input": {}}),
                ),
            ]),
            Message::tool_result(call.id, call.function.name, "TOOL RESULT"),
            assistant(vec![AssistantContent::Reasoning(Reasoning::new(
                "THINKING ONLY",
            ))
            .with_native(thinking())]),
        ];
        for i in 0..9 {
            messages.extend([
                Message::user(format!("KEPT {i}")),
                Message::assistant(format!("ANSWER {i}")),
            ]);
        }
        messages
    }

    fn older_prefix() -> Vec<Message> {
        vec![Message::user("OLD USER"), Message::assistant("OLD ANSWER")]
    }

    fn artifact_roundtrip(history: Vec<Message>) -> Vec<Message> {
        serde_json::from_slice(&serde_json::to_vec(&history).unwrap()).unwrap()
    }

    #[tokio::test]
    async fn auto_compaction_without_attribution_preserves_server_path() {
        for server_summary in [true, false] {
            let backend = Arc::new(CompactionBackend {
                provider: "anthropic",
                received: Mutex::new(vec![]),
                behavior: if server_summary {
                    ServerBehavior::Success
                } else {
                    ServerBehavior::Declined
                },
            });
            let mut history = older_prefix();
            history.extend(retained());
            let mut conv = StandardConversation::new(
                NEXT,
                true,
                Some(history),
                Some(backend.clone()),
                crate::config::RunLimits {
                    compaction_threshold_tokens: 1,
                    ..Default::default()
                },
            );
            conv.set_request_context(context());
            conv.record_turn("last answer", &[], &[], Some(2), None);
            let before = conv.committed_history();
            conv.set_local_summarizer(|_, _, _, _, _, _, _: &crate::config::RunLimits| {
                panic!("local compaction must not run without a caller route")
            });

            conv.render_turn(false, Some("system".into()))
                .await
                .expect("missing attribution must not panic or prevent rendering");

            assert!(!backend.received.lock().unwrap().is_empty());
            assert_eq!(conv.compacted_prefix(), server_summary);
            if server_summary {
                assert!(conv.committed_history().len() < before.len());
            } else {
                assert_eq!(conv.committed_history(), before);
            }
        }
    }

    #[test]
    fn children_inherit_backend_until_explicitly_selected() {
        let parent = StandardConversation::new(
            NEXT,
            true,
            None,
            Some(backend("anthropic")),
            crate::config::RunLimits::default(),
        );
        for mut child in [parent.fork(), parent.spawn_child("child prompt")] {
            assert_eq!(child.request_provider(), Some("anthropic"));
            assert!(child.request_context().is_none());
            let history = child.messages();
            child.set_request_context(context());
            child.set_request_backend(Some(backend("openai")));
            assert_eq!(child.request_provider(), Some("openai"));
            assert!(child.request_context().is_none());
            assert_eq!(child.messages(), history);
            assert_eq!(parent.request_provider(), Some("anthropic"));

            // Reselecting even the same provider must invalidate resolved inputs.
            child.set_request_context(context());
            child.set_request_backend(Some(backend("openai")));
            assert!(child.request_context().is_none());
            child.set_request_context(context());
            child.set_request_backend(None);
            assert_eq!(child.request_provider(), None);
            assert!(child.request_context().is_none());
        }
    }

    struct CompactionLogger;

    impl log::Log for CompactionLogger {
        fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
            metadata.target().ends_with("conversation::standard")
        }
        fn log(&self, record: &log::Record<'_>) {
            if self.enabled(record.metadata()) {
                eprintln!("{}", record.args());
            }
        }
        fn flush(&self) {}
    }

    fn capture_compaction_logs() {
        static INIT: std::sync::Once = std::sync::Once::new();
        INIT.call_once(|| {
            let _ = log::set_logger(&CompactionLogger);
            log::set_max_level(log::LevelFilter::Info);
        });
    }

    fn full_history() -> Vec<Message> {
        older_prefix().into_iter().chain(retained()).collect()
    }

    #[tokio::test]
    async fn selected_backend_requires_matching_nonempty_context_for_server_compaction() {
        capture_compaction_logs();
        for (selected_provider, context_provider, behavior, decision) in [
            (
                "anthropic",
                Some("anthropic"),
                ServerBehavior::Success,
                "applied",
            ),
            (
                "anthropic",
                Some("anthropic"),
                ServerBehavior::Declined,
                "failed: no block",
            ),
            (
                "anthropic",
                Some("anthropic"),
                ServerBehavior::Failed,
                "failed: fixture server error",
            ),
            (
                "anthropic",
                Some("anthropic"),
                ServerBehavior::Unsupported,
                "skipped: backend provider=anthropic does not support compaction",
            ),
            (
                "anthropic",
                None,
                ServerBehavior::Success,
                "skipped: no resolved request context",
            ),
            (
                "openai",
                Some("anthropic"),
                ServerBehavior::Success,
                "skipped: provider mismatch: resolved provider=anthropic, backend provider=openai",
            ),
            (
                "anthropic",
                Some("openai"),
                ServerBehavior::Success,
                "skipped: provider mismatch: resolved provider=openai, backend provider=anthropic",
            ),
            (
                "anthropic",
                Some(""),
                ServerBehavior::Success,
                "skipped: resolved provider is empty; backend provider=anthropic",
            ),
            (
                "",
                Some(""),
                ServerBehavior::Success,
                "skipped: resolved provider is empty; backend provider=",
            ),
        ] {
            let original = backend("original");
            let selected = Arc::new(CompactionBackend {
                provider: selected_provider,
                received: Mutex::new(vec![]),
                behavior,
            });
            let history = full_history();
            let mut conv = StandardConversation::new(
                NEXT,
                true,
                Some(history.clone()),
                Some(original.clone()),
                crate::config::RunLimits::default(),
            );
            conv.set_request_context(context());
            conv.set_request_backend(Some(selected.clone()));
            assert!(conv.request_context().is_none());
            assert_eq!(conv.request_provider(), Some(selected_provider));
            if let Some(provider) = context_provider {
                let mut resolved = context();
                resolved.provider = provider.into();
                conv.set_request_context(resolved);
            }
            conv.set_local_summarizer(|spec, messages, protected, instructions, system, _, _| {
                assert!(spec.ends_with("/configured-model-not-effective-model"));
                assert_eq!(messages, full_history());
                assert_eq!(protected, 0);
                assert_eq!(instructions, Some("instructions"));
                assert_eq!(system, Some("system"));
                Box::pin(async { Ok((Message::assistant("LOCAL SUMMARY"), Some(67), Some(8))) })
            });
            let report = conv
                .compact(
                    Some("system"),
                    Some("instructions"),
                    &CorrId::new().with_run("compaction-test"),
                )
                .await
                .expect("server or local summary");
            let server = decision == "applied";
            assert_eq!(report.server_decision.to_string(), decision);
            assert_eq!(
                matches!(
                    report.strategy,
                    crate::conversation::compaction::CompactionStrategy::Server
                ),
                server
            );
            let called = matches!(
                decision,
                "applied" | "failed: no block" | "failed: fixture server error"
            );
            if called {
                assert_eq!(*selected.received.lock().unwrap(), history);
            } else {
                assert!(selected.received.lock().unwrap().is_empty());
            }
            assert!(original.received.lock().unwrap().is_empty());
            assert_eq!(report.messages_compacted, history.len());
            assert_eq!(report.messages_kept, 0);
            assert_eq!(report.compaction_block.is_some(), server);
            assert_eq!(
                report.compaction_input_tokens,
                Some(if server { 123 } else { 67 })
            );
            assert_eq!(
                report.compaction_output_tokens,
                Some(if server { 45 } else { 8 })
            );
            let summary = if server {
                compaction_block_as_message(&full_block(), MODEL)
            } else {
                Message::assistant("LOCAL SUMMARY")
            };
            assert_eq!(conv.committed_history(), vec![summary]);
        }
    }

    #[tokio::test]
    async fn automatic_compaction_replays_signed_block_then_task_and_next_prompt() {
        capture_compaction_logs();
        let backend = backend("anthropic");
        let mut conv = StandardConversation::new(
            "ORIGINAL TASK",
            true,
            Some(full_history()),
            Some(backend.clone()),
            crate::config::RunLimits {
                compaction_threshold_tokens: 1,
                ..Default::default()
            },
        );
        conv.set_request_context(context());
        conv.record_turn("last answer", &[], &[], Some(2), None);
        conv.set_next_prompt(NEXT);
        let before = conv.committed_history();
        let script = conv
            .render_turn(false, Some("system".into()))
            .await
            .unwrap();
        assert_eq!(*backend.received.lock().unwrap(), before);
        assert_eq!(
            script.messages,
            vec![
                compaction_block_as_message(&full_block(), MODEL),
                Message::user("ORIGINAL TASK"),
            ]
        );
        assert_eq!(script.next_user_prompt, Message::user(NEXT));
        assert_eq!(
            artifact_roundtrip(conv.committed_history()),
            script.messages
        );
        let mut history = script.messages;
        history.push(script.next_user_prompt);
        let encoded = body_with_messages(history, MODEL);
        let messages = encoded["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 2);
        assert_eq!(
            messages[0],
            json!({"role": "assistant", "content": [{
                "type": "compaction", "content": "SUMMARY", "signature": "SIG",
                "encrypted_content": "ENCRYPTED SUMMARY",
                "tool_changes": [{"name": "Do", "change": "preserved"}],
                "cache_control": {"type": "ephemeral"}
            }]})
        );
        // Provider preparation coalesces adjacent user messages, retaining separate blocks.
        assert_eq!(messages[1]["role"], "user");
        assert_eq!(
            messages[1]["content"],
            json!([
                {"type": "text", "text": "ORIGINAL TASK"},
                {"type": "text", "text": NEXT},
            ])
        );
    }

    #[tokio::test]
    async fn missing_context_skips_server_and_uses_local_fallback() {
        let backend = backend("anthropic");
        let mut history = older_prefix();
        history.extend(retained());
        let mut conv = StandardConversation::new(
            NEXT,
            true,
            Some(history),
            Some(backend.clone()),
            crate::config::RunLimits::default(),
        );
        conv.set_local_summarizer(|_, _, _, _, _, _, _: &crate::config::RunLimits| {
            Box::pin(async { Ok((Message::assistant("LOCAL SUMMARY"), None, None)) })
        });
        let report = conv
            .compact(None, None, &CorrId::new().with_run("compaction-test"))
            .await
            .expect("local fallback");
        assert!(matches!(
            report.strategy,
            crate::conversation::compaction::CompactionStrategy::Local
        ));
        assert!(backend.received.lock().unwrap().is_empty());
        assert!(conv.request_context().is_none());
    }

    #[test]
    fn uncompacted_history_still_replays_signed_and_opaque_thinking() {
        let kept = retained();
        let conv = StandardConversation::new(
            NEXT,
            true,
            Some(kept.clone()),
            Some(backend("anthropic")),
            crate::config::RunLimits::default(),
        );
        assert_eq!(conv.committed_history(), kept);
        let mut signed_control = artifact_roundtrip(conv.committed_history());
        // This control isolates signed replay; plain reasoning is checked in committed history.
        if let Message::Assistant(turn) = &mut signed_control[1] {
            turn.content.remove(0);
        }
        let encoded = body_with_prompt(signed_control, MODEL, NEXT);
        assert_eq!(
            encoded["messages"][1]["content"],
            json!([
                thinking(), {"type": "redacted_thinking", "data": "SEALED"}, thinking(),
                {"type": "redacted_thinking", "data": "OPAQUE SEALED"}, thinking(),
                {"type": "text", "text": "RETAINED TEXT"},
                {"type": "tool_use", "id": "call-1", "name": "Do", "input": {}}
            ])
        );
        assert_eq!(encoded["messages"][3]["content"], json!([thinking()]));
    }

    fn block() -> CompactionBlock {
        CompactionBlock {
            content: "SUMMARY".into(),
            signature: "SIG".into(),
            encrypted_content: None,
            tool_changes: None,
        }
    }

    fn user() -> Message {
        Message::User {
            content: vec![rig_core::completion::message::UserContent::text("hi")],
        }
    }

    /// The Anthropic request body for `history` addressed to `model`.
    ///
    /// Goes through `prepare` then `encode`, exactly as the driver does, so
    /// `adapt`'s replay gate is exercised rather than bypassed.
    fn body(history: Vec<Message>, model: &str) -> serde_json::Value {
        body_with_prompt(history, model, "go")
    }

    fn body_with_prompt(mut history: Vec<Message>, model: &str, prompt: &str) -> Value {
        history.push(Message::user(prompt));
        body_with_messages(history, model)
    }

    fn body_with_messages(history: Vec<Message>, model: &str) -> Value {
        let wire = rig_core::providers::anthropic::Anthropic::new("k").completion(model);
        let mut request = CompletionRequest::new("")
            .preamble("sys")
            .tools(vec![ToolDefinition {
                name: ToolName::new("Do").unwrap(),
                description: "d".into(),
                parameters: serde_json::json!({"type": "object", "properties": {}}),
                annotations: Default::default(),
            }]);
        request.chat_history = history.into_iter().map(std::sync::Arc::new).collect();
        let request = <Completion as Operation>::prepare(request, &wire.wire.describe())
            .expect("request prepares");
        let encoded = wire.wire.encode(request, Mode::Streaming).expect("encodes");
        match encoded.request.body() {
            Body::Bytes(bytes) => serde_json::from_slice(bytes).expect("body is JSON"),
            Body::Multipart(_) => panic!("Anthropic requests are not multipart"),
        }
    }

    fn assistant_blocks(body: &serde_json::Value) -> &Vec<serde_json::Value> {
        body["messages"]
            .as_array()
            .expect("messages")
            .iter()
            .find(|message| message["role"] == "assistant")
            .expect("an assistant turn")["content"]
            .as_array()
            .expect("content")
    }

    /// The regression this guards: a native item on an origin-less turn is
    /// stripped by `adapt`, so the compaction block never reaches the wire.
    #[test]
    fn compaction_block_reaches_the_wire() {
        let messages = body(
            vec![user(), compaction_block_as_message(&block(), MODEL)],
            MODEL,
        );
        assert_eq!(
            assistant_blocks(&messages),
            &vec![serde_json::json!({
                "type": "compaction",
                "content": "SUMMARY",
                "signature": "SIG",
                "cache_control": {"type": "ephemeral"},
            })],
            "the signed compaction block must be resent verbatim"
        );
    }

    /// Without the origin, `adapt` drops the item and the turn degrades to
    /// plain text — the failure this fix removes.
    #[test]
    fn without_the_origin_the_block_is_lost() {
        let Message::Assistant(mut turn) = compaction_block_as_message(&block(), MODEL) else {
            panic!("assistant turn");
        };
        turn.origin = None;
        let messages = body(vec![user(), Message::Assistant(turn)], MODEL);
        assert_eq!(
            assistant_blocks(&messages),
            &vec![serde_json::json!({"type": "text", "text": "SUMMARY"})],
            "an origin-less turn loses its native item"
        );
    }

    /// When the model no longer matches the origin, the block cannot be
    /// replayed — but the summary must survive as text rather than vanish.
    #[test]
    fn a_switched_model_keeps_the_summary_text() {
        let history = vec![user(), compaction_block_as_message(&block(), MODEL)];
        let messages = body(history, "claude-opus-4-6");
        assert_eq!(
            assistant_blocks(&messages),
            &vec![serde_json::json!({"type": "text", "text": "SUMMARY"})],
            "the summary degrades to text instead of disappearing"
        );
    }
}
