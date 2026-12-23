use super::Gremlin;
use crate::clients::client::Client;
use crate::clients::conversation::{CompactionState, Conversation, RetainedContent};
use crate::config;
use crate::conversation::compaction::{CompactionFailure, CompactionReport};
use crate::events::CorrId;
use crate::executor::chat_conversation::{
    persist_compacted_conversation_with_context, read_chat_conversation_with_context,
};

impl Gremlin {
    pub(in crate::executor) async fn compact_chat(
        &mut self,
        compaction_state: CompactionState,
        fallback_system: &'static str,
    ) -> Result<Option<CompactionReport>, String> {
        let model = self
            .definition
            .default_model()
            .cloned()
            .ok_or_else(|| "no default model configured for compaction".to_owned())?;
        let client = Client::from_uri(model)
            .map_err(|error| format!("failed to build backend for compaction: {error}"))?;
        let (history, context, retained_content) = read_chat_conversation_with_context(
            &crate::executor::gremlin::ArtifactReader::new(self.state.as_ref()),
            None,
        )
        .await;
        let backend = client
            .get_or_build_backend()
            .map_err(|error| format!("failed to build backend for compaction: {error}"))?;
        let mut conversation = reconstruct_compaction_conversation(
            history,
            context,
            retained_content,
            backend,
            self.runtime_config.limits.clone(),
        )
        .with_compaction_state(compaction_state);
        let system = manual_compaction_system(conversation.request_context(), fallback_system);
        let corr_id = register_compaction_route(self)
            .map_err(|error| format!("failed to register compaction accounting: {error}"))?;
        let report = match conversation.compact(system.as_deref(), &corr_id).await {
            Ok(report) => report,
            Err(CompactionFailure::NothingToCompact) => return Ok(None),
            Err(failure) => return Err(failure.to_string()),
        };
        persist_compacted_conversation_with_context(
            self.state.as_ref(),
            &conversation.committed_history(),
            conversation.request_context(),
            conversation.retained_content(),
        )
        .await
        .map_err(|error| format!("failed to persist compacted history: {error}"))?;
        Ok(Some(report))
    }

    #[cfg(test)]
    pub(in crate::executor) async fn arrange_short_chat(
        &self,
        messages: &[rig_core::completion::Message; 2],
    ) -> impl FnOnce(
        Vec<rig_core::completion::Message>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()>>>
           + 'static {
        use crate::executor::chat_conversation::{
            persist_chat_conversation_turn, read_chat_conversation,
        };

        persist_chat_conversation_turn(self.state.as_ref(), 1, &messages[..1])
            .await
            .unwrap();
        persist_chat_conversation_turn(self.state.as_ref(), 2, &messages[1..])
            .await
            .unwrap();
        let backing = self.state.clone();
        move |expected| {
            Box::pin(async move {
                assert_eq!(
                    read_chat_conversation(
                        &crate::executor::gremlin::ArtifactReader::new(backing.as_ref()),
                        None
                    )
                    .await,
                    expected
                );
            })
        }
    }
}

/// Manual compaction is its own invocation. Start the accounting collector before
/// the summary request; its correlation supplies the accounting stage.
fn register_compaction_route(
    gremlin: &mut crate::executor::gremlin::Gremlin,
) -> Result<CorrId, crate::executor::state::contracts::StateError> {
    let stage_run_id = uuid::Uuid::new_v4().to_string();
    gremlin.ensure_accounting()?;
    Ok(CorrId::new()
        .with_run(gremlin.id().as_str())
        .with_stage("compact")
        .with_stage_run_id(stage_run_id))
}

fn manual_compaction_system(
    context: Option<crate::clients::compaction::ResolvedRequestContext>,
    fallback: &str,
) -> Option<String> {
    match context {
        Some(context) => context.system,
        None => Some(fallback.to_owned()),
    }
}

/// Manual compaction restores the request that produced this history, rather
/// than resolving a new model, system prompt, or tool inventory.
fn reconstruct_compaction_conversation(
    history: Vec<rig_core::completion::Message>,
    context: Option<crate::clients::compaction::ResolvedRequestContext>,
    retained_content: Vec<RetainedContent>,
    backend: std::sync::Arc<dyn crate::clients::backend::Backend>,
    limits: config::RunLimits,
) -> crate::conversation::standard::StandardConversation {
    let mut conversation = crate::conversation::standard::StandardConversation::new(
        "",
        false,
        Some(history),
        Some(backend),
        limits,
    );
    if let Some(context) = context {
        conversation.set_request_context(context);
    }
    for item in retained_content {
        conversation.retain_content(item);
    }
    conversation
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clients::backend::{Backend, ClientError, RunParams};
    use crate::clients::compaction::ResolvedRequestContext;
    use crate::clients::protocol::{CompactionResult, CompletedRun};
    use crate::clients::InteractiveSession;
    use crate::conversation::compaction::CompactionStrategy;
    use rig_core::completion::{Message, ToolDefinition};
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct ManualBackend(Mutex<Vec<(Vec<Message>, ResolvedRequestContext)>>);

    #[async_trait::async_trait]
    impl Backend for ManualBackend {
        async fn run(
            &self,
            _: RunParams,
            _: InteractiveSession,
        ) -> Result<CompletedRun, ClientError> {
            panic!("manual compaction must not run a normal request")
        }
        fn name(&self) -> &'static str {
            "anthropic"
        }
        fn model(&self) -> &str {
            "new-configured-model-not-the-original"
        }
        fn supports_compaction(&self) -> bool {
            true
        }
        async fn compact(
            &self,
            messages: &[Message],
            context: &ResolvedRequestContext,
        ) -> Result<Option<CompactionResult>, ClientError> {
            self.0
                .lock()
                .unwrap()
                .push((messages.to_vec(), context.clone()));
            Ok(Some(CompactionResult {
                block: Some(
                    serde_json::from_value(
                        json!({"content": "manual summary", "signature": "signed"}),
                    )
                    .unwrap(),
                ),
                input_tokens: Some(41),
                output_tokens: Some(7),
            }))
        }
    }

    fn history() -> Vec<Message> {
        (0..20)
            .flat_map(|i| {
                [
                    Message::user(format!("question {i}")),
                    Message::assistant(format!("answer {i}")),
                ]
            })
            .collect()
    }

    fn context() -> ResolvedRequestContext {
        ResolvedRequestContext {
            usage_attribution: None,
            prompt_cache_key: None,
            provider: "anthropic".into(),
            model: "original-effective-model".into(),
            system: Some("original resolved system and workspace preamble".into()),
            tools: vec![ToolDefinition {
                name: rig_core::completion::message::ToolName::new("PreviouslyAvailableTool")
                    .unwrap(),
                description: "original resolved tool, not freshly enumerated".into(),
                parameters: json!({"type":"object", "properties":{"original":{"type":"string"}}}),
                annotations: Default::default(),
            }],
            extra: Some(json!({"thinking":{"type":"adaptive"}, "original":true})),
            temperature: Some(0.35),
            max_tokens: Some(2345),
        }
    }

    #[tokio::test]
    async fn manual_reconstruction_reuses_exact_request_context_for_server_compaction() {
        let backend = Arc::new(ManualBackend::default());
        let expected = serde_json::to_value(context()).unwrap();
        // Exercise the same deserialization boundary used by persisted history.
        let restored = serde_json::from_value(expected.clone()).unwrap();
        let history = history();
        let mut conv = reconstruct_compaction_conversation(
            history.clone(),
            Some(restored),
            Vec::new(),
            backend.clone(),
            Default::default(),
        );
        conv.set_local_summarizer(|_, _, _, _, _, _| panic!("server context must be reused"));
        let report = conv
            .compact(None, &CorrId::new().with_run("chat-test"))
            .await
            .unwrap();
        assert!(matches!(report.strategy, CompactionStrategy::Server));
        assert_eq!(report.server_decision.to_string(), "applied");
        let calls = backend.0.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, history[..report.messages_compacted]);
        assert_eq!(serde_json::to_value(&calls[0].1).unwrap(), expected);
        assert_eq!(
            serde_json::to_value(conv.request_context().unwrap()).unwrap(),
            expected
        );
        assert_eq!(report.compaction_input_tokens, Some(41));
    }

    #[tokio::test]
    async fn manual_provider_mismatch_preserves_retained_system_in_local_fallback() {
        for system in [None, Some("retained system".to_owned())] {
            let backend = Arc::new(ManualBackend::default());
            let mut retained = context();
            retained.provider = "openai".into();
            retained.system = system.clone();
            let expected = serde_json::to_value(&retained).unwrap();
            let mut conv = reconstruct_compaction_conversation(
                history(),
                Some(retained),
                Vec::new(),
                backend.clone(),
                Default::default(),
            );
            conv.set_local_summarizer(|_, messages, _, system, _, _| {
                assert!(!messages.is_empty());
                assert!(system.is_none() || system == Some("retained system"));
                Box::pin(async { Ok((Message::assistant("local manual summary"), None, None)) })
            });
            let prompt = manual_compaction_system(conv.request_context(), "test fallback system");
            assert_eq!(prompt, system);
            let report = conv
                .compact(prompt.as_deref(), &CorrId::new().with_run("chat-test"))
                .await
                .unwrap();
            assert!(matches!(report.strategy, CompactionStrategy::Local));
            assert!(backend.0.lock().unwrap().is_empty());
            assert_eq!(
                serde_json::to_value(conv.request_context().unwrap()).unwrap(),
                expected
            );
        }
    }

    #[tokio::test]
    async fn manual_reconstruction_without_context_skips_server_and_falls_back_locally() {
        let backend = Arc::new(ManualBackend::default());
        let mut conv = reconstruct_compaction_conversation(
            history(),
            None,
            Vec::new(),
            backend.clone(),
            Default::default(),
        );
        conv.set_local_summarizer(|_, messages, _, system, _, _| {
            assert_eq!(system, Some("test fallback system"));
            assert!(!messages.is_empty());
            Box::pin(async { Ok((Message::assistant("local manual summary"), None, None)) })
        });
        let system = manual_compaction_system(conv.request_context(), "test fallback system");
        let report = conv
            .compact(system.as_deref(), &CorrId::new().with_run("chat-test"))
            .await
            .unwrap();
        assert!(matches!(report.strategy, CompactionStrategy::Local));
        assert_eq!(
            report.server_decision.to_string(),
            "skipped: no resolved request context"
        );
        assert!(backend.0.lock().unwrap().is_empty());
        assert!(conv.request_context().is_none());
    }

    #[tokio::test]
    async fn manual_compaction_usage_is_accepted_by_live_collector() {
        let (_sandbox, mut gremlin) = crate::executor::test_harness::GremlinBuilder::new([])
            .land(None)
            .random_id()
            .build();
        let evidence =
            crate::executor::accounting_test_support::PinnedAccounting::open(gremlin.id().as_str());
        // A prior chat turn left the collector live.
        let collector = gremlin.ensure_accounting().unwrap();
        let corr = register_compaction_route(&mut gremlin).unwrap();
        assert!(corr.stage_run_id().is_some());
        let mut usage = crate::clients::request_usage::RequestUsage::new(
            &crate::events::EventRoute::new(corr, Default::default()),
            "provider",
            "model",
            "",
        );
        usage.mark_compaction();
        drop(usage);
        collector.flush().await.unwrap();
        let rows = evidence.rows();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["stage"], "compact");
        let records = evidence.records();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].corr_id.stage(), Some("compact"));
        // Not sticky: later flushes stay healthy.
        gremlin.flush_accounting().await.unwrap();
    }
}
