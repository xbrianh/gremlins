//! Model configuration op handlers: model, chat_model, compact.

use serde_json::Value;

use crate::clients::client::Client as LlmClient;
use crate::clients::conversation::Conversation;
use crate::config;
use crate::events::CorrId;

use super::super::session_task::SessionTaskHandle;
use super::super::{error_response, ok_response};

/// Show, set, or clear the TUI chat model override.
pub(crate) async fn handle_model(request: &Value) -> Value {
    match config::init_global() {
        Ok(_) => {}
        Err(e) => return error_response(&format!("config init: {e}")),
    };

    let project_root = request
        .get("project_root")
        .and_then(Value::as_str)
        .filter(|root| !root.is_empty())
        .map(std::path::PathBuf::from)
        .unwrap_or_else(config::project_root);
    let cfg = match config::Config::load_for_overlay(&config::project_overlay_dir(&project_root)) {
        Ok(cfg) => cfg,
        Err(error) => return error_response(&error.to_string()),
    };

    let clear = request
        .get("clear")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);

    if clear {
        if let Err(e) = config::clear_tui_model_override(&project_root) {
            return error_response(&e);
        }
    } else if let Some(spec) = request.get("model").and_then(|v| v.as_str()) {
        let spec = spec.trim();
        if spec.is_empty() {
            return error_response("missing 'model' field");
        }

        let (_, resolved, _, _) =
            match config::resolve_tui_model_spec(config::TuiModelLayer::Override, spec, &cfg) {
                Ok(selection) => selection,
                Err(e) => return error_response(&format!("invalid model: {e}")),
            };
        if let Err(e) = LlmClient::parse(&resolved) {
            return error_response(&format!("invalid model spec {resolved:?}: {e}"));
        }
        if let Err(e) = config::write_tui_model_override(&project_root, spec) {
            return error_response(&e);
        }
    }

    match config::resolve_tui_chat_model(&cfg, &project_root) {
        Ok(Some((source, spec, task_models, profile))) => ok_response(serde_json::json!({
            "model": spec,
            "source": source.as_str(),
            "profile": profile,
            "task_models": task_models,
        })),
        Ok(None) => ok_response(serde_json::json!({
            "model": Value::Null,
            "source": Value::Null,
            "profile": Value::Null,
            "task_models": Value::Null,
            "message": "chat model: not configured",
        })),
        Err(e) => error_response(&format!("invalid model: {e}")),
    }
}

/// Read the active chat gremlin's resolved model from `state.json`.
pub(crate) async fn handle_chat_model(_request: &Value, session_task: &SessionTaskHandle) -> Value {
    match session_task.get_chat_model().await {
        Some(model) => ok_response(serde_json::json!({ "model": model })),
        None => ok_response(serde_json::json!({ "model": Value::Null })),
    }
}

/// Handle the `/compact` TUI command.
pub(crate) async fn handle_compact(_request: &Value, session_task: &SessionTaskHandle) -> Value {
    let ids = session_task.get_chat_ids().await;
    let Some(id) = ids.into_iter().next() else {
        return error_response("no active chat session to compact");
    };

    let turn_active = session_task
        .get_current_turn()
        .await
        .is_some_and(|cur| cur.id == id);
    if turn_active {
        return error_response("cannot compact while a chat turn is active");
    }

    let Some(mut gremlin) = session_task.take_gremlin(&id).await else {
        return error_response("active chat gremlin not found");
    };

    let interrupted = gremlin
        .definition
        .as_any_mut()
        .and_then(|a| a.downcast_mut::<crate::definition::ChatDefinition>())
        .expect("chat gremlin must carry a ChatDefinition")
        .interrupted();
    if interrupted {
        session_task.reinsert_gremlin(&id, gremlin).await;
        return error_response("cannot compact an interrupted chat turn");
    }

    let client = gremlin.client.clone();
    let (verbatim_history, request_context) =
        crate::executor::chat_conversation::read_chat_conversation_with_context(
            gremlin.state.store_ref(),
            None,
        )
        .await;

    let backend = match client.get_or_build_backend() {
        Ok(b) => b,
        Err(e) => {
            session_task.reinsert_gremlin(&id, gremlin).await;
            return error_response(&format!("failed to build backend for compaction: {e}"));
        }
    };
    let mut conv = reconstruct_compaction_conversation(
        verbatim_history,
        request_context,
        backend,
        gremlin.runtime_config.limits.clone(),
    );
    let system_prompt = manual_compaction_system(conv.request_context());

    let corr_id = match register_compaction_route(&mut gremlin, client.provider() != "cmd") {
        Ok(corr_id) => corr_id,
        Err(error) => {
            session_task.reinsert_gremlin(&id, gremlin).await;
            return error_response(&format!(
                "failed to register compaction accounting: {error}"
            ));
        }
    };
    match conv.compact(system_prompt.as_deref(), None, &corr_id).await {
        Ok(report) => {
            let messages = conv.committed_history();
            // Convert the error to a `String` inside the match arm so no
            // non-`Send` `Box<dyn Error>` is held across the reinsert await.
            let persist_err: Option<String> =
                match crate::executor::chat_conversation::persist_compacted_conversation_with_context(
                    gremlin.state.store_ref(),
                    &messages,
                    conv.request_context(),
                )
                .await
                {
                    Ok(()) => None,
                    Err(e) => Some(e.to_string()),
                };
            session_task.reinsert_gremlin(&id, gremlin).await;
            match persist_err {
                None => ok_response(serde_json::to_value(&report).unwrap_or_default()),
                Some(msg) => error_response(&format!("failed to persist compacted history: {msg}")),
            }
        }
        Err(failure) => {
            session_task.reinsert_gremlin(&id, gremlin).await;
            compaction_failure_response(&failure)
        }
    }
}

fn compaction_failure_response(
    failure: &crate::conversation::compaction::CompactionFailure,
) -> Value {
    if failure.local_reason == "nothing to compact" {
        ok_response(serde_json::json!({"compacted": false, "reason": "nothing to compact"}))
    } else {
        error_response(&failure.to_string())
    }
}

/// Manual compaction is its own invocation. Start the native collector before
/// the summary request; its correlation supplies the accounting stage.
fn register_compaction_route(
    gremlin: &mut crate::executor::gremlin::Gremlin,
    native: bool,
) -> Result<CorrId, crate::executor::state::contracts::StateError> {
    let stage_run_id = uuid::Uuid::new_v4().to_string();
    if native {
        gremlin.ensure_accounting()?;
    }
    Ok(CorrId::new()
        .with_run(gremlin.id.as_str())
        .with_stage("compact")
        .with_stage_run_id(stage_run_id))
}

fn manual_compaction_system(
    context: Option<crate::clients::compaction::ResolvedRequestContext>,
) -> Option<String> {
    match context {
        Some(context) => context.system,
        None => {
            Some(crate::executor::supervisor::chat_system_prompt::chat_system_prompt().to_owned())
        }
    }
}

/// Manual compaction restores the request that produced this history, rather
/// than resolving a new model, system prompt, or tool inventory.
fn reconstruct_compaction_conversation(
    history: Vec<rig_core::completion::Message>,
    context: Option<crate::clients::compaction::ResolvedRequestContext>,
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
            _: Option<&str>,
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
            backend.clone(),
            Default::default(),
        );
        conv.set_local_summarizer(|_, _, _, _, _, _, _| panic!("server context must be reused"));
        let report = conv
            .compact(None, None, &CorrId::new().with_run("chat-test"))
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
                backend.clone(),
                Default::default(),
            );
            conv.set_local_summarizer(|_, messages, _, _, system, _, _| {
                assert!(!messages.is_empty());
                assert!(system.is_none() || system == Some("retained system"));
                Box::pin(async { Ok((Message::assistant("local manual summary"), None, None)) })
            });
            let prompt = manual_compaction_system(conv.request_context());
            assert_eq!(prompt, system);
            let report = conv
                .compact(
                    prompt.as_deref(),
                    None,
                    &CorrId::new().with_run("chat-test"),
                )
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
            backend.clone(),
            Default::default(),
        );
        conv.set_local_summarizer(|_, messages, _, _, system, _, _| {
            assert_eq!(
                system,
                Some(crate::executor::supervisor::chat_system_prompt::chat_system_prompt())
            );
            assert!(!messages.is_empty());
            Box::pin(async { Ok((Message::assistant("local manual summary"), None, None)) })
        });
        let system = manual_compaction_system(conv.request_context());
        let report = conv
            .compact(
                system.as_deref(),
                None,
                &CorrId::new().with_run("chat-test"),
            )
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

    #[test]
    fn manual_compaction_distinguishes_noop_from_failure() {
        use crate::conversation::compaction::{CompactionFailure, ServerDecision};
        let mut failure = CompactionFailure {
            server_decision: ServerDecision::Failed("no block".into()),
            local_reason: "nothing to compact".into(),
        };
        let noop = compaction_failure_response(&failure);
        assert_eq!(noop["type"], "ok");
        assert_eq!(noop["compacted"], false);
        assert_eq!(noop["reason"], "nothing to compact");
        failure.local_reason = "empty summary".into();
        let error = compaction_failure_response(&failure);
        assert_eq!(error["type"], "error");
        assert_eq!(
            error["message"],
            "compaction failed: empty summary; server failed: no block"
        );
    }

    #[tokio::test]
    async fn manual_compaction_usage_is_accepted_by_live_collector() {
        let (_sandbox, mut gremlin) = crate::executor::test_harness::GremlinBuilder::new([])
            .land(None)
            .random_id()
            .build();
        // A prior chat turn left the collector live.
        let collector = gremlin.ensure_accounting().unwrap();
        let corr = register_compaction_route(&mut gremlin, true).unwrap();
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
        let rows = crate::executor::accounting_test_support::usage_rows(&gremlin.state.state_dir());
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["stage"], "compact");
        let records = crate::executor::accounting_test_support::records(&gremlin.state.state_dir());
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].corr_id.stage(), Some("compact"));
        // Not sticky: later flushes stay healthy.
        gremlin.flush_accounting().await.unwrap();
    }
}
