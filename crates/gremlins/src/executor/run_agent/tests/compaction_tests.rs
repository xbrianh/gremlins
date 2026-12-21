use super::*;
use crate::clients::protocol::{CompactionBlock, CompactionResult};

const SUMMARY: &str = "server compaction summary";

struct CompactionBackend {
    capture: UsageBackend,
}

#[async_trait::async_trait]
impl Backend for CompactionBackend {
    async fn run(
        &self,
        params: RunParams,
        interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        self.capture.run(params, interactive).await
    }

    fn model(&self) -> &str {
        "compaction-table"
    }

    fn name(&self) -> &'static str {
        "anthropic"
    }

    fn supports_compaction(&self) -> bool {
        true
    }

    async fn compact(
        &self,
        _messages: &[Message],
        _context: &ResolvedRequestContext,
    ) -> Result<Option<CompactionResult>, ClientError> {
        Ok(Some(CompactionResult {
            block: Some(CompactionBlock {
                content: SUMMARY.into(),
                signature: "test-signature".into(),
                encrypted_content: None,
                tool_changes: None,
            }),
            input_tokens: None,
            output_tokens: None,
        }))
    }
}

#[tokio::test]
async fn chat_compaction_policy_is_inherited_with_independent_descendant_state() {
    for (threshold, suppressed, parent_only, expected) in [
        (std::num::NonZeroU64::new(10), false, false, [true; 4]),
        (std::num::NonZeroU64::new(1000), false, false, [false; 4]),
        (None, false, false, [false; 4]),
        (
            std::num::NonZeroU64::new(10),
            true,
            false,
            [false, false, true, true],
        ),
        (
            std::num::NonZeroU64::new(10),
            false,
            true,
            [false, true, false, false],
        ),
    ] {
        let mut fixture = RunFixture::new(chat_gremlin());
        let store = fixture.gremlin.state.store_ref();
        let snapshot = store.read_checkpoint().unwrap();
        let mut state = snapshot.decode_object().unwrap();
        state.insert("kind".into(), json!("chat"));
        assert!(matches!(
            store
                .replace_checkpoint(snapshot.version(), &serde_json::to_vec(&state).unwrap())
                .unwrap(),
            crate::executor::state::contracts::CheckpointWrite::Applied
        ));
        let limits = &mut fixture.gremlin.runtime_config.limits;
        limits.compaction_threshold_tokens = threshold;
        limits.max_prompt_bytes = 16_384;
        limits.max_tool_output_bytes = 1024;
        let backend = Arc::new(CompactionBackend {
            capture: UsageBackend::new(UsageMode::Capture, Outcome::Success),
        });
        fixture.backend("anthropic/compaction-table", backend.clone());
        assert_contains(fixture.run(1).await.unwrap_err().to_string(), CAPTURED);
        let params = backend.capture.captured.lock().unwrap().take().unwrap();
        let mut parent = params.prepopulated_conversation;
        if parent_only {
            add_history(parent.as_mut());
        }
        let clone = parent.clone_box();
        let child = parent.spawn_child("child prompt");
        let fork = parent.fork();
        if suppressed {
            // A first prompt that cannot be shortened suppresses the shared state.
            parent.observe_prompt_tokens(Some(100));
        }
        if parent_only {
            parent.observe_prompt_tokens(Some(100));
        }
        // Independent descendants render before the clone consumes the parent's count.
        for (name, mut conversation, should_compact) in [
            ("child", child, expected[2]),
            ("fork", fork, expected[3]),
            ("clone", clone, expected[1]),
            ("parent", parent, expected[0]),
        ] {
            conversation.set_request_context(ResolvedRequestContext {
                provider: backend.name().into(),
                model: backend.model().into(),
                usage_attribution: None,
                prompt_cache_key: None,
                system: None,
                tools: vec![],
                extra: None,
                temperature: None,
                max_tokens: Some(128),
            });
            conversation.install_task_prompt("original task");
            if !parent_only || name == "child" {
                add_history(conversation.as_mut());
            }
            conversation.set_next_prompt("next question");
            let mut history = conversation.messages();
            assert_eq!(history.pop(), Some(Message::user("next question")));
            if !parent_only {
                conversation.observe_prompt_tokens(Some(100));
            }
            let script = conversation.render_turn(false, None).await.unwrap();
            let summary = crate::clients::compaction::compaction_block_as_message(
                &CompactionBlock {
                    content: SUMMARY.into(),
                    signature: "test-signature".into(),
                    encrypted_content: None,
                    tool_changes: None,
                },
                backend.model(),
            );
            if should_compact {
                assert_eq!(
                    script.messages,
                    vec![summary, Message::user("original task")],
                    "threshold={threshold:?}, {name}: summary replaces history"
                );
            } else {
                assert_eq!(script.messages, history, "threshold={threshold:?}, {name}");
            }
            assert_eq!(script.next_user_prompt, Message::user("next question"));
        }
    }
}

fn add_history(conversation: &mut dyn Conversation) {
    for _ in 0..16 {
        conversation.set_next_prompt("question");
        conversation.record_turn("answer", &[], &[], None, None);
    }
}

static LOCAL_ATTEMPTS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

struct ChatCompactionBackend {
    script: Scripted,
    server_attempts: std::sync::atomic::AtomicUsize,
    submissions: std::sync::atomic::AtomicUsize,
    completed: Mutex<Option<Box<dyn crate::clients::conversation::Conversation>>>,
}

#[async_trait::async_trait]
impl Backend for ChatCompactionBackend {
    async fn run(
        &self,
        mut params: RunParams,
        interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        use crate::clients::agent::agent_loop::{loop_opts, run_agent_loop, test_ctx};
        use crate::conversation::compaction::LocalCompactionReason;
        use std::sync::atomic::Ordering;

        params
            .prepopulated_conversation
            .as_standard_mut()
            .unwrap()
            .set_local_summarizer(|_, _, _, _, _, _| {
                LOCAL_ATTEMPTS.fetch_add(1, Ordering::Relaxed);
                Box::pin(async {
                    Err(LocalCompactionReason::RequestFailed(
                        "injected failure".into(),
                    ))
                })
            });
        let prompt = params.prompt.clone();
        let mut ctx = test_ctx(params.cwd.clone());
        ctx.prepopulated_conversation = params.prepopulated_conversation.clone();
        ctx.params = params;
        let mut opts = loop_opts(None);
        opts.provider = "anthropic";
        let completed = run_agent_loop(
            self.script.clone().erase("chat-compaction"),
            &prompt,
            ctx,
            crate::clients::CancelToken::new(),
            opts,
            interactive,
        )
        .await?;
        if self.submissions.fetch_add(1, Ordering::Relaxed) == 0 {
            // No completed conversation reaches the executor on this submission.
            return Err(ClientError::Runtime {
                message: "injected post-loop failure".into(),
            });
        }
        *self.completed.lock().unwrap() = completed.conversation.clone();
        Ok(completed)
    }

    fn model(&self) -> &str {
        "chat-compaction"
    }
    fn name(&self) -> &'static str {
        "anthropic"
    }
    fn supports_compaction(&self) -> bool {
        true
    }

    async fn compact(
        &self,
        _: &[Message],
        _: &ResolvedRequestContext,
    ) -> Result<Option<CompactionResult>, ClientError> {
        self.server_attempts
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(None)
    }
}

#[tokio::test]
async fn chat_compaction_suppression_lasts_until_a_new_chat_but_allows_manual_compaction() {
    use crate::clients::agent::scripted::{bash_call, done_call};
    use crate::definition::ChatDefinition;
    use rig_core::completion::Usage;
    use rig_core::test_utils::MockStreamEvent as E;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let mut fixture = RunFixture::new(chat_gremlin());
    let store = fixture.gremlin.state.store_ref();
    let snapshot = store.read_checkpoint().unwrap();
    let mut state = snapshot.decode_object().unwrap();
    state.insert("kind".into(), json!("chat"));
    assert!(matches!(
        store
            .replace_checkpoint(snapshot.version(), &serde_json::to_vec(&state).unwrap())
            .unwrap(),
        crate::executor::state::contracts::CheckpointWrite::Applied
    ));
    fixture
        .gremlin
        .runtime_config
        .limits
        .compaction_threshold_tokens = std::num::NonZeroU64::new(10);
    let spec = "anthropic/executor-chat-compaction-lifetime";
    let model = ModelURI::parse(spec).unwrap();
    let backend = Arc::new(ChatCompactionBackend {
        script: Scripted::new((0..3).flat_map(|_| {
            [
                vec![
                    bash_call("warmup", "printf starting"),
                    E::final_response(Usage::new().input_tokens(10).output_tokens(1)),
                ],
                vec![
                    bash_call("read", "printf evidence"),
                    E::final_response(Usage::new().input_tokens(11).output_tokens(1)),
                ],
                vec![
                    E::text("The answer is ready."),
                    done_call("done", "finished"),
                    E::final_response(Usage::new().input_tokens(11).output_tokens(1)),
                ],
            ]
        })),
        server_attempts: AtomicUsize::new(0),
        submissions: AtomicUsize::new(0),
        completed: Mutex::new(None),
    });
    LOCAL_ATTEMPTS.store(0, Ordering::Relaxed);
    fixture.backend(spec, backend.clone());
    fixture.gremlin.definition = Box::new(ChatDefinition::new(
        "chat".into(),
        "chat.yaml".into(),
        model.clone(),
        "Answer the operator.".into(),
    ));

    // The first submission fails after disabling automatic compaction. Sharing
    // permission up front must preserve suppression without a CompletedRun.
    for (prompt, expected_attempts) in [(CHAT_A, 1), (CHAT_B, 1)] {
        let chat = fixture
            .gremlin
            .definition
            .as_any_mut()
            .unwrap()
            .downcast_mut::<ChatDefinition>()
            .unwrap();
        chat.set_pending(prompt, &model, "Answer the operator.", None);
        let node = fixture.gremlin.definition.next_stage().await.unwrap();
        let invocation = StageInvocation::enter(fixture.gremlin.id.as_str(), node.name(), "agent");
        let result = fixture.execute(&node, &invocation).await;
        if prompt == CHAT_A {
            assert_contains(
                result.unwrap_err().to_string(),
                "injected post-loop failure",
            );
            // Failed submissions have no persisted turn to resume after.
            fixture.gremlin.definition.goto("chat");
        } else {
            result.unwrap();
        }
        assert_eq!(
            backend.server_attempts.load(Ordering::Relaxed),
            expected_attempts
        );
        assert_eq!(LOCAL_ATTEMPTS.load(Ordering::Relaxed), expected_attempts);
    }
    assert_eq!(
        backend.script.requests().len(),
        6,
        "both submissions continue past their over-threshold tool response"
    );

    let mut conversation = backend.completed.lock().unwrap().take().unwrap();
    assert!(conversation
        .as_standard_mut()
        .unwrap()
        .compact(None, &CorrId::new().with_run("manual-chat-compaction"))
        .await
        .is_err());
    assert_eq!(
        backend.server_attempts.load(Ordering::Relaxed),
        2,
        "manual compaction ignores suppression"
    );
    assert_eq!(LOCAL_ATTEMPTS.load(Ordering::Relaxed), 2);

    fixture.gremlin.definition = Box::new(ChatDefinition::new(
        "chat".into(),
        "chat.yaml".into(),
        model.clone(),
        "Answer the operator.".into(),
    ));
    let chat = fixture
        .gremlin
        .definition
        .as_any_mut()
        .unwrap()
        .downcast_mut::<ChatDefinition>()
        .unwrap();
    chat.set_pending(CHAT_C, &model, "Answer the operator.", None);
    let node = fixture.gremlin.definition.next_stage().await.unwrap();
    let invocation = StageInvocation::enter(fixture.gremlin.id.as_str(), node.name(), "agent");
    fixture.execute(&node, &invocation).await.unwrap();
    assert_eq!(
        backend.server_attempts.load(Ordering::Relaxed),
        3,
        "a new chat permits automatic compaction again"
    );
    assert_eq!(LOCAL_ATTEMPTS.load(Ordering::Relaxed), 3);
    assert_eq!(backend.script.requests().len(), 9);
}

struct SubmissionBackend {
    requests: Mutex<Vec<Vec<Message>>>,
}

#[async_trait::async_trait]
impl Backend for SubmissionBackend {
    async fn run(
        &self,
        mut params: RunParams,
        _interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        let conversation = &mut params.prepopulated_conversation;
        conversation.install_task_prompt(&params.prompt);
        conversation.set_next_prompt(&params.prompt);
        if !self.requests.lock().unwrap().is_empty() {
            conversation.inject_operator("Keep the answer concise.");
        }
        conversation.set_request_context(ResolvedRequestContext {
            provider: self.name().into(),
            model: self.model().into(),
            usage_attribution: None,
            prompt_cache_key: None,
            system: None,
            tools: vec![],
            extra: None,
            temperature: None,
            max_tokens: Some(128),
        });
        let rendered = conversation.render_turn(false, None).await.unwrap();
        let mut messages = rendered.messages;
        messages.push(rendered.next_user_prompt);
        self.requests.lock().unwrap().push(messages);
        conversation.observe_prompt_tokens(Some(100));
        conversation.finalize(1, "submission reply", &[], None);
        Ok(CompletedRun {
            conversation: Some(params.prepopulated_conversation),
            ..serde_json::from_value(json!({
                "text_result": "submission reply", "token_usage": prompt_usage(100)
            }))
            .unwrap()
        })
    }

    fn model(&self) -> &str {
        "carried-chat"
    }
    fn name(&self) -> &'static str {
        "anthropic"
    }
    fn supports_compaction(&self) -> bool {
        true
    }
    async fn compact(
        &self,
        _: &[Message],
        _: &ResolvedRequestContext,
    ) -> Result<Option<CompactionResult>, ClientError> {
        Ok(Some(CompactionResult {
            block: Some(CompactionBlock {
                content: SUMMARY.into(),
                signature: "test-signature".into(),
                encrypted_content: None,
                tool_changes: None,
            }),
            input_tokens: None,
            output_tokens: None,
        }))
    }
}

#[tokio::test]
async fn chat_submissions_carry_observations_even_when_automatic_compaction_is_disabled() {
    use crate::definition::ChatDefinition;

    let mut fixture = RunFixture::new(chat_gremlin());
    let store = fixture.gremlin.state.store_ref();
    let snapshot = store.read_checkpoint().unwrap();
    let mut state = snapshot.decode_object().unwrap();
    state.insert("kind".into(), json!("chat"));
    assert!(matches!(
        store
            .replace_checkpoint(snapshot.version(), &serde_json::to_vec(&state).unwrap())
            .unwrap(),
        crate::executor::state::contracts::CheckpointWrite::Applied
    ));
    let spec = "anthropic/carried-chat";
    let model = ModelURI::parse(spec).unwrap();
    let backend = Arc::new(SubmissionBackend {
        requests: Mutex::new(Vec::new()),
    });
    fixture.backend(spec, backend.clone());
    let mut chat = ChatDefinition::new(
        "chat".into(),
        "chat.yaml".into(),
        model.clone(),
        "Answer the operator.".into(),
    );
    for (prompt, threshold) in [(CHAT_A, None), (CHAT_B, std::num::NonZeroU64::new(10))] {
        fixture
            .gremlin
            .runtime_config
            .limits
            .compaction_threshold_tokens = threshold;
        chat.set_pending(prompt, &model, "Answer the operator.", None);
        let node = chat.next_stage().await.unwrap();
        fixture.gremlin.definition = Box::new(chat.clone());
        let invocation = StageInvocation::enter(fixture.gremlin.id.as_str(), node.name(), "agent");
        fixture.execute(&node, &invocation).await.unwrap();
    }
    let requests = backend.requests.lock().unwrap();
    assert_eq!(
        requests.len(),
        2,
        "each submission makes one request without tools"
    );
    let text = serde_json::to_string(&requests[1]).unwrap();
    assert_contains(&text, SUMMARY);
    assert_eq!(text.matches(CHAT_B).count(), 1, "new task is sent once");
    assert_eq!(text.matches("Keep the answer concise.").count(), 1);
    assert!(!text.contains(CHAT_A), "earlier history was replaced");
}
