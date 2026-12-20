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
        _instructions: Option<&str>,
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
async fn chat_auto_compaction_policy_survives_clone_but_not_subagents() {
    const ENV: &str = "GREMLINS_COMPACTION_THRESHOLD_TOKENS";
    for (env, expected) in [
        (None, [false, false, true, true]),
        (Some("1000"), [false; 4]),
        (Some("10"), [true; 4]),
    ] {
        let mut fixture = RunFixture::with_state(true, json!({}));
        let limits = &mut fixture.gremlin.runtime_config.limits;
        limits.compaction_threshold_tokens = 5;
        limits.max_prompt_bytes = 16_384;
        limits.max_tool_output_bytes = 1024;
        fixture.gremlin.env.remove(ENV);
        if let Some(value) = env {
            fixture.gremlin.env.insert(ENV.into(), value.into());
        }
        let backend = Arc::new(CompactionBackend {
            capture: UsageBackend::new(UsageMode::Capture, Outcome::Success),
        });
        fixture.backend("anthropic/compaction-table", backend.clone());
        assert_contains(fixture.run(1).await.unwrap_err().to_string(), CAPTURED);
        let params = backend.capture.captured.lock().unwrap().take().unwrap();
        let parent = params.prepopulated_conversation;
        let clone = parent.clone_box();
        let child = parent.spawn_child("child prompt");
        let fork = parent.fork();
        for ((name, mut conversation), should_compact) in [
            ("parent", parent),
            ("clone", clone),
            ("child", child),
            ("fork", fork),
        ]
        .into_iter()
        .zip(expected)
        {
            // Fork and child intentionally clear their inherited request context.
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
            for _ in 0..16 {
                conversation.set_next_prompt("question");
                conversation.record_turn("answer", &[], &[], Some(100), None);
            }
            conversation.set_next_prompt("next question");
            let mut history = conversation.messages();
            assert_eq!(history.pop(), Some(Message::user("next question")));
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
                    "env={env:?}, {name}: summary replaces the full transcript"
                );
                assert_eq!(
                    script.next_user_prompt,
                    Message::user("next question"),
                    "env={env:?}, {name}: task reminder precedes the pending question"
                );
            } else {
                assert_eq!(script.messages, history, "env={env:?}, {name}: history");
                assert_eq!(script.next_user_prompt, Message::user("next question"));
            }
        }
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
            .set_local_summarizer(|_, _, _, _, _, _, _| {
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
        _: Option<&str>,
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

    let mut fixture = RunFixture::with_state(true, json!({}));
    fixture
        .gremlin
        .env
        .insert("GREMLINS_COMPACTION_THRESHOLD_TOKENS".into(), "10".into());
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
        .compact(
            None,
            None,
            &CorrId::new().with_run("manual-chat-compaction")
        )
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
