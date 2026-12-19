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
            capture: UsageBackend::new(UsageMode::Capture, CmdOutcome::Success),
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
