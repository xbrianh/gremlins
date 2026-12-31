use super::*;
use crate::clients::agent::agent_loop::{loop_opts, run_agent_loop, test_ctx};
use crate::clients::{
    conversation::Conversation, execution_input::InputRegistry, protocol::UsageStats,
};
use crate::definition::chat::ChatDefinition;
use rig_core::completion::Usage;
use rig_core::test_utils::MockStreamEvent as E;

#[tokio::test]
async fn chat_turn_fails_when_conversation_cannot_be_published() {
    let fixture = RunFixture::new(chat_gremlin().await);
    fixture.gremlin.arrange_agent_chat().await;
    let stage = "chat-0001";
    let scope = fixture
        .gremlin
        .begin_agent_conversation(stage)
        .await
        .unwrap();
    let mut conversation = test_ctx(None).prepopulated_conversation;
    conversation.set_next_prompt("Explain how conversation history is saved.");
    conversation.finalize(
        1,
        "Each completed turn is published as a conversation artifact.",
        &[],
        None,
    );

    let block = crate::executor::gremlin::block_checkpoint_writes(fixture.gremlin.id()).await;
    let result = fixture
        .gremlin
        .persist_agent_conversation(&scope, conversation.as_ref(), stage)
        .await;
    drop(block);
    let error = result.unwrap_err().to_string();
    assert!(
        error.contains("artifact://conversation/0001.json"),
        "{error}"
    );
}

pub(super) struct RequestBackend(Scripted);

impl RequestBackend {
    pub(super) fn requests(&self) -> Vec<rig_core::completion::CompletionRequest> {
        self.0.requests()
    }
}

#[async_trait::async_trait]
impl Backend for RequestBackend {
    async fn run(
        &self,
        params: RunParams,
        interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        let prompt = params.prompt.clone();
        let mut ctx = test_ctx(params.cwd.clone());
        ctx.prepopulated_conversation = params.prepopulated_conversation.clone();
        ctx.params = params;
        let mut opts = loop_opts(None);
        opts.provider = "openai";
        run_agent_loop(
            self.0.clone().erase("scripted-request"),
            &prompt,
            ctx,
            crate::clients::CancelToken::new(),
            opts,
            interactive,
        )
        .await
    }

    fn model(&self) -> &str {
        "scripted-request"
    }

    fn name(&self) -> &'static str {
        "openai"
    }
}

pub(super) fn request_backend(turns: usize) -> Arc<RequestBackend> {
    Arc::new(RequestBackend(Scripted::new((0..turns).map(|_| {
        vec![
            E::text("The answer is ready."),
            E::tool_call("done", "Done", json!({"summary": "finished"})),
            E::final_response(Usage::new()),
        ]
    }))))
}

pub(super) async fn execute_node(fixture: &mut RunFixture, node: &ExecutorStage) {
    let invocation =
        StageInvocation::enter(fixture.gremlin.id().as_str(), node.name(), "agent").await;
    fixture.execute(node, &invocation).await.unwrap();
}

pub(super) async fn chat_stages<'a>(
    fixture: &mut RunFixture,
    model: &ModelURI,
    prompts: impl IntoIterator<Item = &'a str>,
) -> Vec<ExecutorStage> {
    let mut chat = ChatDefinition::new("chat".into(), "chat.yaml".into(), model.clone());
    let mut stages = Vec::new();
    for prompt in prompts {
        chat.set_pending(
            prompt,
            model,
            "Answer the operator.",
            None,
            None,
            Vec::new(),
        )
        .unwrap();
        stages.push(chat.next_stage().await.unwrap());
    }
    // Execution uses the installed definition's chat-lifetime cache key.
    fixture.gremlin.set_fixture_definition(Box::new(chat));
    stages
}

fn captured_error() -> ClientError {
    ClientError::Runtime {
        message: CAPTURED.into(),
    }
}

async fn render_conversation(params: &mut RunParams) -> Vec<Message> {
    let conversation = &mut params.prepopulated_conversation;
    conversation.set_next_prompt(&params.prompt);
    let system = params.system_prompt.clone();
    let script = conversation.render_turn(system).await.unwrap();
    let mut messages = script.messages;
    messages.push(script.next_user_prompt);
    messages
}

fn emit_usage(params: &RunParams, usage: UsageStats) {
    emit_corr_event(
        &params.output_corr_id,
        EventKind::TokenUsage {
            last_prompt_tokens: usage.prompt_tokens,
            last_cached_input_tokens: usage.cached_input_tokens,
        },
    );
}

fn completed(text: &str, usage: Option<UsageStats>) -> CompletedRun {
    serde_json::from_value(json!({
        "text_result": text, "token_usage": usage
    }))
    .unwrap()
}

pub(super) enum UsageMode {
    Native(Option<InputRegistry>),
    Reported,
    Capture,
}

pub(super) struct UsageBackend {
    mode: UsageMode,
    outcome: Outcome,
    pub(super) baselines: Mutex<Vec<u64>>,
    pub(super) locals: Mutex<Vec<u64>>,
    pub(super) captured: Mutex<Option<RunParams>>,
}

impl UsageBackend {
    pub(super) fn new(mode: UsageMode, outcome: Outcome) -> Self {
        Self {
            mode,
            outcome,
            baselines: Mutex::default(),
            locals: Mutex::default(),
            captured: Mutex::default(),
        }
    }
}

#[async_trait::async_trait]
impl Backend for UsageBackend {
    async fn run(
        &self,
        mut params: RunParams,
        interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        if matches!(self.mode, UsageMode::Capture) {
            *self.captured.lock().unwrap() = Some(params);
            return Err(captured_error());
        }
        if let UsageMode::Native(inputs) = &self.mode {
            let inputs = inputs.as_ref();
            use crate::clients::agent::agent_loop::{loop_opts, run_agent_loop, test_ctx};
            use crate::clients::agent::task::TaskModelSelector;
            use crate::task_kind::{TaskKind, TaskModelKey};
            use rig_core::completion::Usage;
            use rig_core::test_utils::MockStreamEvent as E;
            assert!(params.defer_done, "executor owns native completion");
            record_tokens(&self.baselines, &params.usage_history);
            let first_turn = self.locals.lock().unwrap().is_empty();
            let correction = inputs.filter(|_| first_turn).map(|inputs| {
                let corr = &params.output_corr_id;
                let run = corr.run().unwrap();
                let invocation = corr.stage_run_id().unwrap();
                let (_, sender) = inputs
                    .resolve(run, invocation, corr.stage())
                    .expect("correction is pinned to this invocation A");
                sender
                    .try_send("correction-A".into(), SESSION_CHAT_CORRECTION.into())
                    .unwrap()
            });
            if !first_turn && inputs.is_some() {
                assert_correction_once(params.prepopulated_conversation.as_ref());
            }
            let stream = |tokens, tool, args| {
                vec![
                    E::tool_call(if tool == "Task" { "task" } else { "done" }, tool, args),
                    E::final_response(Usage::new().input_tokens(tokens)),
                ]
            };
            let done = |tokens| stream(tokens, "Done", json!({"summary": "finished"}));
            let mut turns = vec![done(if first_turn { 50 } else { 20 })];
            if first_turn {
                let args = json!({"kind": "Scout", "prompt": "inspect"});
                turns.insert(0, stream(100, "Task", args));
            }
            let model = Scripted::new(turns).erase("native-loop-test");
            let child = Scripted::new([done(30)]).erase("native-loop-child");
            use crate::clients::agent::task_models::sync_factory;
            let factory = sync_factory(move |_| Ok(task_model(child.clone())));
            let prompt = params.prompt.clone();
            let mut ctx = test_ctx(params.cwd.clone());
            ctx.prepopulated_conversation = params.prepopulated_conversation.clone();
            ctx.params = params;
            ctx.idle_timeout = 5.0;
            let models = [(TaskModelKey::Kind(TaskKind::Scout), "test/child".into())].into();
            ctx.params.task_models = TaskModelSelector::new(models, factory);
            let result = run_agent_loop(
                model,
                &prompt,
                ctx,
                crate::clients::CancelToken::new(),
                loop_opts(None),
                interactive,
            )
            .await?;
            if let Some(receipt) = correction {
                use crate::clients::execution_input::Delivery::Delivered;
                assert_eq!(receipt.await.unwrap(), Delivered);
                assert_correction_once(result.conversation.as_deref().unwrap());
            }
            let tokens = result.token_usage.as_ref().unwrap().prompt_tokens.unwrap();
            self.locals.lock().unwrap().push(tokens);
            return Ok(result);
        }
        let succeeds = matches!(self.outcome, Outcome::Success);
        if let UsageMode::Reported = self.mode {
            record_tokens(&self.baselines, &params.usage_history);
            let corr = &params.output_corr_id;
            // Live snapshots may be corrected or include Task usage. Only the
            // final request record is durable, as with the native stream guard.
            emit_usage(&params, prompt_usage(4));
            for (request, tokens, request_corr, agent, request_kind) in [
                ("outer", 6, corr.clone(), "[outer]", "chat"),
                ("task", 100, corr.clone().with_task("test"), "", "chat"),
                ("compaction", 200, corr.clone(), "", "compaction"),
            ] {
                let usage = prompt_usage(tokens);
                emit_usage(&params, usage.clone());
                emit_corr_event(
                    &request_corr,
                    EventKind::ModelCallUsage {
                        usage: serde_json::from_value(json!({
                            "request_id": format!("{}-{request}", corr.stage_run_id().unwrap()),
                            "provider": "anthropic", "model": self.model(),
                            "agent_id": agent, "request_kind": request_kind,
                            "reported": true, "completed": succeeds, "raw": {}, "usage": usage
                        }))
                        .unwrap(),
                    },
                );
            }
        }
        if !succeeds {
            return Err(captured_error());
        }
        render_conversation(&mut params).await;
        let conversation = &mut params.prepopulated_conversation;
        conversation.finalize(1, "session_chat reply", &[], None);
        Ok(CompletedRun {
            finish_reason: None,
            conversation: Some(params.prepopulated_conversation),
            ..completed("session_chat reply", Some(prompt_usage(6)))
        })
    }

    fn model(&self) -> &str {
        "usage-test"
    }

    fn name(&self) -> &'static str {
        "unknown"
    }
}

pub(super) const SESSION_CHAT_CORRECTION: &str = "Use the corrected cobalt lighthouse coordinates.";

fn record_tokens(target: &Mutex<Vec<u64>>, history: &[crate::events::ModelCallUsage]) {
    let tokens = history
        .iter()
        .filter_map(|record| record.usage.prompt_tokens)
        .sum();
    target.lock().unwrap().push(tokens);
}

fn assert_correction_once(conversation: &dyn Conversation) {
    let history = serde_json::to_string(&conversation.messages()).unwrap();
    assert_eq!(history.matches(SESSION_CHAT_CORRECTION).count(), 1);
}

#[derive(Default)]
pub(super) struct ChatCancellationBackend {
    pub(super) requests: Mutex<Vec<(String, Vec<Message>)>>,
    pub(super) started: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl Backend for ChatCancellationBackend {
    async fn run(
        &self,
        mut params: RunParams,
        _interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        assert!(
            params.defer_done,
            "session_chat completion belongs to executor"
        );
        let messages = render_conversation(&mut params).await;
        let request = (params.prompt.clone(), messages);
        self.requests.lock().unwrap().push(request);
        let conversation = &mut params.prepopulated_conversation;
        if params.label == "chat-0001" {
            conversation.set_preserve_reasoning(true);
            let text = "A: the cobalt lighthouse is recorded";
            use rig_core::completion::message::{AssistantContent, Reasoning};
            let signed =
                AssistantContent::Reasoning(Reasoning::new("A: distinctive private reasoning"))
                    .with_native(json!({
                        "type": "thinking", "thinking": "A: distinctive private reasoning",
                        "signature": "A-signed-reasoning-do-not-change"
                    }));
            let AssistantContent::Reasoning(reasoning) = signed else {
                unreachable!()
            };
            conversation.finalize(1, text, &[reasoning], None);
            return Ok(CompletedRun {
                finish_reason: None,
                conversation: Some(params.prepopulated_conversation),
                ..completed(text, None)
            });
        }
        Err(if let Some(cancel_token) = &params.cancel_token {
            self.started.notify_one();
            cancel_token.cancelled().await;
            ClientError::Cancelled
        } else {
            captured_error()
        })
    }

    fn model(&self) -> &str {
        ""
    }
}

#[derive(Clone, Copy)]
pub(super) enum Outcome {
    Success,
    Failure,
}
