use super::*;
use crate::clients::agent::agent_loop::{loop_opts, run_agent_loop, test_ctx};
use crate::definition::chat::ChatDefinition;
use rig_core::completion::Usage;
use rig_core::test_utils::MockStreamEvent as E;

struct RequestBackend(Scripted);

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
            self.0.clone().erase("cache-lifetime"),
            &prompt,
            ctx,
            crate::clients::CancelToken::new(),
            opts,
            interactive,
        )
        .await
    }

    fn model(&self) -> &str {
        "cache-lifetime"
    }

    fn name(&self) -> &'static str {
        "openai"
    }
}

fn request_backend(turns: usize) -> Arc<RequestBackend> {
    Arc::new(RequestBackend(Scripted::new((0..turns).map(|_| {
        vec![
            E::text("The answer is ready."),
            E::tool_call("done", "Done", json!({"summary": "finished"})),
            E::final_response(Usage::new()),
        ]
    }))))
}

async fn execute_node(fixture: &mut RunFixture, node: &ExecutorStage) {
    let invocation = StageInvocation::enter(fixture.gremlin.id.as_str(), node.name(), "agent");
    fixture.execute(node, &invocation, "").await.unwrap();
}

async fn submit(fixture: &mut RunFixture, prompt: &str, model: &ModelURI) {
    let chat = fixture
        .gremlin
        .definition
        .as_any_mut()
        .unwrap()
        .downcast_mut::<ChatDefinition>()
        .unwrap();
    chat.set_pending(prompt, model, "Answer the operator.", None);
    let node = fixture.gremlin.definition.next_stage().await.unwrap();
    execute_node(fixture, &node).await;
}

#[tokio::test]
async fn request_cache_key_survives_chat_submissions_but_not_new_chats() {
    let mut fixture = RunFixture::with_state(true, json!({}));
    let spec = "openai/executor-chat-cache-lifetime";
    let model = ModelURI::parse(spec).unwrap();
    let backend = request_backend(3);
    fixture.backend(spec, backend.clone());
    fixture.gremlin.definition = Box::new(ChatDefinition::new(
        "chat".into(),
        "chat.yaml".into(),
        model.clone(),
        "Answer the operator.".into(),
    ));

    submit(&mut fixture, CHAT_A, &model).await;
    submit(&mut fixture, CHAT_B, &model).await;
    let requests = backend.0.requests();
    assert_eq!(requests.len(), 2, "one request per submission");
    let first = requests[0].options.cache_key.as_deref().unwrap();
    assert!(!first.is_empty());
    assert_eq!(requests[1].options.cache_key.as_deref(), Some(first));

    // Keep the executor and model, but replace the chat lifetime.
    fixture.gremlin.definition = Box::new(ChatDefinition::new(
        "chat".into(),
        "chat.yaml".into(),
        model.clone(),
        "Answer the operator.".into(),
    ));
    submit(&mut fixture, CHAT_C, &model).await;
    let requests = backend.0.requests();
    assert_eq!(requests.len(), 3);
    let fresh = requests[2].options.cache_key.as_deref().unwrap();
    assert!(!fresh.is_empty());
    assert_ne!(fresh, first);
}

#[tokio::test]
async fn request_cache_key_is_fresh_for_each_nonchat_stage_invocation() {
    let mut fixture = RunFixture::with_state(false, json!({}));
    let spec = "openai/executor-stage-cache-lifetime";
    let backend = request_backend(2);
    fixture.backend(spec, backend.clone());
    let node = StaticDefinition::stub().convert_stage(
        AgentBuilder::new("repeated-stage")
            .prompt("Answer the question.")
            .model(ModelURI::parse(spec).unwrap())
            .build()
            .unwrap(),
    );
    execute_node(&mut fixture, &node).await;
    execute_node(&mut fixture, &node).await;

    let requests = backend.0.requests();
    assert_eq!(requests.len(), 2, "one request per invocation");
    let first = requests[0].options.cache_key.as_deref().unwrap();
    let second = requests[1].options.cache_key.as_deref().unwrap();
    assert!(!first.is_empty());
    assert!(!second.is_empty());
    assert_ne!(first, second);
}
