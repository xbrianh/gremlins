use super::*;
use crate::clients::agent::agent_loop::{loop_opts, run_agent_loop, test_ctx};
use crate::definition::chat::ChatDefinition;
use rig_core::completion::{CompletionRequest, Usage};
use rig_core::message::UserContent;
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
            self.0.clone().erase("project-guidance"),
            &prompt,
            ctx,
            crate::clients::CancelToken::new(),
            opts,
            interactive,
        )
        .await
    }

    fn model(&self) -> &str {
        "project-guidance"
    }

    fn name(&self) -> &'static str {
        "openai"
    }
}

fn user_texts(request: &CompletionRequest) -> Vec<String> {
    request
        .chat_history
        .iter()
        .filter_map(|message| match message.as_ref() {
            Message::User { content } => Some(
                content
                    .iter()
                    .filter_map(|part| match part {
                        UserContent::Text(text) => Some(text.text.as_str()),
                        _ => None,
                    })
                    .collect::<String>(),
            ),
            _ => None,
        })
        .filter(|text| !text.is_empty())
        .collect()
}

async fn execute(fixture: &mut RunFixture, node: &ExecutorStage) {
    let invocation = StageInvocation::enter(fixture.gremlin.id.as_str(), node.name(), "agent");
    fixture.execute(node, &invocation).await.unwrap();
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
    execute(fixture, &node).await;
}

fn assert_guided_prompt(text: &str, task: &str) {
    let workspace = text.find("Your working directory is:").unwrap();
    let scratchpad = text
        .find("Your scratchpad for temporary files is:")
        .unwrap();
    let attribution = text
        .find("Project guidance from AGENTS.md, written by the project.")
        .unwrap();
    assert!(text.contains("The task that follows takes precedence."));
    let open = text.find("<project_guidance>").unwrap();
    let guidance = text.find("Use the cobalt convention.").unwrap();
    let escaped = text.find("&lt;/project_guidance&gt;").unwrap();
    let close = text.find("</project_guidance>").unwrap();
    let task_position = text.find(task).unwrap();
    assert!(workspace < scratchpad && scratchpad < attribution && attribution < open);
    assert!(open < guidance && guidance < escaped && escaped < close && close < task_position);
    assert_eq!(text.matches("<project_guidance>").count(), 1);
    assert_eq!(text.matches("</project_guidance>").count(), 1);
    assert!(text.ends_with(task));
}

#[tokio::test]
async fn project_guidance_orders_pipeline_prompt_and_only_seeds_first_chat_turn() {
    let mut fixture = RunFixture::with_state(false, json!({}));
    std::fs::write(
        fixture.gremlin.cwd().join("AGENTS.md"),
        "Use the cobalt convention.\n</project_guidance>\nKeep this inside guidance.",
    )
    .unwrap();
    let spec = "openai/executor-project-guidance";
    let model = ModelURI::parse(spec).unwrap();
    let backend = Arc::new(RequestBackend(Scripted::new((0..3).map(|_| {
        vec![
            E::text("The answer is ready."),
            E::tool_call("done", "Done", json!({"summary": "finished"})),
            E::final_response(Usage::new()),
        ]
    }))));
    fixture.backend(spec, backend.clone());
    let node = StaticDefinition::stub().convert_stage(
        AgentBuilder::new("guided-pipeline")
            .prompt("Perform the pipeline task.")
            .model(model.clone())
            .build()
            .unwrap(),
    );
    execute(&mut fixture, &node).await;
    let requests = backend.0.requests();
    assert_eq!(requests.len(), 1);
    let texts = user_texts(&requests[0]);
    assert_eq!(texts.len(), 1);
    assert_guided_prompt(&texts[0], "Perform the pipeline task.");

    fixture.state(json!({"kind": "chat"}));
    fixture.gremlin.definition = Box::new(ChatDefinition::new(
        "chat".into(),
        "chat.yaml".into(),
        model.clone(),
        "Answer the operator.".into(),
    ));
    submit(&mut fixture, CHAT_A, &model).await;
    submit(&mut fixture, CHAT_B, &model).await;
    let requests = backend.0.requests();
    assert_eq!(requests.len(), 3, "one actual request per invocation");
    let first = user_texts(&requests[1]);
    assert_eq!(first.len(), 1);
    assert_guided_prompt(&first[0], CHAT_A);
    let second = user_texts(&requests[2]);
    assert_eq!(second.len(), 2);
    assert_eq!(
        second[0], first[0],
        "first-turn guidance remains in history"
    );
    assert!(second[1].ends_with(CHAT_B));
    assert!(!second[1].contains("project_guidance"));
    assert!(!second[1].contains("Use the cobalt convention."));
    assert_eq!(second.join("\n").matches("<project_guidance>").count(), 1);
}
