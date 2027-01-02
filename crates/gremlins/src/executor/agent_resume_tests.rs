use super::run_agent;
use crate::builders::agent::AgentBuilder;
use crate::clients::backend::{Backend, ClientError, RunParams};
use crate::clients::client::install_test_backend;
use crate::clients::protocol::CompletedRun;
use crate::clients::InteractiveSession;
use crate::definition::StaticDefinition;
use crate::executor::stage_boundary::StageInvocation;
use crate::executor::test_harness::GremlinBuilder;
use crate::executor::RunError;
use crate::model_uri::ModelURI;
use rig_core::completion::Message;
use serde_json::json;
use std::sync::{Arc, Mutex};

#[derive(Debug, PartialEq)]
struct Request {
    prompt: String,
    system_prompt: Option<String>,
    history: serde_json::Value,
    rendered: serde_json::Value,
}

struct InterruptBackend {
    save: bool,
    requests: Mutex<Vec<Request>>,
}

#[async_trait::async_trait]
impl Backend for InterruptBackend {
    async fn run(
        &self,
        mut params: RunParams,
        _interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        assert!(params.defer_done, "native completion belongs to executor");
        let conversation = &mut params.prepopulated_conversation;
        let history = serde_json::to_value(conversation.messages()).unwrap();
        conversation.set_next_prompt(&params.prompt);
        let script = conversation
            .render_turn(params.system_prompt.clone())
            .await
            .unwrap();
        let mut rendered = script.messages;
        rendered.push(script.next_user_prompt);
        let first = {
            let mut requests = self.requests.lock().unwrap();
            requests.push(Request {
                prompt: params.prompt,
                system_prompt: params.system_prompt,
                history,
                rendered: serde_json::to_value(rendered).unwrap(),
            });
            requests.len() == 1
        };
        if !first {
            return Err(ClientError::Runtime {
                message: "resume request captured".into(),
            });
        }
        params.cancel_token.as_ref().unwrap().cancel();
        if !self.save {
            return Err(ClientError::Cancelled);
        }
        conversation.finalize(1, "interrupted execution checkpoint", &[], None);
        Ok(CompletedRun {
            finish_reason: None,
            conversation: Some(params.prepopulated_conversation),
            ..serde_json::from_value(json!({"exit_code": 0, "text_result": "checkpoint"})).unwrap()
        })
    }

    fn model(&self) -> &str {
        ""
    }
}

async fn interrupted_pipeline_resume(save: bool, scoped: bool, stale: bool) {
    let stage_path = if scoped { "outer/inner/check" } else { "" };
    let spec = format!("anthropic/agent-resume-{save}-{scoped}-{stale}");
    let backend = Arc::new(InterruptBackend {
        save,
        requests: Mutex::new(Vec::new()),
    });
    let stage = AgentBuilder::new("check")
        .prompt("Review the same cobalt lighthouse input")
        .build()
        .unwrap();
    let (_sandbox, mut gremlin) = GremlinBuilder::new([stage.clone()])
        .model(&spec)
        .build()
        .await;
    install_test_backend(
        &ModelURI::parse(&spec).unwrap().to_string(),
        backend.clone(),
    );
    let node = StaticDefinition::stub().convert_stage(stage.clone());
    gremlin
        .arrange_agent_attempt_cursor("review-old", "1~outer~2~inner~3", stage_path)
        .await;
    if stale {
        gremlin
            .arrange_agent_conversation(
                &gremlin.loop_iter,
                stage_path,
                &[Message::user("obsolete checkpoint")],
            )
            .await;
    }
    gremlin.cancel_token = Some(crate::clients::cancel::CancelToken::new());
    let invocation =
        StageInvocation::enter(gremlin.id().as_str(), "outer/inner/check", "agent").await;
    let result = run_agent(&node, &mut gremlin, &invocation).await;
    if save {
        assert!(matches!(result, Err(RunError::Cancelled)), "{result:?}");
    } else {
        assert!(result.is_err(), "interruption must not complete the stage");
    }

    gremlin.retire_fixture().await;
    let mut reopened = GremlinBuilder::new([stage])
        .model(&spec)
        .reconstruct(&gremlin, gremlin.project_root.clone())
        .await;
    reopened.runtime_config = gremlin.runtime_config.clone();
    reopened.loop_iter = gremlin.loop_iter.clone();
    gremlin = reopened;
    let persisted = gremlin
        .agent_fixture_history(&gremlin.loop_iter, stage_path)
        .await
        .unwrap();
    assert_eq!(persisted.is_some(), save && scoped);
    if let Some(messages) = &persisted {
        assert!(serde_json::to_string(messages)
            .unwrap()
            .contains("interrupted execution checkpoint"));
    }
    if !scoped {
        // Legacy unscoped checkpoints must not leak into an unscoped resume.
        gremlin
            .arrange_agent_conversation(
                &gremlin.loop_iter,
                stage_path,
                &[Message::user("obsolete checkpoint")],
            )
            .await;
    }
    gremlin.cancel_token = None;
    // Dispatch has already consumed this leaf's frames, but resume is active.
    gremlin.resume_cursor = Some(json!([]));
    for (scope, path) in [
        ("1~outer~2~inner~3", stage_path),
        ("1~outer~2~inner~3", "outer/inner/other"),
        ("1~outer~2~inner~4", "outer/inner/check"),
        ("1~outer~3~inner~3", "outer/inner/check"),
        ("1~outer~2~inner~3", "different/inner/check"),
    ] {
        gremlin
            .arrange_agent_attempt_cursor("review-new", scope, if scoped { path } else { "" })
            .await;
        let invocation =
            StageInvocation::enter(gremlin.id().as_str(), "outer/inner/check", "agent").await;
        let error = run_agent(&node, &mut gremlin, &invocation)
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("resume request captured"),
            "{error}"
        );
    }
    let requests = backend.requests.lock().unwrap();
    assert_eq!(requests.len(), 6);
    assert_eq!(requests[0].history, json!([Message::user("")]));
    if save && scoped {
        let mut expected = persisted.unwrap();
        expected.push(Message::user(""));
        assert_eq!(requests[1].history, serde_json::to_value(expected).unwrap());
        assert!(requests[1]
            .rendered
            .to_string()
            .contains("interrupted execution checkpoint"));
        assert_eq!(requests[1].prompt, requests[0].prompt);
        assert_eq!(requests[1].system_prompt, requests[0].system_prompt);
    } else {
        assert_eq!(
            requests[1], requests[0],
            "unsaved resume must rerun the same inputs"
        );
    }
    assert!(requests
        .iter()
        .all(|request| !request.rendered.to_string().contains("obsolete checkpoint")));
    for request in &requests[2..] {
        assert_eq!(
            request.history, requests[0].history,
            "unrelated structural execution inherited history"
        );
        assert!(!request
            .rendered
            .to_string()
            .contains("interrupted execution checkpoint"));
    }
}

#[tokio::test]
async fn run_agent_resumes_saved_interruption_at_same_structural_execution() {
    interrupted_pipeline_resume(true, true, false).await;
}

#[tokio::test]
async fn run_agent_reruns_unsaved_interruption_with_same_inputs() {
    interrupted_pipeline_resume(false, true, false).await;
}

#[tokio::test]
async fn fresh_unsaved_attempt_clears_old_history_before_ordinary_resume() {
    interrupted_pipeline_resume(false, true, true).await;
}

#[tokio::test]
async fn missing_cursor_does_not_save_or_resume_pipeline_history() {
    interrupted_pipeline_resume(true, false, false).await;
}
