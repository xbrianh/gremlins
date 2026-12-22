use super::{pipeline_conversation_uri, pipeline_history, run_agent};
use crate::artifacts::uri::Uri;
use crate::builders::agent::AgentBuilder;
use crate::clients::backend::{Backend, ClientError, RunParams};
use crate::clients::client::install_test_backend;
use crate::clients::protocol::CompletedRun;
use crate::clients::InteractiveSession;
use crate::definition::StaticDefinition;
use crate::executor::chat_conversation::conversation_to_json;
use crate::executor::stage_boundary::StageInvocation;
use crate::executor::state::contracts::StateStore;
use crate::executor::state::FileSystemStateStore;
use crate::executor::test_harness::GremlinBuilder;
use crate::executor::RunError;
use crate::model_uri::ModelURI;
use rig_core::completion::Message;
use serde_json::json;
use std::sync::{Arc, Mutex};

#[tokio::test]
async fn saved_agent_history_is_isolated_by_stage_and_structural_iteration() {
    let store = FileSystemStateStore::create("gr-agent-resume", &Default::default(), true).unwrap();
    let saved = pipeline_conversation_uri("1~outer~2~inner~3", "outer/inner/check");
    store
        .write_bound_bytes(
            &Uri::parse(&saved).unwrap(),
            conversation_to_json(&[Message::user("saved execution only")], None)
                .unwrap()
                .as_bytes(),
        )
        .await
        .unwrap();

    let messages = pipeline_history(&store, &saved).await.unwrap().unwrap();
    assert!(serde_json::to_string(&messages)
        .unwrap()
        .contains("saved execution only"));

    for (scope, stage) in [
        ("1~outer~2~inner~3", "outer/inner/other"),
        ("1~outer~2~inner~4", "outer/inner/check"),
        ("1~outer~3~inner~3", "outer/inner/check"),
        ("1~outer~2~inner~3", "different/inner/check"),
    ] {
        let uri = pipeline_conversation_uri(scope, stage);
        assert_ne!(uri, saved);
        assert!(pipeline_history(&store, &uri).await.unwrap().is_none());
    }
}

#[tokio::test]
async fn long_structural_paths_can_save_and_reload_checkpoints() {
    let store = FileSystemStateStore::create("gr-agent-long", &Default::default(), true).unwrap();
    let name = "a".repeat(40);
    let path = format!("{name}/{name}/{name}");
    let uri = pipeline_conversation_uri("1", &path);
    store
        .write_bound_bytes(
            &Uri::parse(&uri).unwrap(),
            conversation_to_json(&[Message::user("saved")], None)
                .unwrap()
                .as_bytes(),
        )
        .await
        .unwrap();
    assert!(
        pipeline_history(&store, &pipeline_conversation_uri("1", &path))
            .await
            .unwrap()
            .is_some()
    );
    assert_ne!(uri, pipeline_conversation_uri("2", &path));
    assert_ne!(uri, pipeline_conversation_uri("1", &(path + "b")));
}

#[tokio::test]
async fn unsaved_agent_execution_starts_without_history() {
    let store =
        FileSystemStateStore::create("gr-agent-unsaved", &Default::default(), true).unwrap();
    let uri = pipeline_conversation_uri("1~loop~2", "loop/build");
    assert!(pipeline_history(&store, &uri).await.unwrap().is_none());
    store
        .write_bound_bytes(
            &Uri::parse(&uri).unwrap(),
            conversation_to_json(&[], None).unwrap().as_bytes(),
        )
        .await
        .unwrap();
    assert!(pipeline_history(&store, &uri).await.unwrap().is_none());
    store
        .write_bound_bytes(&Uri::parse(&uri).unwrap(), b"invalid")
        .await
        .unwrap();
    assert!(pipeline_history(&store, &uri).await.is_err());
}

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
            .render_turn(false, params.system_prompt.clone())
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

fn pipeline_cursor(path: &str) -> serde_json::Value {
    if path.is_empty() {
        return serde_json::Value::Null;
    }
    let mut names = path.rsplit('/');
    let leaf = json!({"name": names.next().unwrap(), "type": "agent", "done": false});
    names.fold(leaf, |child, name| {
        json!({
            "name": name, "type": "sequence", "done": false,
            "child_index": 0, "iteration": 1, "child": child
        })
    })
}

async fn interrupted_pipeline_resume(save: bool, scoped: bool, stale: bool) {
    let stage_path = if scoped { "outer/inner/check" } else { "" };
    let spec = format!("anthropic/agent-resume-{save}-{scoped}-{stale}");
    let backend = Arc::new(InterruptBackend {
        save,
        requests: Mutex::new(Vec::new()),
    });
    install_test_backend(
        &ModelURI::parse(&spec).unwrap().to_string(),
        backend.clone(),
    );
    let stage = AgentBuilder::new("check")
        .prompt("Review the same cobalt lighthouse input")
        .build()
        .unwrap();
    let (_sandbox, mut gremlin) = GremlinBuilder::new([stage.clone()]).model(&spec).build();
    let node = StaticDefinition::stub().convert_stage(stage.clone());
    {
        let store = gremlin.state.store_ref();
        let snapshot = store.read_checkpoint().expect("read fixture checkpoint");
        let mut candidate = snapshot.decode_object().expect("decode fixture checkpoint");
        candidate.insert("attempt".into(), json!("review-old"));
        candidate.insert("cursor".into(), pipeline_cursor(stage_path));
        let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(snapshot.version(), &bytes)
                .expect("replace fixture checkpoint"),
            crate::executor::state::contracts::CheckpointWrite::Applied,
        );
    }
    gremlin.loop_iter = "1~outer~2~inner~3".into();
    let uri = pipeline_conversation_uri(&gremlin.loop_iter, stage_path);
    if stale {
        gremlin
            .state
            .store_ref()
            .write_bound_bytes(
                &Uri::parse(&uri).unwrap(),
                conversation_to_json(&[Message::user("obsolete checkpoint")], None)
                    .unwrap()
                    .as_bytes(),
            )
            .await
            .unwrap();
    }
    gremlin.cancel_token = Some(crate::clients::cancel::CancelToken::new());
    let invocation = StageInvocation::enter(gremlin.id.as_str(), "outer/inner/check", "agent");
    let result = run_agent(&node, &mut gremlin, &invocation, None, None).await;
    if save {
        assert!(matches!(result, Err(RunError::Cancelled)), "{result:?}");
    } else {
        assert!(result.is_err(), "interruption must not complete the stage");
    }

    gremlin.retire_fixture().await;
    let mut reopened = GremlinBuilder::new([stage])
        .model(&spec)
        .reconstruct(&gremlin, gremlin.project_root.clone());
    reopened.runtime_config = gremlin.runtime_config.clone();
    reopened.loop_iter = gremlin.loop_iter.clone();
    gremlin = reopened;
    let persisted = pipeline_history(gremlin.state.store_ref(), &uri)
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
            .state
            .store_ref()
            .write_bound_bytes(
                &Uri::parse(&uri).unwrap(),
                conversation_to_json(&[Message::user("obsolete checkpoint")], None)
                    .unwrap()
                    .as_bytes(),
            )
            .await
            .unwrap();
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
        gremlin.loop_iter = scope.into();
        {
            let store = gremlin.state.store_ref();
            let snapshot = store.read_checkpoint().expect("read fixture checkpoint");
            let mut candidate = snapshot.decode_object().expect("decode fixture checkpoint");
            candidate.insert("attempt".into(), json!("review-new"));
            candidate.insert(
                "cursor".into(),
                pipeline_cursor(if scoped { path } else { "" }),
            );
            let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
            assert_eq!(
                store
                    .replace_checkpoint(snapshot.version(), &bytes)
                    .expect("replace fixture checkpoint"),
                crate::executor::state::contracts::CheckpointWrite::Applied,
            );
        }
        let invocation = StageInvocation::enter(gremlin.id.as_str(), "outer/inner/check", "agent");
        let error = run_agent(&node, &mut gremlin, &invocation, None, None)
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
