use super::*;
use crate::builders::agent::AgentBuilder;
use crate::clients::agent::agent_loop::{loop_opts, run_agent_loop, test_ctx};
use crate::clients::agent::scripted::{done, task_call, usage, Scripted, Step};
use crate::clients::agent::task::{TaskModel, TaskModelSelector};
use crate::clients::agent::task_models::sync_factory;
use crate::clients::backend::Backend;
use crate::clients::client::install_test_backend;
use crate::clients::protocol::CompletedRun;
use crate::clients::InteractiveSession;
use crate::events::{CorrId, Recv};
use crate::executor::stage_boundary::StageInvocation;
use crate::executor::test_harness::GremlinBuilder;
use serde_json::Value;
use std::sync::Arc;
use tokio::sync::Notify;

struct TaskBackend {
    parent: Scripted,
    child: Scripted,
}

#[async_trait::async_trait]
impl Backend for TaskBackend {
    async fn run(
        &self,
        params: RunParams,
        interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        let child = self.child.clone().erase("accounting-child");
        let factory = sync_factory(move |_| {
            Ok(TaskModel {
                model: child.clone(),
                backend: None,
                temperature: None,
                max_tokens: None,
                extra: None,
                preserve_reasoning: None,
            })
        });
        let prompt = params.prompt.clone();
        let mut ctx = test_ctx(params.cwd.clone());
        ctx.prepopulated_conversation = params.prepopulated_conversation.clone();
        ctx.params = params;
        ctx.params.task_models = TaskModelSelector::new(
            [(TaskKind::Scout, "test/accounting-child".into())].into(),
            factory,
        );
        run_agent_loop(
            self.parent.clone().erase("accounting-parent"),
            &prompt,
            ctx,
            crate::clients::CancelToken::new(),
            loop_opts(None),
            interactive,
        )
        .await
    }

    fn model(&self) -> &str {
        "task-accounting-regression"
    }
}

#[tokio::test]
async fn native_task_usage_commits_before_gated_parent_completes() {
    let stage = AgentBuilder::new("task-accounting")
        .prompt("delegate inspection")
        .build()
        .unwrap();
    let (_sandbox, mut gremlin) = GremlinBuilder::new([stage])
        .model("cmd/run-agent-old-default")
        .build();
    let child_started = Arc::new(Notify::new());
    let child_release = Arc::new(Notify::new());
    let parent_started = Arc::new(Notify::new());
    let parent_release = Arc::new(Notify::new());
    let backend = Arc::new(TaskBackend {
        parent: Scripted::steps([
            vec![Step::Events(vec![
                task_call("inspect", "Scout", "inspect the workspace"),
                usage(100),
            ])],
            vec![
                Step::Wait {
                    started: parent_started.clone(),
                    release: parent_release.clone(),
                },
                Step::Events(done(50)),
            ],
        ]),
        child: Scripted::steps([vec![
            Step::Wait {
                started: child_started.clone(),
                release: child_release.clone(),
            },
            Step::Events(done(30)),
        ]]),
    });
    let spec = "anthropic/native-task-accounting-regression";
    install_test_backend(&ModelURI::parse(spec).unwrap().to_string(), backend.clone());
    gremlin.model_override = Some(spec.into());
    let mut node = super::tests::chat_node(1, "delegate inspection").await;
    let ExecutorStage::Agent { model, .. } = &mut node else {
        unreachable!()
    };
    *model = Some(ModelURI::parse(spec).unwrap());
    let invocation = StageInvocation::enter(gremlin.id.as_str(), node.name(), "agent");
    let path = gremlin.state.state_dir();
    let expected_corr = CorrId::new().with_run(gremlin.id.as_str());
    let (_guard, mut rx) = crate::events::subscribe_run(gremlin.id.as_str());
    let observe = async {
        // This gate can only be reached through the parent's real Task call.
        child_started.notified().await;
        assert_eq!(backend.parent.requests().len(), 1);
        assert_eq!(backend.child.requests().len(), 1);
        child_release.notify_one();
        parent_started.notified().await;
        // Parent is now waiting on its next stream, not returning to the
        // executor's end-of-stage flush. Only the live collector can commit.
        let mut child_usage_seen = false;
        loop {
            let Recv::Event(event) = rx.recv().await else {
                panic!("accounting subscription closed or lagged");
            };
            match event.kind() {
                EventKind::ModelCallUsage { usage } if event.corr_id().task().is_some() => {
                    assert_eq!(usage.usage.prompt_tokens, Some(30));
                    child_usage_seen = true;
                }
                EventKind::UsageCommitted {} if child_usage_seen => {
                    assert_eq!(event.corr_id(), &expected_corr);
                    let state: Value =
                        serde_json::from_slice(&std::fs::read(path.join("state.json")).unwrap())
                            .unwrap();
                    if state["token_usage"]["prompt_tokens"] != 130 {
                        continue;
                    }
                    assert_eq!(state["token_usage"]["completion_tokens"], 13);
                    let listing = crate::executor::gremlin::list_runs()
                        .into_iter()
                        .find(|run| run.view.id == expected_corr.run().unwrap())
                        .unwrap();
                    assert_eq!(listing.view.usage.prompt_tokens, Some(130));
                    break;
                }
                EventKind::Done { .. } if event.corr_id().task().is_none() => {
                    panic!("parent completed before its gate was released");
                }
                _ => {}
            }
        }
        assert_eq!(backend.parent.requests().len(), 2);
        parent_release.notify_one();
    };
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(15), async {
        tokio::join!(
            run_agent(&node, &mut gremlin, &invocation, "", "", None, None),
            observe
        )
    })
    .await
    .expect("native Task accounting stalled before parent completion");
    result.unwrap();
    assert_eq!(
        gremlin.state.read_field("token_usage").unwrap()["prompt_tokens"],
        180
    );
}
