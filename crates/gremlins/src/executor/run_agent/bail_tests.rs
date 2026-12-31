use super::tests::chat_node;
use super::*;
use crate::builders::agent::AgentBuilder;
use crate::clients::agent::agent_loop::{loop_opts, run_agent_loop, test_ctx};
use crate::clients::backend::Backend;
use crate::clients::client::install_test_backend;
use crate::clients::execution_input::{Delivery, InputControl, InputRegistry};
use crate::clients::interactive::{InteractiveHandle, InteractiveSessionFactory};
use crate::clients::protocol::{CompletedRun, UsageStats};
use crate::clients::InteractiveSession;
use crate::events::Recv;
use crate::executor::stage_boundary::StageInvocation;

use crate::executor::test_harness::{state_store, usage_rows, GremlinBuilder};
use crate::test_support::drain_events;
use std::sync::Arc;
use tokio::sync::Notify;

struct BailBackend {
    handle: InteractiveHandle,
    registry: Option<InputRegistry>,
    fail_accounting: Option<String>,
    blocked: std::sync::Mutex<Option<crate::executor::state::Obstruction>>,
    bailed: Notify,
    release: Notify,
}

#[async_trait::async_trait]
impl Backend for BailBackend {
    async fn run(
        &self,
        params: RunParams,
        interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        use crate::events::ModelCallUsage;
        use rig_core::test_utils::{MockCompletionModel, MockStreamEvent as E};

        assert!(params.defer_done);
        let corr = &params.output_corr_id;
        if let Some(id) = &self.fail_accounting {
            // Start succeeded; make the subsequent durable write fail, not setup.
            *self.blocked.lock().unwrap() = Some(
                crate::executor::gremlin::obstruct(
                    id,
                    crate::executor::state::StoredObject::Blob(
                        crate::executor::accounting::USAGE_CHECKPOINT,
                    ),
                )
                .await,
            );
        }
        emit_corr_event(
            corr,
            EventKind::ModelCallUsage {
                usage: ModelCallUsage {
                    request_id: format!("{}-partial", corr.stage_run_id().unwrap()),
                    provider: "anthropic".into(),
                    model: "bail-regression".into(),
                    agent_id: String::new(),
                    request_kind: String::new(),
                    reported: true,
                    completed: false,
                    raw: serde_json::json!({}),
                    usage: UsageStats {
                        turns: 0,
                        prompt_tokens: Some(17),
                        completion_tokens: Some(3),
                        cached_input_tokens: None,
                        cache_creation_input_tokens: None,
                        reasoning_tokens: None,
                    },
                },
            },
        );
        // Acceptance alone must not settle delivery.
        let resolved = if let Some(registry) = &self.registry {
            registry.resolve(
                corr.run().unwrap(),
                corr.stage_run_id().unwrap(),
                corr.stage(),
            )
        } else {
            self.handle.resolve_input(
                corr.run().unwrap(),
                corr.stage_run_id().unwrap(),
                corr.stage(),
            )
        };
        let (_, sender) = resolved.expect("live execution input");
        let mut receipt = sender
            .try_control(
                "operator-bail".into(),
                InputControl::Bail(Some("wrong deployment target".into())),
            )
            .unwrap();
        assert!(matches!(
            receipt.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        let prompt = params.prompt.clone();
        let mut ctx = test_ctx(params.cwd.clone());
        ctx.prepopulated_conversation = params.prepopulated_conversation.clone();
        ctx.params = params;
        // If the queued bail is lost this model completes instead, failing the assertion.
        let model = MockCompletionModel::from_stream_turns([vec![E::tool_call(
            "done",
            "Done",
            serde_json::json!({"summary": "unexpected completion"}),
        )]]);
        let result = run_agent_loop(
            model.erase(),
            &prompt,
            ctx,
            crate::clients::CancelToken::new(),
            loop_opts(None),
            interactive,
        )
        .await;
        assert!(
            matches!(&result, Err(ClientError::Bail { reason }) if reason == "operator bailed: wrong deployment target")
        );
        assert_eq!(receipt.await.unwrap(), Delivery::Delivered);
        self.bailed.notify_one();
        self.release.notified().await;
        result
    }

    fn model(&self) -> &str {
        "bail-regression"
    }
}

async fn assert_bail_boundary(fail_accounting: bool, chat: bool) {
    let stage = AgentBuilder::new("chat-0001")
        .prompt("bail regression")
        .build()
        .unwrap();
    let (_sandbox, mut gremlin) = GremlinBuilder::new([stage])
        .model("openai/run-agent-old-default")
        .build()
        .await;
    if chat {
        gremlin.arrange_agent_chat().await;
    }
    let (sessions, handle) = InteractiveSessionFactory::new();
    handle.set_input_registry(gremlin.execution_inputs.clone());
    gremlin.interactive_sessions = Some(sessions);
    // Finish startup recovery before the backend replaces the checkpoint with
    // a directory. Otherwise recovery can recreate the file during injection.
    let accounting = gremlin.ensure_accounting().unwrap();
    accounting.flush().await.unwrap();
    let backend = Arc::new(BailBackend {
        handle,
        registry: (chat && !fail_accounting).then(|| gremlin.execution_inputs.clone()),
        fail_accounting: fail_accounting.then(|| gremlin.id().to_string()),
        blocked: Default::default(),
        bailed: Notify::new(),
        release: Notify::new(),
    });
    let spec = "anthropic/operator-bail-boundary-regression";
    install_test_backend(&ModelURI::parse(spec).unwrap().to_string(), backend.clone());
    let mut node = chat_node(1, "bail regression").await;
    let ExecutorStage::Agent { model, .. } = &mut node else {
        unreachable!()
    };
    *model = Some(ModelURI::parse(spec).unwrap());
    let invocation = StageInvocation::enter(gremlin.id().as_str(), node.name(), "agent").await;
    let (_guard, mut rx) = crate::events::subscribe_run(gremlin.id().as_str());
    let state = state_store(&gremlin);
    let observe = async {
        backend.bailed.notified().await;
        // The real interactive function has returned Bail, but the executor
        // has not yet crossed its persistence/error boundary.
        for event in drain_events(&mut rx) {
            assert!(
                !matches!(
                    event.kind(),
                    EventKind::Ended { .. } | EventKind::Done { .. }
                ),
                "interactive bail published a premature terminal"
            );
        }
        backend.release.notify_one();
        if !chat && !fail_accounting {
            loop {
                let Recv::Event(event) = rx.recv().await else {
                    panic!("terminal subscription closed or lagged");
                };
                if let EventKind::Ended { reason } = event.kind() {
                    assert_eq!(reason, "bailed");
                    assert_eq!(event.corr_id(), &invocation.corr_id());
                    // The charge must be durable when the terminal is received.
                    let row = crate::executor::accounting_test_support::usage_rows(state.as_ref())
                        .await
                        .remove(0);
                    assert_eq!(row["prompt_tokens"], 17);
                    assert_eq!(row["completion_tokens"], 3);
                    break;
                }
                assert!(!matches!(event.kind(), EventKind::Done { .. }));
            }
        }
    };
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(run_agent(&node, &mut gremlin, &invocation), observe)
    })
    .await
    .expect("bail boundary stalled");
    let error = result
        .expect_err("operator bail must fail the stage")
        .to_string();
    if fail_accounting {
        assert!(
            !error.contains("operator bailed"),
            "accounting failure must win: {error}"
        );
    } else {
        assert!(
            error.contains("operator bailed: wrong deployment target"),
            "{error}"
        );
        gremlin.assert_persisted_tokens(17, 3).await;
        let rows = usage_rows(&gremlin).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["stage_run_id"], invocation.stage_run_id);
        assert_eq!(rows[0]["prompt_tokens"], 17);
    }
    let mut ended = 0;
    for event in drain_events(&mut rx) {
        assert!(!matches!(event.kind(), EventKind::Done { .. }));
        if let EventKind::Ended { reason } = event.kind() {
            assert_eq!(event.corr_id(), &invocation.corr_id());
            assert_eq!(reason, "bailed");
            ended += 1;
        }
    }
    assert_eq!(ended, 0, "no duplicate or persistence-failure terminal");
    // Execution teardown is not terminal classification. Chat's supervisor
    // owns that classification; without it, no terminal may be published.
}

#[tokio::test]
async fn pipeline_final_answer_bail_records_class_and_detail() {
    use crate::clients::agent::scripted::{scripted_turn, ScriptedBackend, ScriptedModel};
    use crate::executor::gremlin::GremlinView;
    use rig_core::test_utils::MockStreamEvent;

    for (answer, expected) in [
        (
            "BAIL: security: leaked key",
            Some(("security", "leaked key")),
        ),
        ("BAIL: nonsense: x", Some(("other", "nonsense"))),
        ("The assignment is complete.", None),
    ] {
        let spec = "openai/pipeline-final-answer-bail";
        let stage = AgentBuilder::new("review")
            .prompt("Review the result and finish.")
            .build()
            .unwrap();
        let (_sandbox, mut gremlin) = GremlinBuilder::new([stage]).model(spec).build().await;
        gremlin.cancel_token = Some(crate::clients::CancelToken::new());
        let id = gremlin.id().to_string();
        let script = ScriptedModel::from_turns(
            "pipeline-final-answer-bail",
            [scripted_turn([MockStreamEvent::tool_call(
                "done",
                "Done",
                serde_json::json!({"answer": answer, "summary": "Review complete"}),
            )])],
        );
        install_test_backend(
            &ModelURI::parse(spec).unwrap().to_string(),
            Arc::new(ScriptedBackend(script)),
        );
        let (_guard, mut rx) = crate::events::subscribe_run(&id);

        let result = tokio::time::timeout(std::time::Duration::from_secs(15), gremlin.run(None))
            .await
            .expect("scripted pipeline must finish");
        assert_eq!(
            result.into_outcome().unwrap(),
            i32::from(expected.is_some()),
            "{answer}"
        );
        let bailed = drain_events(&mut rx)
            .iter()
            .any(|event| matches!(event.kind(), EventKind::Bail { .. }));
        assert_eq!(bailed, expected.is_some(), "{answer}");
        let recorded = GremlinView::from(&id)
            .await
            .unwrap()
            .status_view()
            .bail_info;
        match expected {
            Some((class, detail)) => {
                let record = recorded.expect("agent bail must be recorded");
                assert_eq!(record["class"], class, "{answer}");
                let actual_detail = record["detail"].as_str().unwrap();
                if class == "security" {
                    assert_eq!(actual_detail, detail);
                } else {
                    assert!(actual_detail.contains(detail), "{actual_detail}");
                }
            }
            None => assert!(
                recorded.is_none(),
                "ordinary completion must not record a bail"
            ),
        }
    }
}

#[tokio::test]
async fn handle_bail_waits_for_executor_accounting_and_error_boundary() {
    assert_bail_boundary(false, false).await;
}

#[tokio::test]
async fn handle_bail_accounting_failure_has_no_success_terminal() {
    assert_bail_boundary(true, false).await;
}

#[tokio::test]
async fn chat_bail_leaves_terminal_classification_to_supervisor() {
    assert_bail_boundary(false, true).await;
    assert_bail_boundary(true, true).await;
}
