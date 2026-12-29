use super::*;
use crate::clients::agent::scripted::{
    bash_call, done_call, finished_turn, request_tool_results, scripted_turn, task_call,
    LoopFixture, Scripted, Step,
};
use crate::clients::execution_input::{Delivery, ExecutionIdentity, InputRegistry};
use crate::clients::interactive::InteractiveSessionFactory;
use crate::conversation::standard::StandardConversation;
use crate::stage_spec::done_check::{DoneCheck, DoneVerdict};
use rig_core::test_utils::MockStreamEvent;
use std::sync::Mutex;

#[tokio::test]
async fn loaded_skill_is_available_immediately_and_survives_automatic_compaction() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    const BODY: &str = "Unique verbatim skill instructions: preserve every detail.";
    const SUMMARY: &str = "Compact handoff without the skill body.";
    static SUMMARIES: AtomicUsize = AtomicUsize::new(0);
    SUMMARIES.store(0, Ordering::SeqCst);
    let mut fixture = LoopFixture::new();

    fixture.ctx.params.session_access =
        crate::clients::tools::SessionAccess::Session(Arc::new(vec![crate::skills::LoadedSkill {
            skill: crate::skills::Skill {
                name: "pdf".into(),
                body: BODY.into(),
                dir: fixture.path.join("pdf-skill"),
                ..Default::default()
            },
            files: vec![std::path::PathBuf::from("scripts/render.py")],
        }]));
    let mut conversation = StandardConversation::new(
        "use the pdf skill",
        false,
        None,
        Some(Arc::new(LocalBackend)),
        crate::config::RunLimits {
            compaction_threshold_tokens: std::num::NonZeroU64::new(1000),
            ..Default::default()
        },
    );
    conversation.set_local_summarizer(|_, messages, _, _, _, _| {
        SUMMARIES.fetch_add(1, Ordering::SeqCst);
        assert!(format!("{messages:?}").contains(BODY));
        Box::pin(async { Ok((Message::user(SUMMARY), None, None)) })
    });
    fixture.conversation(Box::new(conversation));
    let load = |id| MockStreamEvent::tool_call(id, "LoadSkill", serde_json::json!({"name": "pdf"}));
    fixture
        .run(
            "use the pdf skill",
            [
                vec![
                    load("load"),
                    MockStreamEvent::final_response(Usage::new().input_tokens(1).output_tokens(1)),
                ],
                vec![
                    bash_call("work", "printf evidence"),
                    MockStreamEvent::final_response(
                        Usage::new().input_tokens(1001).output_tokens(1),
                    ),
                ],
                vec![
                    load("duplicate"),
                    MockStreamEvent::final_response(Usage::new().input_tokens(1).output_tokens(1)),
                ],
                finished_turn("done", "completed"),
            ],
        )
        .await;

    let requests = fixture.model.requests();
    assert_eq!(requests.len(), 4);
    assert_eq!(SUMMARIES.load(Ordering::SeqCst), 1);
    assert!(
        request_tool_results(&requests[1])
            .iter()
            .any(|text| text.contains(BODY)),
        "the next request in this invocation receives the full LoadSkill result"
    );
    assert!(!format!("{:?}", requests[1]).contains(SUMMARY));
    for request in &requests[2..] {
        let history = format!("{:?}", request.chat_history);
        assert!(history.contains(SUMMARY), "automatic compaction must run");
        assert_eq!(
            history.matches(BODY).count(),
            1,
            "retained body appears exactly once in history"
        );
        assert!(
            history.find(SUMMARY).unwrap() < history.find(BODY).unwrap(),
            "retained instructions follow the summary"
        );
        assert!(history.contains("scripts/render.py"));
        assert!(history.contains("pdf-skill"));
        assert_eq!(format!("{request:?}").matches(BODY).count(), 1);
    }
    let duplicate_results = request_tool_results(&requests[3]);
    let acknowledgement = duplicate_results
        .iter()
        .find(|text| text.to_lowercase().contains("already loaded"))
        .expect("duplicate LoadSkill returns a short acknowledgement");
    assert!(acknowledgement.contains("instructions still apply"));
    assert!(!acknowledgement.contains(BODY));
    let first_results = request_tool_results(&requests[1]);
    let full_result = first_results
        .iter()
        .find(|text| text.contains(BODY))
        .unwrap();
    assert!(acknowledgement.len() < full_result.len());
}

struct LocalBackend;

#[async_trait::async_trait]
impl crate::clients::backend::Backend for LocalBackend {
    async fn run(
        &self,
        _: crate::clients::backend::RunParams,
        _: InteractiveSession,
    ) -> Result<crate::clients::protocol::CompletedRun, ClientError> {
        panic!("test backend must not run a model")
    }
    fn name(&self) -> &'static str {
        "mock"
    }
    fn model(&self) -> &str {
        "mock"
    }
}

#[tokio::test]
async fn oversized_first_prompt_preserves_tool_results_without_compaction() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    static ATTEMPTS: AtomicUsize = AtomicUsize::new(0);
    ATTEMPTS.store(0, Ordering::SeqCst);
    let mut fixture = LoopFixture::new();
    let mut conversation = StandardConversation::new(
        "finish the task",
        false,
        None,
        Some(Arc::new(LocalBackend)),
        crate::config::RunLimits {
            compaction_threshold_tokens: std::num::NonZeroU64::new(10),
            ..Default::default()
        },
    );
    conversation.set_local_summarizer(|_, _, _, _, _, _| {
        ATTEMPTS.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok((Message::user("compact handoff"), None, None)) })
    });
    fixture.conversation(Box::new(conversation));
    fixture
        .run(
            "finish the task",
            [
                vec![
                    bash_call("evidence", "printf 'original tool evidence'"),
                    MockStreamEvent::final_response(Usage::new().input_tokens(11).output_tokens(1)),
                ],
                finished_turn("done", "completed"),
            ],
        )
        .await;

    assert_eq!(ATTEMPTS.load(Ordering::SeqCst), 0);
    let requests = fixture.model.requests();
    assert_eq!(requests.len(), 2);
    let results = request_tool_results(&requests[1]);
    assert!(results
        .iter()
        .any(|result| result.contains("original tool evidence")));
}

#[tokio::test]
async fn automatic_compaction_stops_after_rejected_done_reports_no_useful_reduction() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let mut fixture = LoopFixture::new();
    let checks = Arc::new(AtomicUsize::new(0));
    let observed_checks = checks.clone();
    let completion_probe = Arc::new(Mutex::new(None::<Box<dyn Conversation>>));
    let probe = completion_probe.clone();
    fixture.assess(
        1,
        DoneAssessment::new(
            [],
            Some(DoneCheck::new(move |_| {
                let attempt = observed_checks.fetch_add(1, Ordering::SeqCst);
                let probe = probe.lock().unwrap().take();
                async move {
                    if let Some(mut conversation) = probe {
                        // A snapshot of the same conversation must already
                        // honor suppression when the Done check runs.
                        conversation.record_turn("probe", &[], &[], Some(11), None);
                        conversation.finish_turn(vec![]);
                        conversation
                            .render_turn(
                                crate::clients::conversation::TurnRender::Conversation,
                                None,
                            )
                            .await
                            .unwrap();
                    }
                    if attempt == 0 {
                        DoneVerdict::Retry("verify the remaining work".into())
                    } else {
                        DoneVerdict::Accept
                    }
                }
            })),
            None,
            true,
        ),
    );
    static ATTEMPTS: AtomicUsize = AtomicUsize::new(0);
    ATTEMPTS.store(0, Ordering::SeqCst);
    let mut conversation = StandardConversation::new(
        "finish the task",
        false,
        None,
        Some(Arc::new(LocalBackend)),
        crate::config::RunLimits {
            compaction_threshold_tokens: std::num::NonZeroU64::new(10),
            ..Default::default()
        },
    );
    conversation.set_local_summarizer(|_, _, _, _, _, _| {
        ATTEMPTS.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok((Message::user("compact handoff"), None, None)) })
    });
    conversation.set_request_context(crate::clients::compaction::ResolvedRequestContext {
        usage_attribution: Some(crate::clients::compaction::UsageAttribution {
            route: crate::events::EventRoute::new(
                CorrId::new().with_run("compaction-effectiveness"),
                crate::events::EventContext::default(),
            ),
            agent_id: "test".into(),
        }),
        prompt_cache_key: None,
        provider: "mock".into(),
        model: "mock".into(),
        system: None,
        tools: vec![],
        extra: None,
        temperature: None,
        max_tokens: None,
    });
    let mut snapshot = conversation.clone_box();
    snapshot.record_turn("earlier work", &[], &[], None, None);
    *completion_probe.lock().unwrap() = Some(snapshot);
    fixture.conversation(Box::new(conversation));
    let measured = |event| {
        vec![
            event,
            MockStreamEvent::final_response(Usage::new().input_tokens(11).output_tokens(1)),
        ]
    };
    let _completed = fixture
        .run(
            "finish the task",
            [
                vec![
                    bash_call("warmup", "printf starting"),
                    MockStreamEvent::final_response(Usage::new().input_tokens(10).output_tokens(1)),
                ],
                measured(bash_call("initial-work", "printf evidence")),
                // A completed response without input usage must leave the
                // post-compaction effectiveness check pending.
                vec![
                    bash_call("unmeasured-work", "printf more"),
                    MockStreamEvent::final_response(Usage::new().output_tokens(1)),
                ],
                measured(done_call("rejected", "all done")),
                measured(bash_call("remaining-work", "printf verified")),
                measured(done_call("accepted", "all done")),
            ],
        )
        .await;

    assert_eq!(checks.load(Ordering::SeqCst), 2);
    assert_eq!(ATTEMPTS.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.model.requests().len(), 6);
}

#[tokio::test]
async fn mid_run_compaction_absorbs_pending_result_once_and_preserves_fork_promise() {
    // Exercise both direct completion and the real Task(kind=Fork) snapshot path.
    for fork in [false, true] {
        let mut fixture = LoopFixture::new();
        let started = fixture.path.join("started");
        let release = fixture.path.join("release");
        let assessments = Arc::new(Mutex::new(Vec::new()));
        let captured = assessments.clone();
        fixture.assess(
            0,
            DoneAssessment::new(
                [],
                Some(DoneCheck::new(move |ctx| {
                    captured.lock().unwrap().push(ctx);
                    async { DoneVerdict::Accept }
                })),
                None,
                true,
            ),
        );
        let backend = Arc::new(LocalBackend);
        let mut conversation = StandardConversation::new(
            "original task promise",
            false,
            Some(vec![
                Message::user("earlier work"),
                Message::assistant("ready"),
            ]),
            Some(backend),
            crate::config::RunLimits {
                compaction_threshold_tokens: std::num::NonZeroU64::new(10),
                ..Default::default()
            },
        );
        conversation.set_local_summarizer(|_, messages, protected, _, _, _| {
            assert_eq!(protected, 1, "pending result is protected input");
            let messages = format!("{messages:?}");
            let summary = if messages.contains("unique fork evidence") {
                assert!(messages.contains("finish fork promise"));
                "fork compact handoff summary"
            } else {
                assert!(messages.contains("unique pending evidence"));
                assert!(!messages.contains("retain operator correction"));
                "compact handoff summary"
            };
            Box::pin(async move { Ok((Message::user(summary), None, None)) })
        });
        fixture.conversation(Box::new(conversation));
        let run = format!("pending-compaction-{}", uuid::Uuid::new_v4());
        fixture.ctx.params.gremlin_id = Some(run.clone());
        fixture.ctx.params.output_corr_id = CorrId::new().with_run(&run);
        let registry = InputRegistry::default();
        let (mut factory, handle) = InteractiveSessionFactory::new();
        handle.set_input_registry(registry.clone());
        let cancel = CancelToken::new();
        let identity = ExecutionIdentity {
            run_id: run,
            stage_name: "test".into(),
            stage_run_id: "test-invocation".into(),
        };
        let mut session = factory.next_session_for_stage("test-invocation", Some(&cancel));
        session.bind_input(&registry, identity.clone(), Some(&cancel));
        let mut turns = vec![vec![Step::Events(vec![
            bash_call("read-evidence", "touch started; while [ ! -f release ]; do sleep 0.01; done; printf 'unique pending evidence'"),
            MockStreamEvent::final_response(Usage::new().input_tokens(11).output_tokens(1)),
        ])]];
        if fork {
            turns.push(vec![Step::Events(scripted_turn([task_call(
                "fork",
                "Fork",
                "finish fork promise",
            )]))]);
            turns.push(vec![Step::Events(vec![
                bash_call("fork-evidence", "printf 'unique fork evidence'"),
                MockStreamEvent::final_response(Usage::new().input_tokens(11).output_tokens(1)),
            ])]);
            turns.push(vec![Step::Events(finished_turn(
                "child-done",
                "fork completed",
            ))]);
        }
        turns.push(vec![Step::Events(scripted_turn([done_call(
            "parent-done",
            "completed",
        )]))]);
        let script = Scripted::steps(turns);
        let agent = tokio::spawn(run_agent_loop(
            script.clone().erase("mock"),
            "original task promise",
            fixture.ctx.clone(),
            cancel,
            loop_opts(None),
            session,
        ));
        crate::test_support::within(5, "tool starts", async {
            while !started.exists() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await;
        let receipt = handle
            .resolve_input(
                &identity.run_id,
                &identity.stage_run_id,
                Some(&identity.stage_name),
            )
            .map(|(_, sender)| sender)
            .unwrap()
            .try_send("note".into(), "retain operator correction".into())
            .unwrap();
        std::fs::write(release, "").unwrap();
        let _completed = crate::test_support::within(5, "compaction loop finishes", agent)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(receipt.await.unwrap(), Delivery::Delivered);
        let requests = script.requests();
        let history = &requests[1].chat_history;
        // Request preparation coalesces adjacent users but preserves their text blocks.
        let blocks: Vec<_> = history
            .iter()
            .filter_map(|message| match message.as_ref() {
                Message::User { content } => Some(content),
                _ => None,
            })
            .flatten()
            .filter_map(|content| match content {
                rig_core::completion::message::UserContent::Text(text) => Some(text.text.as_str()),
                _ => None,
            })
            .collect();
        let summary = blocks
            .iter()
            .position(|text| *text == "compact handoff summary")
            .expect("summary is a separate block");
        assert_eq!(blocks[summary + 1], "original task promise");
        assert!(blocks[summary + 2..]
            .iter()
            .any(|text| text.contains("retain operator correction")));
        let next = format!("{history:?}");
        assert!(
            !next.contains("unique pending evidence"),
            "result is absorbed, not replayed"
        );
        if fork {
            let child = format!("{:?}", requests[2].chat_history);
            assert!(child.contains("compact handoff summary"));
            assert!(child.contains("original task promise"));
            assert!(child.contains("finish fork promise"));
            let compacted_child = format!("{:?}", requests[3].chat_history);
            assert!(compacted_child.contains("fork compact handoff summary"));
            assert!(compacted_child.contains("finish fork promise"));
            assert!(!compacted_child.contains("original task promise"));
            assert!(!compacted_child.contains("unique fork evidence"));
        }
        let assessments = assessments.lock().unwrap();
        assert_eq!(assessments.len(), 1);
        let results: Vec<_> = assessments[0]
            .transcript
            .iter()
            .flat_map(|message| &message.tool_results)
            .filter(|result| result.id == "read-evidence")
            .collect();
        assert_eq!(
            results.len(),
            1,
            "absorbed evidence remains in assessment exactly once"
        );
        assert!(format!("{:?}", results[0]).contains("unique pending evidence"));
    }
}
