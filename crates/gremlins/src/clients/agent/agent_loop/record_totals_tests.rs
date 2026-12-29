use super::*;
use crate::clients::agent::scripted::{done, done_call, usage, usage_events, Scripted, Step};
use crate::clients::execution_input::{Delivery, ExecutionIdentity, InputRegistry};
use crate::clients::interactive::InteractiveSessionFactory;
use crate::events::{ModelCallUsage, UsageStats};
use rig_core::test_utils::MockStreamEvent as Event;
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(5);

use rig_core::completion::CompletionRequest;
use rig_core::error::{EncodeError, ProviderError};
use rig_core::test_utils::{MockDecoder, MockDocument, MockFrame, MockScript};
use rig_core::wire::{Decoder, Descriptor, Flow, Mode, Out, Request, Wire, WireEvent};

#[derive(Clone)]
struct PartialUsageWire(MockScript);

impl Wire for PartialUsageWire {
    type Op = Completion;
    type Payload = CompletionRequest;
    type Frame = MockFrame;
    type Event = MockFrame;
    type Reassembler = MockDocument;
    type Decoder<'id> = PartialUsageDecoder<'id>;

    fn describe(&self) -> Descriptor<'_> {
        self.0.describe()
    }
    fn encode(&self, request: Request<Self>, mode: Mode) -> Result<Self::Payload, EncodeError> {
        self.0.encode(request, mode)
    }
    fn decoder<'id>(&self) -> Self::Decoder<'id> {
        PartialUsageDecoder(self.0.decoder())
    }
}

struct PartialUsageDecoder<'id>(MockDecoder<'id>);

impl<'id> Decoder<'id, Completion, MockFrame> for PartialUsageDecoder<'id> {
    type Event = MockFrame;
    fn classify(&self, frame: Self::Event) -> WireEvent<Self::Event> {
        self.0.classify(frame)
    }
    fn decode(
        &mut self,
        event: Self::Event,
        out: Out<'id, Completion>,
    ) -> Result<Flow, ProviderError> {
        if let MockFrame::Event(Event::FinalResponse(ref finish)) = event {
            if finish.usage.input_tokens == Some(7) {
                // Keep the billed snapshot but leave the stream open for correction.
                let _ = out.end(finish.clone());
                return Ok(Flow::More);
            }
        }
        self.0.decode(event, out)
    }
}

fn context(run: &str) -> RunContext {
    let mut ctx = test_ctx(None);
    ctx.params.gremlin_id = Some(run.into());
    ctx.params.output_corr_id = CorrId::new().with_run(run);
    ctx.idle_timeout = 30.0;
    ctx
}

fn history() -> ModelCallUsage {
    ModelCallUsage {
        request_id: "prior-request".into(),
        request_kind: String::new(),
        provider: "test".into(),
        model: "prior-model".into(),
        agent_id: String::new(),
        reported: true,
        completed: true,
        raw: serde_json::Value::Null,
        usage: UsageStats {
            prompt_tokens: Some(100),
            turns: 1,
            ..Default::default()
        },
    }
}

fn assert_totals(usage: &UsageStats, prompt: Option<u64>, turns: usize) {
    assert_eq!((usage.prompt_tokens, usage.turns), (prompt, turns));
}

#[tokio::test]
async fn successive_prompts_keep_invocation_totals_separate_from_history() {
    let run = uuid::Uuid::new_v4().to_string();
    let (_subscription, mut events) = crate::events::subscribe_run(&run);
    let mut prior = vec![history()];
    for (tokens, cumulative) in [(7, 107), (11, 118)] {
        let mut ctx = context(&run);
        ctx.params.usage_history = prior.clone();
        run_agent_loop(
            Scripted::new([done(tokens)]).erase("successive"),
            "finish",
            ctx,
            CancelToken::new(),
            loop_opts(None),
            InteractiveSession::unattached(),
        )
        .await
        .unwrap();
        let observed = crate::test_support::drain_events(&mut events);
        let (local, conversation) = observed
            .iter()
            .find_map(|event| match event.kind() {
                EventKind::TurnComplete {
                    invocation_totals: Some(local),
                    totals: Some(conversation),
                    ..
                } => Some((local, conversation)),
                _ => None,
            })
            .unwrap();
        assert_totals(local, Some(tokens), 1);
        assert_totals(conversation, Some(cumulative), prior.len() + 1);
        let (attempts, _) = usage_events(observed);
        prior.extend(attempts.into_iter().map(|(_, record)| record));
    }
}

#[tokio::test]
async fn interrupted_correction_folds_local_records_before_stage_end_without_collector() {
    let run = uuid::Uuid::new_v4().to_string();
    let (_subscription, mut events) = crate::events::subscribe_run(&run);
    let registry = InputRegistry::default();
    let (mut factory, handle) = InteractiveSessionFactory::new();
    handle.set_input_registry(registry.clone());
    let id = ExecutionIdentity {
        run_id: run.clone(),
        stage_name: "test".into(),
        stage_run_id: "execution".into(),
    };
    let cancel = CancelToken::new();
    let mut session = factory.next_session_for_stage(&id.stage_run_id, Some(&cancel));
    session.bind_input(&registry, id.clone(), Some(&cancel));
    let sender = handle
        .resolve_input(&id.run_id, &id.stage_run_id, Some(&id.stage_name))
        .map(|(_, sender)| sender)
        .unwrap();
    let interrupted = Arc::new(Notify::new());
    let transport = Scripted::steps([
        vec![
            Step::Events(vec![Event::text("partial"), usage(7)]),
            Step::Wait {
                started: interrupted.clone(),
                release: Arc::new(Notify::new()),
            },
        ],
        vec![Step::Events(done(11))],
    ]);
    let mut ctx = context(&run);
    let assessing = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let started = assessing.clone();
    let gate = release.clone();
    ctx.params.done = Some(DoneAssessment::new(
        [],
        Some(crate::stage_spec::done_check::DoneCheck::new(move |_| {
            let started = started.clone();
            let gate = gate.clone();
            async move {
                started.notify_one();
                gate.notified().await;
                crate::stage_spec::done_check::DoneVerdict::Accept
            }
        })),
        None,
        true,
    ));
    ctx.params.usage_history = vec![history()];
    let agent = tokio::spawn(run_agent_loop(
        rig_core::driver::Model::new(
            PartialUsageWire(rig_core::test_utils::MockScript::default()),
            transport.clone(),
        )
        .erase(),
        "finish",
        ctx,
        cancel,
        loop_opts(None),
        session,
    ));
    timeout(WAIT, interrupted.notified()).await.unwrap();
    let receipt = sender
        .try_send("correction".into(), "Correct the answer.".into())
        .unwrap();
    assert_eq!(
        timeout(WAIT, receipt).await.unwrap().unwrap(),
        Delivery::Delivered
    );
    timeout(WAIT, assessing.notified()).await.unwrap();
    assert!(!agent.is_finished());
    let observed = crate::test_support::drain_events(&mut events);
    assert!(!observed
        .iter()
        .any(|event| matches!(event.kind(), EventKind::Done { .. })));
    let totals: Vec<_> = observed
        .iter()
        .filter_map(|event| match event.kind() {
            EventKind::TurnComplete { totals, .. } => totals.as_ref(),
            _ => None,
        })
        .collect();
    assert_eq!(totals.len(), 1);
    assert_totals(totals[0], Some(118), 2);
    let (attempts, _) = usage_events(observed);
    assert_eq!(attempts.len(), 2);
    assert_eq!(
        (attempts[0].1.completed, attempts[0].1.usage.turns),
        (false, 0)
    );
    assert_totals(&attempts[0].1.usage, Some(7), 0);
    assert_totals(&attempts[1].1.usage, Some(11), 1);
    drop(sender);
    release.notify_one();
    let result = timeout(WAIT, agent).await.unwrap().unwrap().unwrap();
    let local = result.token_usage.unwrap();
    assert_totals(&local, Some(18), 1);
}

#[tokio::test]
async fn nested_tasks_do_not_enter_parent_record_totals() {
    let run = uuid::Uuid::new_v4().to_string();
    let (_subscription, mut events) = crate::events::subscribe_run(&run);
    let task = |id: &str, tokens| {
        vec![
            Event::tool_call(
                id,
                "Task",
                serde_json::json!({"kind":"Scout", "prompt":"finish delegated work"}),
            ),
            usage(tokens),
        ]
    };
    let transport = Scripted::new([
        task("child", 2),
        task("grandchild", 20),
        done(40),
        done(30),
        done(3),
    ]);
    let mut ctx = context(&run);
    ctx.params.usage_history = vec![history()];
    let result = run_agent_loop(
        transport.clone().erase("nested-totals"),
        "delegate",
        ctx,
        CancelToken::new(),
        loop_opts(None),
        InteractiveSession::unattached(),
    )
    .await
    .unwrap();
    assert_totals(result.token_usage.as_ref().unwrap(), Some(5), 2);
    assert_eq!(transport.requests().len(), 5);
    let observed = crate::test_support::drain_events(&mut events);
    let parent_totals: Vec<_> = observed
        .iter()
        .filter_map(|event| match event.kind() {
            EventKind::TurnComplete { totals, .. } if event.corr_id().task().is_none() => {
                totals.as_ref()
            }
            _ => None,
        })
        .collect();
    assert_eq!(parent_totals.len(), 2);
    assert_totals(parent_totals[0], Some(102), 2);
    assert_totals(parent_totals[1], Some(105), 3);
    let mut child_totals: Vec<_> = observed
        .iter()
        .filter_map(|event| match event.kind() {
            EventKind::TurnComplete { totals, .. } if event.corr_id().task().is_some() => totals
                .as_ref()
                .map(|usage| (usage.prompt_tokens.unwrap(), usage.turns)),
            _ => None,
        })
        .collect();
    child_totals.sort_unstable();
    assert_eq!(child_totals, [(20, 1), (40, 1), (50, 2)]);
    let (attempts, _) = usage_events(observed);
    assert_eq!(attempts.len(), 5);
    assert_eq!(
        attempts
            .iter()
            .filter(|(_, record)| !record.agent_id.is_empty())
            .count(),
        3
    );
}

#[tokio::test]
async fn repeated_invocations_start_empty_and_preserve_unreported_vs_reported_zero() {
    let run = uuid::Uuid::new_v4().to_string();
    let (_subscription, mut events) = crate::events::subscribe_run(&run);
    for (turn, expected) in [
        (done(18), Some(18)),
        (
            vec![
                done_call("done", "finished"),
                Event::final_response(Usage::new()),
            ],
            None,
        ),
        (done(0), Some(0)),
    ] {
        let result = run_agent_loop(
            Scripted::new([turn]).erase("repeated"),
            "finish",
            context(&run),
            CancelToken::new(),
            loop_opts(None),
            InteractiveSession::unattached(),
        )
        .await
        .unwrap();
        assert_totals(result.token_usage.as_ref().unwrap(), expected, 1);
        let observed = crate::test_support::drain_events(&mut events);
        let mut count = 0;
        for event in &observed {
            if let EventKind::TurnComplete { totals, .. } = event.kind() {
                assert_totals(totals.as_ref().unwrap(), expected, 1);
                count += 1;
            }
        }
        assert_eq!(count, 1);
        let (attempts, _) = usage_events(observed);
        assert_eq!(attempts.len(), 1);
        assert_eq!(attempts[0].1.reported, expected.is_some());
    }
}
