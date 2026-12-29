use super::{loop_opts, run_agent_loop, test_ctx, RunContext};
use crate::clients::cancel::CancelToken;
use crate::clients::error::ClientError;
use crate::clients::execution_input::{
    Delivery, ExecutionIdentity, InputControl, InputRegistry, InputSender,
};
use crate::clients::interactive::{
    InteractiveHandle, InteractiveSession, InteractiveSessionFactory,
};
use crate::clients::protocol::CompletedRun;
use crate::conversation::new_blank_conversation;
use rig_core::completion::{CompletionRequest, Message};
use rig_core::test_utils::MockStreamEvent as Event;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::{sleep, timeout};

const WAIT: Duration = Duration::from_secs(5);
const QUIET: Duration = Duration::from_millis(40);
const PROMPT: &str = "Describe the implementation.";
const PARTIAL: &str = "Partial answer. ";

fn finish() -> Vec<Event> {
    vec![
        Event::tool_call("done", "Done", json!({"summary":"finished"})),
        Event::final_response_with_default_usage(),
    ]
}

use crate::clients::agent::scripted::{Scripted, Step};

fn scripted(held: bool, write_after_hold: bool, held_tools: bool, extra: usize) -> Scripted {
    let stalled = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut turns = Vec::new();
    if held_tools {
        turns.push(vec![Step::Events(vec![
            Event::tool_call("effect", "Bash", json!({"command":"printf 'effect\\n' >> effects.txt", "timeout":10})),
            Event::tool_call("held", "Bash", json!({"command":"printf 'started\\n' >> starts.txt; while [ ! -f release ]; do sleep 0.01; done; printf 'completed\\n'", "timeout":10})),
            Event::final_response_with_default_usage(),
        ])]);
    } else {
        if held {
            turns.push(vec![
                Step::Events(vec![Event::text(PARTIAL)]),
                Step::Wait {
                    started: stalled.clone(),
                    release: release.clone(),
                },
                Step::Events(finish()),
            ]);
        }
        if !held || write_after_hold {
            for _ in 0..=extra {
                turns.push(vec![Step::Events(vec![
                    Event::tool_call(
                        "write",
                        "Write",
                        json!({"file_path":"stepped.txt", "content":"one step"}),
                    ),
                    Event::final_response_with_default_usage(),
                ])]);
            }
        }
    }
    turns.push(vec![Step::Events(finish())]);
    let mut transport = Scripted::steps(turns);
    transport.stalled = stalled;
    transport.release = release;
    transport
}

fn context(dir: &std::path::Path, run: &str) -> RunContext {
    let mut ctx = test_ctx(Some(dir.to_owned()));
    ctx.idle_timeout = 30.0;
    ctx.params.idle_timeout = Some(30.0);
    ctx.params.gremlin_id = Some(run.into());
    ctx.params.output_corr_id = crate::events::CorrId::new().with_run(run);
    ctx.params.system_prompt = Some("Keep these system instructions unchanged.".into());
    ctx.prepopulated_conversation = new_blank_conversation(PROMPT, false, None);
    ctx
}

type Agent = tokio::task::JoinHandle<Result<CompletedRun, ClientError>>;
type Receipt = tokio::sync::oneshot::Receiver<Delivery>;

struct Fixture {
    dir: tempfile::TempDir,
    factory: InteractiveSessionFactory,
    handle: InteractiveHandle,
    id: ExecutionIdentity,
    cancel: Arc<CancelToken>,
    session: Option<InteractiveSession>,
}

impl Fixture {
    fn new(run: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let registry = InputRegistry::default();
        let (mut factory, handle) = InteractiveSessionFactory::new();
        handle.set_input_registry(registry.clone());
        let id = ExecutionIdentity {
            run_id: run.into(),
            stage_name: "same-stage".into(),
            stage_run_id: "first".into(),
        };
        let cancel = CancelToken::new();
        let mut session = factory.next_session_for_stage(&id.stage_run_id, Some(&cancel));
        session.bind_input(&registry, id.clone(), Some(&cancel));
        Self {
            dir,
            factory,
            handle,
            id,
            cancel,
            session: Some(session),
        }
    }

    fn run(
        &mut self,
        transport: &Scripted,
    ) -> impl std::future::Future<Output = Result<CompletedRun, ClientError>> + Send + 'static {
        run_agent_loop(
            transport.clone().erase("input-test"),
            PROMPT,
            context(self.dir.path(), &self.id.run_id),
            self.cancel.clone(),
            loop_opts(None),
            self.session.take().unwrap(),
        )
    }

    fn sender(&self) -> InputSender {
        self.handle
            .resolve_input(
                &self.id.run_id,
                &self.id.stage_run_id,
                Some(&self.id.stage_name),
            )
            .map(|(_, sender)| sender)
            .unwrap()
    }

    fn file(&self, name: &str) -> std::path::PathBuf {
        self.dir.path().join(name)
    }
}

fn control(sender: &InputSender, id: &str, control: InputControl) -> Receipt {
    sender.try_control(id.into(), control).unwrap()
}

fn correction(sender: &InputSender, text: &str) -> Receipt {
    sender.try_send("correction".into(), text.into()).unwrap()
}

fn assert_operator_once(rendered: &str, text: &str) {
    assert_eq!(rendered.matches(&format!("[operator]: {text}")).count(), 1);
}

fn assert_pending(receipt: &mut Receipt) {
    assert_eq!(
        receipt.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    );
}

async fn assert_delivered(receipt: Receipt) {
    assert_eq!(
        timeout(WAIT, receipt).await.unwrap().unwrap(),
        Delivery::Delivered
    );
}

async fn assert_stalled(agent: &mut Agent, transport: &Scripted, requests: usize) {
    assert!(timeout(QUIET, agent).await.is_err());
    assert_eq!(transport.requests().len(), requests);
}

fn history(request: &CompletionRequest) -> Vec<Message> {
    request
        .chat_history
        .iter()
        .map(|m| m.as_ref().clone())
        .collect()
}

async fn wait_until(mut ready: impl FnMut() -> bool) {
    timeout(WAIT, async {
        while !ready() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}

async fn wait_for_tool_batch(dir: &std::path::Path) {
    wait_until(|| dir.join("starts.txt").exists() && dir.join("effects.txt").exists()).await;
}

#[tokio::test]
async fn held_tool_correction_waits_for_batch_without_repeating_side_effects() {
    let transport = scripted(false, false, true, 0);
    let run = format!("input-held-tool-correction-{}", uuid::Uuid::new_v4());
    let (_subscription, mut events) = crate::events::subscribe_run(&run);
    let mut f = Fixture::new(&run);
    let mut agent = tokio::spawn(f.run(&transport));
    wait_for_tool_batch(f.dir.path()).await;
    let sender = f.sender();
    let mut receipt = correction(&sender, "Incorporate the completed tool results.");
    drop(sender);
    assert_stalled(&mut agent, &transport, 1).await;
    assert_pending(&mut receipt);
    std::fs::write(f.file("release"), "").unwrap();
    timeout(WAIT, agent).await.unwrap().unwrap().unwrap();
    assert_eq!(receipt.try_recv(), Ok(Delivery::Delivered));
    assert_eq!(
        std::fs::read_to_string(f.file("effects.txt")).unwrap(),
        "effect\n"
    );
    assert_eq!(
        std::fs::read_to_string(f.file("starts.txt")).unwrap(),
        "started\n"
    );
    let requests = transport.requests();
    assert_eq!(requests.len(), 2);
    let history = history(&requests[1]);
    let rendered = format!("{history:?}");
    assert_operator_once(&rendered, "Incorporate the completed tool results.");
    assert!(rendered.contains("completed"));
    assert!(rendered.find("completed").unwrap() < rendered.find("[operator]:").unwrap());
    assert!(rendered.contains("effect"));
    let expected = crate::events::EventContext {
        model: Some("input-test".to_string()),
        task_kind: None,
    };
    let mut saw_operator = false;
    while let Ok(event) = events.try_recv() {
        assert_eq!(
            event.corr_id(),
            &crate::events::CorrId::new().with_run(&run)
        );
        assert_eq!(event.context(), &expected, "{event:?}");
        saw_operator |= matches!(
            event.kind(),
            crate::events::EventKind::OperatorMessage { .. }
        );
    }
    assert!(saw_operator);
}

#[tokio::test]
async fn held_tool_cancellation_and_retirement_wake_with_queued_correction() {
    for termination in ["cancel", "drop", "replace"] {
        let transport = scripted(false, false, true, 0);
        let mut f = Fixture::new(&format!("input-held-tool-{termination}"));
        let mut agent = tokio::spawn(f.run(&transport));
        wait_for_tool_batch(f.dir.path()).await;
        let sender = f.sender();
        let mut receipt = correction(&sender, "Do not replay tools.");
        assert!(timeout(QUIET, &mut agent).await.is_err());
        assert_pending(&mut receipt);
        let _successor = match termination {
            "cancel" => {
                f.cancel.cancel();
                None
            }
            "drop" => {
                drop(f.factory);
                None
            }
            _ => Some(f.factory.next_session_for_stage("replacement", None)),
        };
        assert!(matches!(
            timeout(WAIT, agent).await.unwrap().unwrap(),
            Err(ClientError::Cancelled)
        ));
        assert_eq!(f.cancel.is_cancelled(), termination == "cancel");
        assert_eq!(transport.requests().len(), 1);
        assert!(!f.dir.path().join("release").exists());
        assert!(f
            .handle
            .resolve_input(&f.id.run_id, &f.id.stage_run_id, Some(&f.id.stage_name))
            .map(|(_, sender)| sender)
            .is_none());
    }
}

#[tokio::test]
async fn explicit_pause_survives_sender_drop_step_is_one_turn_and_resume_progresses() {
    let transport = scripted(true, true, false, 0);
    let mut f = Fixture::new("input-pause-step-resume");
    let mut agent = tokio::spawn(f.run(&transport));
    timeout(WAIT, transport.stalled.notified()).await.unwrap();
    let first = f.sender();
    let second = f
        .handle
        .clone()
        .resolve_input(&f.id.run_id, &f.id.stage_run_id, Some(&f.id.stage_name))
        .map(|(_, sender)| sender)
        .unwrap();
    drop(first);
    assert_stalled(&mut agent, &transport, 1).await;
    let pause = control(&second, "pause", InputControl::Pause);
    drop(second);
    assert_delivered(pause).await;
    assert_stalled(&mut agent, &transport, 1).await;
    assert!(!f.file("stepped.txt").exists());
    let sender = f
        .handle
        .clone()
        .resolve_input(&f.id.run_id, &f.id.stage_run_id, Some(&f.id.stage_name))
        .map(|(_, sender)| sender)
        .unwrap();
    assert_delivered(control(&sender, "step", InputControl::Step)).await;
    wait_until(|| f.file("stepped.txt").exists()).await;
    assert_stalled(&mut agent, &transport, 2).await;
    assert_eq!(
        std::fs::read_to_string(f.file("stepped.txt")).unwrap(),
        "one step"
    );
    assert_delivered(control(&sender, "resume", InputControl::Resume)).await;
    timeout(WAIT, agent).await.unwrap().unwrap().unwrap();
    assert_eq!(transport.requests().len(), 3);
}

#[tokio::test]
async fn held_partial_correction_receipt_is_separate_and_unread_progress_does_not_block() {
    let mut f = Fixture::new("input-partial-correction");
    // Subscribe but never consume progress: delivery is not an event acknowledgement.
    let (_sub, _unread) = crate::events::subscribe_run(&f.id.run_id);
    let transport = scripted(true, false, false, 0);
    let agent = tokio::spawn(f.run(&transport));
    timeout(WAIT, transport.stalled.notified()).await.unwrap();
    let sender = f.sender();
    let mut receipt = correction(&sender, "Use the new implementation.");
    assert_pending(&mut receipt);
    drop(sender);
    // Leave the receipt unread until after execution has ended.
    timeout(WAIT, agent).await.unwrap().unwrap().unwrap();
    assert_eq!(receipt.try_recv(), Ok(Delivery::Delivered));
    assert!(f
        .handle
        .resolve_input(&f.id.run_id, &f.id.stage_run_id, Some(&f.id.stage_name))
        .map(|(_, sender)| sender)
        .is_none());
    let requests = transport.requests();
    assert_eq!(requests.len(), 2);
    let history = history(&requests[1]);
    assert!(history.windows(2).any(|pair| pair
        == [
            Message::assistant(PARTIAL),
            Message::user("[operator]: Use the new implementation.")
        ]));
    let rendered = format!("{history:?}");
    assert_operator_once(&rendered, "Use the new implementation.");
    let systems = |request: &CompletionRequest| {
        request
            .chat_history
            .iter()
            .filter_map(|m| match m.as_ref() {
                Message::System { content } => Some(content.clone()),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(systems(&requests[0]), systems(&requests[1]));
}

#[tokio::test]
async fn inbox_bail_is_control_but_correction_bail_is_literal_text() {
    for bail_control in [false, true] {
        let transport = scripted(true, false, false, 0);
        let mut f = Fixture::new(if bail_control {
            "input-bail"
        } else {
            "input-literal-bail"
        });
        let agent = tokio::spawn(f.run(&transport));
        timeout(WAIT, transport.stalled.notified()).await.unwrap();
        let sender = f.sender();
        let receipt = if bail_control {
            sender.try_control("bail".into(), InputControl::Bail(None))
        } else {
            sender.try_send("bail-text".into(), "bail".into())
        }
        .unwrap();
        drop(sender);
        assert_delivered(receipt).await;
        let result = timeout(WAIT, agent).await.unwrap().unwrap();
        let requests = transport.requests();
        if bail_control {
            assert!(matches!(
                result,
                Err(ClientError::Bail { reason })
                    if reason == "operator bailed"
            ));
            assert_eq!(requests.len(), 1);
        } else {
            result.unwrap();
            assert_eq!(requests.len(), 2);
            assert!(requests[1]
                .chat_history
                .iter()
                .any(|message| message.as_ref() == &Message::user("[operator]: bail")));
        }
        assert!(f
            .handle
            .resolve_input(&f.id.run_id, &f.id.stage_run_id, Some(&f.id.stage_name))
            .map(|(_, sender)| sender)
            .is_none());
    }
}

#[tokio::test]
async fn cancelled_before_first_poll_never_requests_model() {
    let mut f = Fixture::new("input-cancel-before-poll");
    let transport = scripted(false, false, false, 0);
    f.cancel.cancel();

    let result = timeout(WAIT, f.run(&transport)).await.unwrap();
    assert!(matches!(result, Err(ClientError::Cancelled)));
    assert!(transport.requests().is_empty());
}

#[tokio::test]
async fn two_queued_inbox_steps_grant_exactly_two_turns() {
    let transport = scripted(true, true, false, 1);
    let mut f = Fixture::new("inbox-queued-steps");
    let mut agent = tokio::spawn(f.run(&transport));
    timeout(WAIT, transport.stalled.notified()).await.unwrap();
    let sender = f.sender();
    assert_delivered(control(&sender, "pause", InputControl::Pause)).await;
    // No await between sends: both permits must survive draining one inbox batch.
    let first = control(&sender, "step-1", InputControl::Step);
    let second = control(&sender, "step-2", InputControl::Step);
    assert_delivered(first).await;
    assert_delivered(second).await;
    wait_until(|| transport.requests().len() >= 3).await;
    assert_stalled(&mut agent, &transport, 3).await;
    assert_delivered(control(&sender, "resume", InputControl::Resume)).await;
    timeout(WAIT, agent).await.unwrap().unwrap().unwrap();
    assert_eq!(transport.requests().len(), 4);
}
