//! A request-recording transport with explicitly queued stream steps.
use futures::{stream, StreamExt};
use rig_core::completion::{CompletionRequest, Usage};
use rig_core::driver::{Exchange, Opened, Opening, Transport};
use rig_core::error::{EncodeError, ProviderError};
use rig_core::test_utils::{MockDecoder, MockDocument, MockScript};
use rig_core::test_utils::{MockFrame, MockStreamEvent as Event};
use rig_core::wire::{Decoder, Descriptor, Flow, Mode, Out, Request, Wire, WireEvent};
use rig_core::{
    driver::{DynModel, Model},
    operation::Completion,
};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

pub(crate) enum Step {
    Events(Vec<Event>),
    WaitBeforeOpen {
        started: Arc<Notify>,
        release: Arc<Notify>,
    },
    Wait {
        started: Arc<Notify>,
        release: Arc<Notify>,
    },
}

#[derive(Clone, Default)]
pub(crate) struct Scripted {
    pub stalled: Arc<Notify>,
    pub release: Arc<Notify>,
    state: Arc<Mutex<ScriptState>>,
}

#[derive(Default)]
struct ScriptState {
    requests: Vec<CompletionRequest>,
    turns: VecDeque<Vec<Step>>,
}

impl Scripted {
    pub(crate) fn new(turns: impl IntoIterator<Item = Vec<Event>>) -> Self {
        Self::steps(turns.into_iter().map(|events| vec![Step::Events(events)]))
    }

    pub(crate) fn steps(turns: impl IntoIterator<Item = Vec<Step>>) -> Self {
        Self {
            state: Arc::new(Mutex::new(ScriptState {
                turns: turns.into_iter().collect(),
                ..ScriptState::default()
            })),
            ..Self::default()
        }
    }

    pub(crate) fn requests(&self) -> Vec<CompletionRequest> {
        self.state.lock().unwrap().requests.clone()
    }

    pub(crate) fn erase(self, id: &str) -> DynModel<Completion> {
        Model::new(MockScript::default().with_id(id), self).erase()
    }
}

impl<W> Transport<W> for Scripted
where
    W: Wire<Payload = CompletionRequest, Frame = MockFrame>,
{
    fn send(&self, request: CompletionRequest, _: Exchange) -> Opening<MockFrame> {
        let mut steps = {
            let mut state = self.state.lock().unwrap();
            let steps = state.turns.pop_front().expect("unexpected model request");
            state.requests.push(request);
            steps
        };
        let before_open = if matches!(steps.first(), Some(Step::WaitBeforeOpen { .. })) {
            Some(steps.remove(0))
        } else {
            None
        };
        let events = stream::iter(steps)
            .then(|step| async move {
                match step {
                    Step::Events(events) => events,
                    Step::WaitBeforeOpen { .. } => {
                        panic!("WaitBeforeOpen must be the first step of a turn")
                    }
                    Step::Wait { started, release } => {
                        started.notify_one();
                        release.notified().await;
                        Vec::new()
                    }
                }
            })
            .flat_map(stream::iter)
            .map(MockFrame::Event)
            .map(Ok);
        Opening::new(async move {
            if let Some(Step::WaitBeforeOpen { started, release }) = before_open {
                started.notify_one();
                release.notified().await;
            }
            Ok(Opened::new(events))
        })
    }
}

// Mock final_response ends a successful stream. End with usage and fail in the
// same decoder step instead, modelling a provider failure with billed counters.
#[derive(Clone)]
pub(crate) struct ReportedFailureWire(MockScript, u64);
impl ReportedFailureWire {
    pub(crate) fn new(id: &str, failed_tokens: u64) -> Self {
        Self(MockScript::default().with_id(id), failed_tokens)
    }
}
impl Wire for ReportedFailureWire {
    type Op = Completion;
    type Payload = CompletionRequest;
    type Frame = MockFrame;
    type Event = MockFrame;
    type Reassembler = MockDocument;
    type Decoder<'id> = ReportedFailureDecoder<'id>;
    fn describe(&self) -> Descriptor<'_> {
        self.0.describe()
    }
    fn encode(&self, request: Request<Self>, mode: Mode) -> Result<Self::Payload, EncodeError> {
        self.0.encode(request, mode)
    }
    fn decoder<'id>(&self) -> Self::Decoder<'id> {
        ReportedFailureDecoder(self.0.decoder(), self.1)
    }
}
pub(crate) struct ReportedFailureDecoder<'id>(MockDecoder<'id>, u64);
impl<'id> Decoder<'id, Completion, MockFrame> for ReportedFailureDecoder<'id> {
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
            if finish.usage.input_tokens == Some(self.1) {
                let _ = out.end(finish.clone());
                return Err(ProviderError::Truncated);
            }
        }
        self.0.decode(event, out)
    }
}

use serde_json::json;
pub(crate) fn named_mock(id: &str, turns: impl IntoIterator<Item = Vec<Event>>) -> ScriptedModel {
    ScriptedModel {
        id: id.into(),
        transport: Scripted::new(turns),
    }
}

#[derive(Clone)]
pub(crate) struct ScriptedModel {
    id: String,
    pub(crate) transport: Scripted,
}
impl ScriptedModel {
    pub(crate) fn from_steps(id: &str, turns: impl IntoIterator<Item = Vec<Step>>) -> Self {
        Self {
            id: id.into(),
            transport: Scripted::steps(turns),
        }
    }
    pub(crate) fn erase(self) -> DynModel<Completion> {
        self.transport.erase(&self.id)
    }
    pub(crate) fn requests(&self) -> Vec<CompletionRequest> {
        self.transport.requests()
    }
}

pub(crate) fn usage(tokens: u64) -> Event {
    Event::final_response(
        Usage::new()
            .input_tokens(tokens)
            .output_tokens(tokens / 10)
            .cached_input_tokens(tokens / 2),
    )
}

pub(crate) fn done(tokens: u64) -> Vec<Event> {
    vec![
        Event::tool_call("done", "Done", json!({"summary":"finished"})),
        usage(tokens),
    ]
}

pub(crate) fn held_model(
    id: &str,
    first: Vec<Event>,
    waiting: Arc<Notify>,
    before_open: bool,
) -> (DynModel<Completion>, Scripted) {
    let release = Arc::new(Notify::new());
    let hold = if before_open {
        Step::WaitBeforeOpen {
            started: waiting,
            release,
        }
    } else {
        Step::Wait {
            started: waiting,
            release,
        }
    };
    let transport = Scripted::steps([vec![Step::Events(first)], vec![hold]]);
    (transport.clone().erase(id), transport)
}

/// A transport whose frames never resolve — the stream hangs forever.
#[derive(Clone)]
pub(crate) struct PendingTransport;

impl Transport<MockScript> for PendingTransport {
    fn send(&self, _request: CompletionRequest, _exchange: Exchange) -> Opening<MockFrame> {
        Opening::ready(Opened::new(futures::stream::pending()))
    }
}

use crate::events::{CorrId, EventKind};
type Attempts = Vec<(CorrId, crate::events::ModelCallUsage)>;
type LiveUsage = Vec<(crate::events::UsageStats, Option<u64>, Option<u64>)>;

pub(crate) fn usage_events(
    events: Vec<crate::events::DispatchEvent<EventKind>>,
) -> (Attempts, LiveUsage) {
    let mut attempts = Vec::new();
    let mut live = Vec::new();
    for event in events {
        match event.kind() {
            EventKind::ModelCallUsage { usage } => {
                attempts.push((event.corr_id().clone(), usage.clone()))
            }
            EventKind::TokenUsage {
                usage,
                last_prompt_tokens,
                last_cached_input_tokens,
                ..
            } => live.push((
                usage.clone(),
                *last_prompt_tokens,
                *last_cached_input_tokens,
            )),
            _ => {}
        }
    }
    (attempts, live)
}
