//! A request-recording transport with explicitly queued stream steps.
use crate::clients::backend::RunParams;
use futures::{stream, StreamExt};
use rig_core::completion::message::{Message, ToolResultContent, UserContent};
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

pub(crate) struct ScriptedBackend(pub(crate) ScriptedModel);

#[async_trait::async_trait]
impl Backend for ScriptedBackend {
    async fn run(
        &self,
        params: RunParams,
        interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        use crate::clients::agent::agent_loop::{loop_opts, run_agent_loop, RunContext};
        let prompt = params.prompt.clone();
        let cancel = params.cancel_token.clone().unwrap();
        run_agent_loop(
            self.0.clone().erase(),
            &prompt,
            RunContext::from_params(params),
            cancel,
            loop_opts(None),
            interactive,
        )
        .await
    }

    fn model(&self) -> &str {
        "chat-script"
    }

    fn resolved_params(&self) -> Option<crate::clients::params::ResolvedParams> {
        Some(Default::default())
    }

    fn build_model(
        &self,
        _: &str,
    ) -> Option<rig_core::driver::DynModel<rig_core::operation::Completion>> {
        Some(self.0.clone().erase())
    }
}

pub(crate) enum Step {
    Events(Vec<Event>),
    HttpError {
        status: http::StatusCode,
        body: String,
    },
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
        if matches!(steps.first(), Some(Step::HttpError { .. })) {
            let Step::HttpError { status, body } = steps.remove(0) else {
                unreachable!()
            };
            return Opening::new(
                async move { Err(ProviderError::from_http_response(status, body)) },
            );
        }
        let before_open = if matches!(steps.first(), Some(Step::WaitBeforeOpen { .. })) {
            Some(steps.remove(0))
        } else {
            None
        };
        let events = stream::iter(steps)
            .then(|step| async move {
                match step {
                    Step::Events(events) => events,
                    Step::HttpError { .. } => {
                        panic!("HttpError must be the first step of a turn")
                    }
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
pub(crate) struct ReportedFailureWire(MockScript, Option<u64>, Arc<std::sync::atomic::AtomicBool>);
impl ReportedFailureWire {
    pub(crate) fn new(id: &str, failed_tokens: u64) -> Self {
        Self(
            MockScript::default().with_id(id),
            Some(failed_tokens),
            Arc::default(),
        )
    }

    /// Fail encode once with a retryable request error, then delegate to MockScript.
    pub(crate) fn failing_once(first_call_error: Arc<std::sync::atomic::AtomicBool>) -> Self {
        Self(MockScript::default(), None, first_call_error)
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
        if self.2.swap(false, std::sync::atomic::Ordering::SeqCst) {
            return Err(EncodeError::request("transient encode failure"));
        }
        self.0.encode(request, mode)
    }
    fn decoder<'id>(&self) -> Self::Decoder<'id> {
        ReportedFailureDecoder(self.0.decoder(), self.1)
    }
}
pub(crate) struct ReportedFailureDecoder<'id>(MockDecoder<'id>, Option<u64>);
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
            if self.1.is_some() && finish.usage.input_tokens == self.1 {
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
    /// Empty turns stall until cancelled; nonempty turns emit their events.
    pub(crate) fn from_turns(id: &str, turns: impl IntoIterator<Item = Vec<Event>>) -> Self {
        Self {
            id: id.into(),
            transport: Scripted::steps(turns.into_iter().map(|events| {
                if events.is_empty() {
                    vec![Step::Wait {
                        started: Arc::new(Notify::new()),
                        release: Arc::new(Notify::new()),
                    }]
                } else {
                    vec![Step::Events(events)]
                }
            })),
        }
    }
    pub(crate) fn erase(self) -> DynModel<Completion> {
        self.transport.erase(&self.id)
    }
    pub(crate) fn requests(&self) -> Vec<CompletionRequest> {
        self.transport.requests()
    }
}

pub(crate) fn scripted_turn(events: impl IntoIterator<Item = Event>) -> Vec<Event> {
    events
        .into_iter()
        .chain([Event::final_response_with_default_usage()])
        .collect()
}

pub(crate) fn task_call(id: &str, kind: &str, prompt: &str) -> Event {
    Event::tool_call(id, "Task", json!({"kind":kind,"prompt":prompt}))
}

pub(crate) fn bash_call(id: &str, command: &str) -> Event {
    Event::tool_call(id, "Bash", json!({"command": command}))
}

pub(crate) fn read_call(id: &str, path: impl AsRef<std::path::Path>) -> Event {
    Event::tool_call(id, "Read", json!({"file_path": path.as_ref()}))
}

pub(crate) fn write_call(id: &str, path: impl AsRef<std::path::Path>, content: &str) -> Event {
    Event::tool_call(
        id,
        "Write",
        json!({"file_path":path.as_ref(), "content":content}),
    )
}

pub(crate) fn reply_turn(text: &str, summary: &str) -> Vec<Event> {
    scripted_turn([Event::text(text), done_call("done1", summary)])
}

pub(crate) fn finished_turn(id: &str, summary: &str) -> Vec<Event> {
    scripted_turn([done_call(id, summary)])
}

pub(crate) fn done_call(id: &str, summary: &str) -> Event {
    Event::tool_call(id, "Done", json!({"summary": summary}))
}

fn tool_result_text(content: &ToolResultContent) -> Option<&str> {
    match content {
        ToolResultContent::Text(text) => Some(text.text.as_str()),
        _ => None,
    }
}

/// Collect each tool result's text blocks, preserving history order.
pub(crate) fn request_tool_results(request: &CompletionRequest) -> Vec<String> {
    request
        .chat_history
        .iter()
        .filter_map(|message| match message.as_ref() {
            Message::User { content } => Some(content.as_slice()),
            _ => None,
        })
        .flatten()
        .filter_map(|content| {
            let UserContent::ToolResult(result) = content else {
                return None;
            };
            Some(result.content.iter().filter_map(tool_result_text).collect())
        })
        .collect()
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
    vec![done_call("done", "finished"), usage(tokens)]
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
type LiveUsage = Vec<(Option<u64>, Option<u64>)>;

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
                last_prompt_tokens,
                last_cached_input_tokens,
            } => live.push((*last_prompt_tokens, *last_cached_input_tokens)),
            _ => {}
        }
    }
    (attempts, live)
}

use super::{task::TaskModel, task_models::TaskModelSelector};
use crate::clients::{
    backend::Backend, compaction::ResolvedRequestContext, error::ClientError,
    interactive::InteractiveSession,
};
use std::collections::HashMap;

// Observe the context consumed by real render_turn auto-compaction.
pub(crate) struct ContextProbe {
    pub(crate) provider: &'static str,
    pub(crate) seen: Arc<std::sync::Mutex<Vec<ResolvedRequestContext>>>,
}

#[async_trait::async_trait]
impl crate::clients::backend::Backend for ContextProbe {
    async fn run(
        &self,
        _: crate::clients::backend::RunParams,
        _: InteractiveSession,
    ) -> Result<crate::clients::protocol::CompletedRun, ClientError> {
        unreachable!("compaction observer must not run a model")
    }
    fn model(&self) -> &str {
        "mock"
    }
    fn name(&self) -> &'static str {
        self.provider
    }
    fn supports_compaction(&self) -> bool {
        true
    }
    async fn compact(
        &self,
        messages: &[Message],
        context: &ResolvedRequestContext,
    ) -> Result<Option<crate::clients::protocol::CompactionResult>, ClientError> {
        assert!(!messages.is_empty());
        assert_eq!(context.provider, self.provider);
        // Record each parent/child phase once despite repeated compaction.
        let mut seen = self.seen.lock().unwrap();
        let attribution = context.usage_attribution.as_ref().unwrap();
        if seen.last().is_none_or(|last| {
            last.usage_attribution.as_ref().unwrap().agent_id != attribution.agent_id
        }) {
            seen.push(context.clone());
        }
        Ok(Some(crate::clients::protocol::CompactionResult {
            block: Some(crate::clients::protocol::CompactionBlock {
                content: "summary".into(),
                signature: "test-signature".into(),
                encrypted_content: None,
                tool_changes: None,
            }),
            input_tokens: Some(1),
            output_tokens: Some(1),
        }))
    }
}

pub(crate) fn task_model(
    child: &ScriptedModel,
    backend: Option<Arc<dyn Backend>>,
    max_tokens: Option<u64>,
) -> TaskModel {
    TaskModel {
        model: child.clone().erase(),
        event_model: Some("model://test/model".into()),
        backend,
        temperature: None,
        max_tokens,
        extra: None,
        preserve_reasoning: None,
    }
}

pub(crate) fn task_selector(
    kind: crate::task_kind::TaskKind,
    child: &ScriptedModel,
    backend: Option<Arc<dyn Backend>>,
    max_tokens: Option<u64>,
) -> Option<TaskModelSelector> {
    use super::task_models::{sync_factory, TaskModelSelector};
    let selected = task_model(child, backend, max_tokens);
    TaskModelSelector::new(
        HashMap::from([(
            crate::task_kind::TaskModelKey::Kind(kind),
            "test/model".into(),
        )]),
        sync_factory(move |_spec| Ok(selected.clone())),
    )
}

use super::agent_loop::{loop_opts, run_agent_loop, test_ctx, LoopOpts, RunContext};
use super::done_assess::DoneAssessment;
use crate::clients::cancel::CancelToken;
use crate::clients::conversation::Conversation;
use crate::clients::protocol::{CompletedRun, UsageStats};
use crate::test_support::assert_contains;
use rig_core::test_utils::MockStreamEvent;

pub(crate) fn run_context(cwd: Option<std::path::PathBuf>) -> RunContext {
    let mut ctx = test_ctx(cwd);
    set_idle_timeout(&mut ctx, 5.0);
    ctx
}

pub(crate) async fn run_test_loop(
    model: rig_core::driver::DynModel<Completion>,
    prompt: &str,
    ctx: RunContext,
) -> Result<CompletedRun, ClientError> {
    run_agent_loop(
        model,
        prompt,
        ctx,
        CancelToken::new(),
        loop_opts(None),
        InteractiveSession::unattached(),
    )
    .await
}

pub(crate) fn set_idle_timeout(ctx: &mut RunContext, seconds: f64) {
    ctx.idle_timeout = seconds;
    ctx.params.idle_timeout = Some(seconds);
}

pub(crate) struct LoopFixture {
    pub(crate) _sandbox: tempfile::TempDir,
    pub(crate) path: std::path::PathBuf,
    pub(crate) ctx: RunContext,
    pub(crate) model: ScriptedModel,
}

impl LoopFixture {
    pub(crate) fn new() -> Self {
        let sandbox = tempfile::tempdir().unwrap();
        let path = sandbox.path().to_path_buf();
        Self {
            ctx: run_context(Some(path.clone())),
            _sandbox: sandbox,
            path,
            model: named_mock("mock", []),
        }
    }

    pub(crate) fn configure(&mut self, configure: impl FnOnce(&mut RunContext)) -> &mut Self {
        configure(&mut self.ctx);
        self
    }

    pub(crate) fn idle_timeout(&mut self, seconds: f64) {
        set_idle_timeout(&mut self.ctx, seconds);
    }

    pub(crate) fn task_models(&mut self, models: Option<TaskModelSelector>) {
        self.ctx.params.task_models = models;
    }

    pub(crate) fn nudge_budget(&mut self, budget: usize) {
        self.ctx.completion_nudge_budget = budget;
    }

    pub(crate) fn conversation(&mut self, conversation: Box<dyn Conversation>) {
        self.ctx.prepopulated_conversation = conversation;
    }

    pub(crate) fn file(&self, name: &str, content: &str) -> std::path::PathBuf {
        let path = self.path.join(name);
        std::fs::write(&path, content).unwrap();
        path
    }

    pub(crate) fn artifacts(&mut self, paths: Vec<std::path::PathBuf>, budget: usize) {
        self.ctx.expected_artifact_paths = paths;
        self.ctx.reminder_budget = budget;
        self.ctx.completion_nudge_budget = 0;
    }

    pub(crate) async fn finish_tools(
        &mut self,
        prompt: &str,
        calls: impl IntoIterator<Item = MockStreamEvent>,
        text: &str,
    ) -> CompletedRun {
        self.script_tools(calls, text);
        self.finish(prompt).await
    }

    pub(crate) async fn finish(&self, prompt: &str) -> CompletedRun {
        self.run_with_opts(prompt, loop_opts(None)).await
    }

    pub(crate) async fn reply(&mut self, prompt: &str, text: &str, summary: &str) -> CompletedRun {
        self.run(prompt, [reply_turn(text, summary)]).await
    }

    pub(crate) fn script_tools(
        &mut self,
        calls: impl IntoIterator<Item = MockStreamEvent>,
        text: &str,
    ) {
        self.script([scripted_turn(calls), reply_turn(text, "done")]);
    }

    pub(crate) fn script(&mut self, turns: impl IntoIterator<Item = Vec<MockStreamEvent>>) {
        self.model = ScriptedModel::from_turns("mock", turns);
    }

    pub(crate) fn execute<'a>(
        &self,
        model: DynModel<Completion>,
        prompt: &'a str,
        cancel: Arc<CancelToken>,
        opts: LoopOpts<'a>,
    ) -> impl std::future::Future<Output = Result<CompletedRun, ClientError>> + use<'a> {
        run_agent_loop(
            model,
            prompt,
            self.ctx.clone(),
            cancel,
            opts,
            InteractiveSession::unattached(),
        )
    }

    pub(crate) async fn run_with_opts(&self, prompt: &str, opts: LoopOpts<'_>) -> CompletedRun {
        self.execute(self.model.clone().erase(), prompt, CancelToken::new(), opts)
            .await
            .unwrap()
    }

    pub(crate) async fn run(
        &mut self,
        prompt: &str,
        turns: impl IntoIterator<Item = Vec<MockStreamEvent>>,
    ) -> CompletedRun {
        self.script(turns);
        self.finish(prompt).await
    }

    pub(crate) fn spawn_cancellable(
        &self,
        model: DynModel<Completion>,
        prompt: &'static str,
        cancel: Arc<CancelToken>,
    ) -> tokio::task::JoinHandle<Result<CompletedRun, ClientError>> {
        tokio::spawn(self.execute(model, prompt, cancel, loop_opts(None)))
    }

    pub(crate) fn spawn(
        &self,
        prompt: &'static str,
    ) -> tokio::task::JoinHandle<Result<CompletedRun, ClientError>> {
        self.spawn_cancellable(self.model.clone().erase(), prompt, CancelToken::new())
    }
}

impl LoopFixture {
    pub(crate) fn baseline(&mut self, run: &str) {
        self.configure(|ctx| {
            *ctx = test_ctx(None);
            ctx.params.gremlin_id = Some(run.into());
            ctx.params.output_corr_id = ctx.params.output_corr_id.clone().with_run(run);
            let usage = UsageStats {
                prompt_tokens: Some(1000),
                completion_tokens: Some(2000),
                cached_input_tokens: Some(3000),
                cache_creation_input_tokens: Some(4000),
                reasoning_tokens: Some(5000),
                turns: 7,
            };
            let record = crate::events::ModelCallUsage {
                request_id: "prior-chat-request".into(),
                request_kind: String::new(),
                provider: "test".into(),
                model: "test".into(),
                agent_id: String::new(),
                reported: true,
                completed: true,
                raw: serde_json::Value::Null,
                usage,
            };
            ctx.params.usage_history = vec![record];
            assert_eq!(ctx.params.clone().usage_history[0].usage.turns, 7);
        });
    }
}

impl LoopFixture {
    pub(crate) fn identified(mut self, id: &str) -> Self {
        self.ctx.params.gremlin_id = Some(id.into());
        self.ctx.params.output_corr_id = self.ctx.params.output_corr_id.clone().with_run(id);
        self
    }

    pub(crate) fn assert_request_count(&self, expected: usize, reason: &str) {
        assert_eq!(self.model.requests().len(), expected, "{reason}");
    }

    pub(crate) fn assert_request_text(&self, index: usize, text: &str) {
        assert_contains(
            format!("{:?}", self.model.requests()[index].chat_history),
            text,
        );
    }

    pub(crate) fn script_task(&mut self, prompt: &str) {
        self.script([
            scripted_turn([task_call("t1", "Scout", prompt)]),
            finished_turn("d1", "outer done"),
        ]);
    }

    pub(crate) fn select_scout(&mut self, max_tokens: Option<u64>) -> ScriptedModel {
        let child = named_mock("scout", [reply_turn("scout result", "scout result")]);
        self.ctx.params.task_models =
            task_selector(crate::task_kind::TaskKind::Scout, &child, None, max_tokens);
        child
    }

    pub(crate) fn assessed(reminder_budget: usize, check: DoneAssessment) -> Self {
        let mut fixture = Self::new();
        fixture.assess(reminder_budget, check);
        fixture
    }

    pub(crate) fn assess(&mut self, reminder_budget: usize, check: DoneAssessment) {
        self.ctx.params.done = Some(check);
        self.ctx.reminder_budget = reminder_budget;
        self.ctx.completion_nudge_budget = 0;
    }
}
