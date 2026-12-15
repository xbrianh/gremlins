//! Executor dispatch tests against native bus envelopes, not attachment projections.
use super::{
    gremlin::Gremlin,
    run::{run_chat_stage, run_stage},
    stage_boundary::StageInvocation,
    state,
    supervisor::run_registry::RunRegistry,
    test_harness::{exec, GremlinBuilder},
};
use crate::clients::backend::ClientError::Runtime;
use crate::{
    artifacts::uri::Uri,
    builders::{
        agent::AgentBuilder as Agent,
        artifacts::output,
        composite::{ParallelBuilder as Parallel, SequenceBuilder as Sequence},
        exec::ExecBuilder as Exec,
    },
    clients::{
        backend::{Backend, ClientError, RunParams},
        cancel::CancelToken,
        client::{install_test_backend, ModelURI},
        execution_input::{Delivery, InputRejected, INPUT_CAPACITY},
        interactive::{
            InteractiveHandle, InteractiveSession, InteractiveSessionFactory as Sessions,
        },
        protocol::CompletedRun,
    },
    definition::{ExecutorStage, StageSpec},
    events::{CorrId, DispatchEvent, EventKind, EventKind::*},
    test_support::{assert_contains, position, within, Sandbox, Subscription},
};
use gremlins_magic_bus::HIERARCHY_SEPARATOR;
use serde_json::{json, to_value, Map, Value};
use std::{collections::HashSet, sync::Arc};
use tokio::sync::Notify;

macro_rules! built {
    ($builder:expr) => {
        $builder.build().unwrap()
    };
}
const OUTER: &str = "outer";
const STREAMS: [&str; 2] = ["OUT_MARKER", "ERR_MARKER"];
const TURN: &str = "chat-0001";
const READY: &str = "artifact://ready";
type Event = DispatchEvent<EventKind>;
type Store = Arc<dyn state::StateStore + Send + Sync>;
type RunResult = Result<(), super::RunError>;
type Task = tokio::task::JoinHandle<(Gremlin, RunResult)>;
fn single<'a>(events: &[&'a Event]) -> &'a Event {
    assert_eq!(events.len(), 1);
    events[0]
}
fn payload(event: &Event) -> Value {
    to_value(event.kind()).unwrap()
}
macro_rules! assert_kind {
    ($event:expr, $($json:tt)+) => {
        assert_eq!(payload($event), json!($($json)+));
    };
}
macro_rules! selectors {
    ($($name:ident => $pattern:pat $(if $guard:expr)?,)*) => {
        $(fn $name(kind: &EventKind) -> bool { matches!(kind, $pattern $(if $guard)?) })*
    };
}
selectors! {
    chat_marker => StreamChunk { text } if text == "CHAT_MARKER",
    chat_session => LogLine { line, .. } if line.starts_with("chat backend session: "),
    backend_marker => LogLine { line, .. } if line == "backend entered",
    is_transition => StageTransition { .. },
    is_boundary => StageBoundary { .. },
    is_content => ExecOutput { .. } | LogLine { .. },
    is_active => StageBoundary { active: true, .. },
}
fn patch(g: &mut Gremlin, key: &str, value: &str) {
    g.state.patch(&[], json!({key: value}).as_object().unwrap());
}
fn stage_run(event: &Event) -> &str {
    event.corr_id().stage_run_id().unwrap()
}
struct Fixture {
    _sandbox: Sandbox,
    gremlin: Option<Gremlin>,
    node: Arc<ExecutorStage>,
    handle: Option<InteractiveHandle>,
    bus: Subscription,
    store: Store,
    trace: Trace,
    running: Option<Task>,
    cancel: Arc<CancelToken>,
    chat: bool,
}
impl Fixture {
    fn assert_active(&self, case: &str, count: usize) {
        let expected = active_boundaries(&self.trace.events);
        assert_eq!(expected.len(), count, "{case}: count");
        assert_eq!(active_invocations(&*self.store), expected, "{case}: active");
    }
    fn subscriptions<const N: usize>(&mut self, names: [&str; N]) -> [Subscription; N] {
        let prefix = CorrId::new().with_run(&self.trace.run);
        names.map(|name| Subscription::new(prefix.clone().with_stage(name)))
    }
    async fn new(stage: StageSpec, chat: bool) -> Self {
        let (sandbox, mut g) = GremlinBuilder::new([stage]).random_id().build();
        let node = Arc::new(g.definition.next_stage().await.unwrap());
        let handle = if chat {
            let (sessions, handle) = Sessions::for_chat();
            handle.set_input_registry(g.execution_inputs.clone());
            g.interactive_sessions = Some(sessions);
            patch(&mut g, "kind", "chat");
            Some(handle)
        } else {
            None
        };
        let bus = Subscription::for_run(&g);
        let store = g.state.store_handle();
        let trace = Trace::new(g.id.to_string(), Vec::new());
        Self {
            _sandbox: sandbox,
            gremlin: Some(g),
            node,
            handle,
            bus,
            store,
            trace,
            running: None,
            cancel: CancelToken::new(),
            chat,
        }
    }
    fn pipeline_sessions(&mut self) -> InteractiveHandle {
        let (sessions, handle) = Sessions::for_pipeline();
        self.gremlin.as_mut().unwrap().interactive_sessions = Some(sessions);
        handle
    }
    async fn nested(stage: StageSpec, leaf: &str, kind: &str) -> RunResult {
        let (result, trace) = Self::run(sequence(OUTER, [stage])).await;
        trace.nested(leaf, kind);
        result
    }
    async fn with_ready(stage: StageSpec) -> Self {
        let fx = Self::new(stage, false).await;
        let uri = Uri::parse(READY).unwrap();
        fx.store.write_into_registry(&uri, "ready").await.unwrap();
        fx
    }
    fn spawn(&mut self) -> Option<String> {
        let mut g = self.gremlin.take().unwrap();
        let node = self.node.clone();
        self.cancel = CancelToken::new();
        let token = self.cancel.clone();
        let (run, store) = (&self.trace.run, self.store.clone());
        let invocation = self
            .chat
            .then(|| StageInvocation::new(run, TURN, "agent", Some("turn-0001"), store));
        if let Some(invocation) = &invocation {
            let id = &invocation.stage_run_id;
            let active = json!(active_invocations(&*self.store));
            assert_eq!(active, json!({id: {"stage": TURN, "stage_type": "agent"}}));
        }
        let id = invocation.as_ref().map(|value| value.stage_run_id.clone());
        self.running = Some(tokio::spawn(async move {
            g.cancel_token = Some(token);
            let result = match invocation {
                Some(invocation) => run_chat_stage(&node, &mut g, invocation).await,
                None => run_stage(&node, &mut g).await,
            };
            (g, result)
        }));
        id
    }
    async fn until(&mut self, case: &str, marker: fn(&EventKind) -> bool) -> Event {
        let events = self.bus.until(case, marker).await;
        self.trace.events.extend(events);
        self.trace.events.last().unwrap().clone()
    }
    fn trace(&mut self) -> Trace {
        let active = active_invocations(&*self.store);
        assert!(active.is_empty(), "invocations leaked");
        self.trace.events.extend(self.bus.drain());
        Trace::new(&self.trace.run, std::mem::take(&mut self.trace.events))
    }
    async fn finish(&mut self, case: &str, outcome: Outcome, kind: &str) -> Trace {
        let mut task = self.running.take().unwrap();
        if outcome == Cancel {
            self.cancel.cancel();
        }
        let joined = within(10, case, &mut task).await;
        let (g, result) = joined.unwrap_or_else(|error| panic!("{case}: task join: {error}"));
        self.gremlin = Some(g);
        assert_eq!(result.is_ok(), outcome == Success, "{case}: {result:?}");
        if let Err(error) = result {
            let expected = format!("scripted {kind} failure");
            assert!(error.to_string().contains(&expected), "{case}: {error}");
        }
        self.trace()
    }
    // Aborting drops the task's gremlin, so the fixture cannot be reused.
    async fn abort(mut self, case: &str) -> Trace {
        let mut task = self.running.take().unwrap();
        task.abort();
        let error = within(10, case, &mut task)
            .await
            .err()
            .expect("aborted task completed");
        assert!(error.is_cancelled(), "{case}: {error}");
        self.trace()
    }
    async fn assert_excluded(&mut self, prefix: CorrId) {
        let mut exact = Subscription::new(prefix);
        self.success().await;
        assert!(exact.drain().is_empty());
    }
    async fn run(stage: StageSpec) -> (RunResult, Trace) {
        Self::new(stage, false).await.dispatch().await
    }
    async fn success(&mut self) -> Trace {
        let (result, trace) = self.dispatch().await;
        result.unwrap();
        trace
    }
    async fn dispatch(&mut self) -> (RunResult, Trace) {
        let result = run_stage(&self.node, self.gremlin.as_mut().unwrap()).await;
        (result, self.trace())
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Success,
    Failure,
    Cancel,
}
use Outcome::*;
fn active_invocations(store: &dyn state::StateStore) -> Map<String, Value> {
    let value = store
        .read_field("active_invocations")
        .expect("invocation bookkeeping must be persisted");
    serde_json::from_value(value).expect("active_invocations must be a map")
}
fn active_boundaries(events: &[Event]) -> Map<String, Value> {
    let mut active = Map::new();
    for event in events.iter().filter(|e| is_active(e.kind())) {
        let v = payload(event);
        let value = json!({"stage": v["stage"], "stage_type": v["stage_type"]});
        active.insert(v["stage_run_id"].as_str().unwrap().into(), value);
    }
    active
}
struct Trace {
    run: String,
    events: Vec<Event>,
}
impl Trace {
    fn select(&self, predicate: impl Fn(&EventKind) -> bool) -> Vec<&Event> {
        let matches = |event: &&Event| predicate(event.kind());
        self.events.iter().filter(matches).collect()
    }
    fn drain(&self, subscription: &mut Subscription) -> Self {
        Self::new(&self.run, subscription.drain())
    }
    fn new(run: impl Into<String>, events: Vec<Event>) -> Self {
        Self {
            run: run.into(),
            events,
        }
    }
    fn filtered(&self, predicate: impl Fn(&Event) -> bool) -> Self {
        let mut events = self.events.clone();
        events.retain(predicate);
        Self::new(&self.run, events)
    }
    fn pair(&self, events: &[&Event], name: &str, kind: &str) {
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].corr_id(), events[1].corr_id());
        self.ordered(name, events[0], events[1]);
        for (event, active) in events.iter().zip([true, false]) {
            let id = stage_run(event);
            assert!(!id.is_empty(), "{name}: empty stage run");
            assert_kind!(event, {
                "type": "stage_boundary", "stage": name,
                "stage_run_id": id, "stage_type": kind, "active": active
            });
            let route = (event.corr_id().run(), event.corr_id().stage());
            assert_eq!(route, (Some(self.run.as_str()), Some(name)), "{name}");
        }
    }
    fn ordered(&self, case: &str, first: &Event, last: &Event) {
        let events = &self.events;
        let (first, last) = (position(case, events, first), position(case, events, last));
        assert!(first < last, "{case}: event order: {events:?}");
    }
    fn routed_between(&self, pair: &[&Event], event: &Event) {
        assert_eq!(event.corr_id(), pair[0].corr_id());
        self.enclosed(pair, event);
    }
    fn enclosed(&self, pair: &[&Event], event: &Event) {
        self.ordered("after start", pair[0], event);
        self.ordered("before end", event, pair[1]);
    }
    fn stage_pair(&self, name: &str, kind: &str) -> Vec<&Event> {
        self.pairs(&[(0, 1, name, kind)])
    }
    fn pairs(&self, pairs: &[(usize, usize, &str, &str)]) -> Vec<&Event> {
        let boundaries = self.select(is_boundary);
        let count = pairs.iter().map(|pair| pair.1).max().unwrap() + 1;
        assert_eq!(boundaries.len(), count, "boundary count");
        for &(start, end, name, kind) in pairs {
            self.pair(&[boundaries[start], boundaries[end]], name, kind);
        }
        boundaries
    }
    fn nested(&self, leaf: &str, kind: &str) -> Vec<&Event> {
        self.pairs(&[
            (0, 3, OUTER, "sequence"),
            (1, 2, &format!("{OUTER}{HIERARCHY_SEPARATOR}{leaf}"), kind),
        ])
    }
    fn envelopes(&self, pair: &[&Event]) {
        let (mut streams, mut logs) = ([false; 2], 0);
        for event in self.select(is_content) {
            let v = payload(event);
            if let Some(stderr) = v["is_stderr"].as_bool() {
                let i = usize::from(stderr);
                streams[i] |= v["text"].as_str().unwrap().contains(STREAMS[i]);
            } else {
                logs += 1;
            }
            self.routed_between(pair, event);
        }
        let events = &self.events;
        assert_eq!(streams, [true, true], "undrained streams: {events:?}");
        assert!(logs >= 2, "preparation and streaming logs");
    }
}
fn streams(name: &str, prefix: &str, rc: i32) -> StageSpec {
    exec(
        name,
        &format!("printf '{prefix}OUT_MARKER\\n'; printf '{prefix}ERR_MARKER\\n' >&2; exit {rc}"),
    )
}
fn sequence(name: &str, stages: impl IntoIterator<Item = StageSpec>) -> StageSpec {
    built!(stages
        .into_iter()
        .fold(Sequence::new(name), |builder, stage| builder.stage(stage)))
}
fn guarded(name: &str, leaf: &str) -> StageSpec {
    built!(Sequence::new(name)
        .skip_if_exists(READY)
        .stage(exec(leaf, "exit 19")))
}
fn agent(name: &str, spec: &str) -> StageSpec {
    built!(Agent::new(name)
        .model(ModelURI::parse(spec).unwrap())
        .prompt("hi"))
}
fn backend(name: &str, outcome: Outcome, readonly: bool, chat: bool) -> (StageSpec, Arc<Notify>) {
    let release = Arc::new(Notify::new());
    let spec = format!("model://anthropic/invocation-{}", state::token_hex(8));
    let backend = ChatBackend {
        release: chat.then(|| release.clone()),
        outcome,
        readonly,
    };
    install_test_backend(&spec, Arc::new(backend));
    (agent(name, &spec), release)
}
struct ChatBackend {
    release: Option<Arc<Notify>>,
    outcome: Outcome,
    readonly: bool,
}
#[async_trait::async_trait]
impl Backend for ChatBackend {
    async fn run(
        &self,
        params: RunParams,
        interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        let commands = interactive.accepts_commands();
        assert_eq!(commands, !self.readonly);
        let session = interactive.snapshot();
        assert_eq!(session.accepts_commands(), commands);
        let (kind, line) = match &self.release {
            Some(_) => {
                let id = session.stage_run_id().unwrap();
                ("chat", format!("chat backend session: {id}"))
            }
            None => ("backend", "backend entered".into()),
        };
        let emit = |kind| crate::events::emit_corr_event(&params.output_corr_id, kind);
        emit(LogLine {
            level: crate::events::LogLevel::Info,
            line,
        });
        if let Some(release) = &self.release {
            emit(StreamChunk {
                text: "CHAT_MARKER".into(),
            });
            release.notified().await;
        }
        if self.outcome == Cancel {
            params.cancel_token.as_ref().unwrap().cancelled().await;
        }
        if self.outcome != Success {
            return Err(Runtime {
                message: format!("scripted {kind} failure"),
            });
        }
        Ok(serde_json::from_value(json!({"exit_code": 0, "text_result": "chat output"})).unwrap())
    }
    fn model(&self) -> &str {
        "invocation-chat-test"
    }
    fn accepts_commands(&self) -> bool {
        !self.readonly
    }
}
#[tokio::test]
async fn exec_streams_and_logs_share_boundaries_on_success_and_failure() {
    for rc in [0, 23] {
        let (result, trace) = Fixture::run(streams("streams", "", rc)).await;
        assert_eq!(result.is_ok(), rc == 0);
        trace.envelopes(&trace.stage_pair("streams", "exec"));
    }
}
#[tokio::test]
async fn repeated_leaf_has_distinct_stage_run_filters_inside_one_sequence_pair() {
    let stage = built!(Sequence::new("repeat")
        .max_iterations(2)
        .stage(streams("leaf", "", 0)));
    let mut fx = Fixture::new(stage, false).await;
    let [mut leaf, mut other] = fx.subscriptions(["repeat.leaf", "absent"]);
    let events = fx.success().await;
    let all = events.pairs(&[(0, 5, "repeat", "sequence")]);
    let leaf_events = events.drain(&mut leaf);
    let leaves = leaf_events.select(is_boundary);
    assert_eq!(leaves.len(), 4);
    for pair in leaves.chunks(2) {
        leaf_events.pair(pair, "repeat.leaf", "exec");
        let invocation = leaf_events.filtered(|e| e.corr_id() == pair[0].corr_id());
        invocation.envelopes(&invocation.stage_pair("repeat.leaf", "exec"));
    }
    assert_ne!(stage_run(leaves[0]), stage_run(leaves[2]));
    let mut ids = HashSet::new();
    for event in [all[0], leaves[0], leaves[2]] {
        assert!(ids.insert(stage_run(event).to_owned()));
    }
    assert!(other.drain().is_empty());
    // Subscribe to one exact stage run and dispatch the same leaf again: it must not leak.
    fx.assert_excluded(leaves[0].corr_id().clone()).await;
    // Captured live events use the same stage run prefix for both halves.
    let exact = leaf_events.filtered(|e| e.corr_id().matches_prefix(leaves[0].corr_id()));
    exact.envelopes(&exact.stage_pair("repeat.leaf", "exec"));
}
#[tokio::test]
async fn nested_leaf_transition_keeps_display_payload_but_uses_leaf_invocation_route() {
    let stage = sequence(OUTER, [sequence("inner", [exec("leaf", "true")])]);
    let mut fx = Fixture::new(stage, false).await;
    let [mut leaf, mut outer] = fx.subscriptions(["outer.inner.leaf", OUTER]);
    let events = fx.success().await;
    let transition = single(&events.select(is_transition));
    assert_kind!(transition, {
        "type": "stage_transition", "stage": OUTER, "sub_stage": "leaf"
    });
    let leaf_events = events.drain(&mut leaf);
    let pair = leaf_events.stage_pair("outer.inner.leaf", "exec");
    events.routed_between(&pair, transition);
    assert_eq!(leaf_events.select(is_transition).len(), 1);
    let outer_events = events.drain(&mut outer);
    assert_eq!(
        single(&outer_events.select(is_transition)).corr_id(),
        transition.corr_id()
    );
    outer_events.pairs(&[
        (0, 5, OUTER, "sequence"),
        (1, 4, "outer.inner", "sequence"),
        (2, 3, "outer.inner.leaf", "exec"),
    ]);
    // Exact invocation filtering must include the captured transition and exclude reruns.
    let exact_trace = events.filtered(|e| e.corr_id().matches_prefix(transition.corr_id()));
    let exact = single(&exact_trace.select(is_transition));
    assert_eq!(exact.corr_id(), transition.corr_id());
    let locate = |label, event| position(label, &events.events, event);
    assert_eq!(
        locate("filtered transition", exact),
        locate("transition", transition)
    );
    fx.assert_excluded(transition.corr_id().clone()).await;
}
#[tokio::test]
async fn sequence_paths_match_boundary_payloads_and_isolate_prefix_subscriptions() {
    let stages = ["inspect", "other"].map(|name| sequence(name, [exec("plan", "true")]));
    let (_sandbox, mut g) = GremlinBuilder::new(stages).random_id().build();
    let mut bus = Subscription::for_run(&g);
    let mut inspect = Subscription::new(
        CorrId::new()
            .with_run(g.id.to_string())
            .with_stage("inspect"),
    );
    for _ in 0..2 {
        let node = g.definition.next_stage().await.unwrap();
        run_stage(&node, &mut g).await.unwrap();
    }
    let events = Trace::new(g.id.to_string(), bus.drain());
    events.pairs(&[
        (0, 3, "inspect", "sequence"),
        (1, 2, "inspect.plan", "exec"),
        (4, 7, "other", "sequence"),
        (5, 6, "other.plan", "exec"),
    ]);
    for event in events.select(is_boundary) {
        assert_eq!(payload(event)["stage"], event.corr_id().stage().unwrap());
    }
    let inspected = events.drain(&mut inspect);
    inspected.pairs(&[
        (0, 3, "inspect", "sequence"),
        (1, 2, "inspect.plan", "exec"),
    ]);
    assert!(inspected
        .events
        .iter()
        .all(|event| matches!(event.corr_id().stage(), Some("inspect" | "inspect.plan"))));
}
#[tokio::test]
async fn skipped_sequence_closes_itself_without_dispatching_its_leaf() {
    let mut fx = Fixture::with_ready(guarded("skip", "must-not-run")).await;
    fx.success().await.stage_pair("skip", "sequence");
}
#[tokio::test]
async fn running_sequence_skips_guarded_leaf_but_dispatches_its_sibling() {
    // Leaves have no skip guard; the smallest supported guard is a sequence.
    let stages = [guarded("guarded", "skipped"), exec("sibling", "true")];
    let mut fx = Fixture::with_ready(sequence(OUTER, stages)).await;
    let [mut skipped, mut sibling] = fx.subscriptions(["outer.guarded.skipped", "outer.sibling"]);
    let events = fx.success().await;
    events.pairs(&[
        (0, 5, OUTER, "sequence"),
        (1, 2, "outer.guarded", "sequence"),
        (3, 4, "outer.sibling", "exec"),
    ]);
    assert!(events.drain(&mut skipped).select(is_boundary).is_empty());
    events
        .drain(&mut sibling)
        .stage_pair("outer.sibling", "exec");
}
#[tokio::test]
async fn exec_and_preparation_failures_close_leaf_and_enclosing_sequence() {
    let missing_exec = built!(Exec::new("bad")
        .cmd("cat {missing}")
        .interpolate("missing", "artifact://missing"));
    let agent = built!(Agent::new("bad")
        .prompt("read {missing}")
        .interpolate("missing", "artifact://missing"));
    for (child, kind) in [
        (exec("bad", "exit 23"), "exec"),
        (missing_exec, "exec"),
        (agent, "agent"),
    ] {
        assert!(Fixture::nested(child, "bad", kind).await.is_err());
    }
}
#[tokio::test]
async fn backend_invocation_outcome_cases() {
    for (case, outcome, readonly) in [
        ("backend failure", Some(Failure), false),
        ("cancellation", Some(Cancel), false),
        ("task abort", None, false),
        ("readonly native backend", Some(Cancel), true),
    ] {
        let (stage, _) = backend("agent", outcome.unwrap_or(Cancel), readonly, false);
        let mut fx = Fixture::new(sequence(OUTER, [stage]), false).await;
        let interactive = fx.pipeline_sessions();
        fx.spawn();
        let marker = fx.until("backend dispatch", backend_marker).await;
        if matches!(outcome, Some(Cancel) | None) {
            fx.assert_active(case, 2);
            let target = interactive.target();
            let expected = (!readonly, marker.corr_id().stage_run_id());
            assert_eq!(
                (target.accepts_commands(), target.stage_run_id()),
                expected,
                "{case}: target"
            );
        }
        let trace = match outcome {
            Some(outcome) => fx.finish(case, outcome, "backend").await,
            None => fx.abort(case).await,
        };
        trace.routed_between(&trace.nested("agent", "agent")[1..3], &marker);
    }
}
#[tokio::test]
async fn active_invocations_accessor_tracks_blocked_two_stage_pipeline_and_cancellation() {
    let mut releases = Vec::new();
    let stages = [("first", Success), ("second", Cancel)].map(|(name, outcome)| {
        let (stage, release) = backend(name, outcome, false, true);
        releases.push(release);
        stage
    });
    let mut fx = Fixture::new(sequence(OUTER, stages), false).await;
    fx.pipeline_sessions();
    patch(fx.gremlin.as_mut().unwrap(), "status", "running");
    let observer = Gremlin::from(&fx.trace.run).unwrap();
    assert!(observer.active_invocations().is_empty());
    fx.spawn();
    let mut previous_id = None;
    for (index, name) in ["first", "second"].into_iter().enumerate() {
        fx.until("pipeline dispatch", chat_marker).await;
        let events = &fx.trace.events;
        let active = observer.active_invocations();
        let mut expected = active_boundaries(events);
        let path = format!("{OUTER}.{name}");
        expected.retain(|_, entry| entry["stage"] == OUTER || entry["stage"] == path);
        let entries = active.iter().map(|a| {
            let value = json!({"stage": a.stage, "stage_type": a.stage_type});
            (a.stage_run_id.clone(), value)
        });
        let actual = Map::from_iter(entries);
        assert_eq!(active.len(), 2, "sequence and current leaf");
        assert_eq!(actual, expected);
        let leaf_id = stage_run(events.last().unwrap()).to_owned();
        if let Some(previous) = &previous_id {
            assert_ne!(previous, &leaf_id);
            assert!(active.iter().all(|entry| &entry.stage_run_id != previous));
            assert!(events.iter().any(|event| matches!(event.kind(),
                StageBoundary { stage_run_id, active: false, .. } if stage_run_id == previous)));
        }
        previous_id = Some(leaf_id);
        releases[index].notify_one();
    }
    fx.finish("cancelled pipeline", Cancel, "chat").await;
    assert!(observer.active_invocations().is_empty());
    assert!(active_invocations(observer.state.store_ref()).is_empty());
}
#[tokio::test]
async fn chat_input_and_output_use_invocation_identity() {
    for outcome in [Some(Success), Some(Failure), Some(Cancel), None] {
        let mode = &match outcome {
            Some(outcome) => format!("{outcome:?}"),
            None => "Abort".to_owned(),
        };
        let (stage, release) = backend(TURN, outcome.unwrap_or(Cancel), false, true);
        let fx = Fixture::new(stage, true).await;
        let handle = fx.handle.as_ref().unwrap().clone();
        let mut fixture = Some(fx);
        let mut invocation_ids = HashSet::new();
        for _ in 0..2 {
            let Some(mut fx) = fixture.take() else {
                break;
            };
            let invocation = fx.spawn();
            let marker = fx.until("chat backend dispatch", chat_session).await;
            let leaf_id = stage_run(&marker);
            assert_eq!(Some(leaf_id), invocation.as_deref());
            fx.assert_active(mode, 1);
            let target = handle.target();
            let execution_end = target.end_signal();
            assert_eq!(target.stage_run_id(), Some(leaf_id));
            let session_line = format!("chat backend session: {leaf_id}");
            assert_eq!(payload(&marker)["line"], session_line);
            let id = fx.trace.run.as_str();
            let (identity, sender) = handle
                .resolve_input(id, leaf_id, Some(TURN))
                .expect("exact leaf_id must resolve to its input sender");
            assert_eq!(identity.run_id, id);
            assert_eq!(identity.stage_name, TURN);
            assert_eq!(identity.stage_run_id, leaf_id);
            let sender_state = (sender.nonce(), sender.is_closed());
            assert_eq!(sender_state, (Some(target.nonce()), false));
            let receipts: Vec<_> = (0..INPUT_CAPACITY)
                .map(|i| sender.try_send(format!("input-{i}"), "hi".into()).unwrap())
                .collect();
            let overflow = sender.try_send("overflow".into(), "hi".into());
            assert!(matches!(overflow, Err(InputRejected::Full)));
            let (shutdown, _) = tokio::sync::watch::channel(false);
            let registry = RunRegistry::new(shutdown);
            for (first, second) in [
                (&identity.stage_run_id[..], leaf_id),
                (leaf_id, &identity.stage_run_id[..]),
            ] {
                let claim = registry.claim_controller(id, first).unwrap();
                let conflict = registry.claim_controller(id, second);
                assert!(matches!(conflict, Err("controller_busy")));
                drop(claim);
            }
            release.notify_one();
            let trace = match outcome {
                Some(outcome) => {
                    let trace = fx.finish(mode, outcome, "chat").await;
                    fixture = Some(fx);
                    trace
                }
                None => fx.abort(mode).await,
            };
            let pair = trace.stage_pair(TURN, "agent");
            assert!(invocation_ids.insert(stage_run(pair[0]).to_owned()));
            trace.routed_between(&pair, single(&trace.select(chat_marker)));
            trace.routed_between(&pair, &marker);
            assert!(execution_end.is_ended());
            assert!(sender.is_closed());
            for receipt in receipts {
                assert_eq!(receipt.await.unwrap(), Delivery::NotDelivered);
            }
            assert!(handle.resolve_input(&trace.run, leaf_id, None).is_none());
            assert_eq!(target.stage_run_id(), Some(leaf_id));
        }
    }
}
#[tokio::test]
async fn incompatible_prepared_identity_is_rejected_and_cleared_by_run_agent() {
    let (stage, _release) = backend(TURN, Success, false, true);
    let mut fx = Fixture::new(stage, true).await;
    let handle = fx.handle.as_ref().unwrap().clone();
    let gremlin = fx.gremlin.as_mut().unwrap();
    let target = gremlin
        .prepare_interactive_target_with_commands(true)
        .unwrap();
    let prepared_id = target.stage_run_id().unwrap().to_owned();
    let execution_end = target.end_signal();
    assert!(!execution_end.is_ended());
    let context = "incompatible identity must fail before backend dispatch";
    let (result, events) = within(10, context, fx.dispatch()).await;
    let expected = "interactive session identity disagrees with stage invocation";
    assert_contains(result.unwrap_err(), expected);
    let pair = events.stage_pair(TURN, "agent");
    let invocation_id = stage_run(pair[0]);
    assert_ne!(invocation_id, prepared_id);
    assert!(events.select(chat_session).is_empty());
    assert!(events.select(chat_marker).is_empty());
    assert!(execution_end.is_ended());
    for invocation in [&prepared_id, invocation_id] {
        let run = &fx.trace.run;
        assert!(handle.resolve_input(run, invocation, None).is_none());
    }
    assert!(handle.target().end_signal().is_ended());
}
#[tokio::test]
async fn backend_setup_failure_closes_both_pairs_without_publishing_a_session() {
    // A valid model URI whose command cannot be parsed fails during backend construction.
    let mut fx = Fixture::new(sequence(OUTER, [agent("bad", "cmd/\"")]), false).await;
    let interactive = fx.pipeline_sessions();
    let before = interactive.target();
    assert_eq!(before.stage_run_id(), None);
    let (result, trace) = fx.dispatch().await;
    trace.nested("bad", "agent");
    assert_contains(result.unwrap_err(), "failed to parse command");
    let after = interactive.target();
    assert_eq!(after.stage_run_id(), None);
    assert_eq!(after.nonce(), before.nonce());
    assert!(!after.accepts_commands());
}
#[tokio::test]
async fn missing_output_bail_closes_leaf_and_enclosing_sequence() {
    let writer = built!(Agent::new("writer")
        .model(ModelURI::parse("cmd/sh -c 'cat >/dev/null'").unwrap())
        .output("out", output("artifact://out.md"))
        .prompt("write {out}"));
    let result = Fixture::nested(writer, "writer", "agent").await;
    assert!(
        matches!(result, Err(super::RunError::Bail { .. })),
        "expected missing-output bail, got {result:?}"
    );
}
#[tokio::test]
async fn parallel_children_have_own_run_identities_visible_to_parent_subscription() {
    let stage = built!(Parallel::new("fanout")
        .stage(streams("left", "LEFT_", 0))
        .stage(streams("right", "RIGHT_", 0)));
    let (result, all) = within(20, "parallel dispatch", Fixture::run(stage)).await;
    let id = &all.run;
    result.unwrap();
    let terminals = all.select(|kind| matches!(kind, RunCompleted { .. }));
    assert_eq!(terminals.len(), 2, "parent terminal count");
    let events = all.select(is_boundary);
    assert_eq!(events.len(), 6, "parent boundary count");
    let mut parent = events.clone();
    parent.retain(|event| event.corr_id().run() == Some(id.as_str()));
    all.pair(&parent, "fanout", "parallel");
    let mut child_runs = HashSet::new();
    for name in ["left", "right"] {
        let mut child = events.clone();
        child.retain(|event| event.corr_id().stage() == Some(name));
        let run = child[0].corr_id().run().unwrap();
        assert_ne!(run, id.as_str());
        assert!(child_runs.insert(run.to_owned()));
        let terminal = terminals
            .iter()
            .find(|e| e.corr_id().run() == Some(run))
            .unwrap();
        assert_eq!(terminal.corr_id(), &CorrId::new().with_run(run));
        assert_kind!(terminal, {"type": "run_completed", "exit_code": 0});
        all.ordered(name, child[1], terminal);
        let prefix = CorrId::new().with_run(id);
        assert!(CorrId::new().with_run(run).matches_prefix(&prefix));
        let child_trace = Trace::new(run, all.events.clone());
        child_trace.pair(&child, name, "exec");
        child_trace
            .filtered(|e| e.corr_id() == child[0].corr_id())
            .envelopes(&child);
        let marker = name.to_uppercase();
        for (is_stderr, suffix) in [false, true].into_iter().zip(STREAMS) {
            let expected = format!("{marker}_{suffix}");
            let outputs = all
                .select(|kind| matches!(kind, ExecOutput { text, .. } if text.trim() == expected));
            let output = single(&outputs);
            all.routed_between(&child, output);
            assert_eq!(payload(output)["is_stderr"], is_stderr);
        }
        all.enclosed(&parent, child[0]);
        all.enclosed(&parent, child[1]);
    }
}
