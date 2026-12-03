//! Executor dispatch tests against native bus envelopes, not attachment projections.
use super::test_harness::exec;
use crate::test_support::{position, within, Subscription};
use std::collections::HashSet;
use std::sync::Arc;

use crate::artifacts::uri::Uri;
use crate::builders::agent::AgentBuilder;
use crate::builders::composite::{ParallelBuilder, SequenceBuilder};
use crate::builders::exec::ExecBuilder;
use crate::clients::backend::{Backend, ClientError, RunParams};
use crate::clients::cancel::CancelToken;
use crate::clients::client::{install_test_backend, ModelURI};
use crate::clients::execution_input::{
    Delivery, InputRejected, InputSender, Receipt, INPUT_CAPACITY,
};
use crate::clients::interactive::{
    DebugTarget, InteractiveHandle, InteractiveSession, InteractiveSessionFactory,
};
use crate::clients::protocol::CompletedRun;
use crate::definition::{ExecutorStage, StageSpec};
use crate::events::{CorrId, DispatchEvent, EventKind};
use crate::executor::gremlin::Gremlin;
use crate::executor::run::run_stage;
use crate::executor::state;
use crate::executor::supervisor::run_registry::RunRegistry;
use crate::test_support::Sandbox;
use serde_json::{json, to_value, Map, Value};

type Event = DispatchEvent<EventKind>;

fn boundaries(events: &[Event]) -> Vec<Event> {
    selected(events, is_boundary)
}

fn selected(events: &[Event], predicate: impl Fn(&Event) -> bool) -> Vec<Event> {
    events
        .iter()
        .filter(|event| predicate(event))
        .cloned()
        .collect()
}

fn stage_subscriptions<const N: usize>(gremlin: &Gremlin, names: [&str; N]) -> [Subscription; N] {
    names
        .map(|name| Subscription::new(CorrId::new().with_run(gremlin.id.as_str()).with_stage(name)))
}

async fn assert_rerun_excluded(gremlin: &mut Gremlin, node: &ExecutorStage, prefix: CorrId) {
    let mut exact = Subscription::new(prefix);
    run_stage(node, gremlin).await.unwrap();
    assert_no_active_invocations(gremlin.state.store_ref());
    assert!(exact.drain().is_empty());
}

fn is_transition(event: &Event) -> bool {
    matches!(event.kind(), EventKind::StageTransition { .. })
}
fn assert_kind(event: &Event, expected: Value) {
    assert_eq!(to_value(event.kind()).unwrap(), expected);
}

fn chat_marker(kind: &EventKind) -> bool {
    matches!(kind, EventKind::StreamChunk { text } if text == "CHAT_MARKER")
}
fn chat_session(kind: &EventKind) -> bool {
    matches!(kind, EventKind::LogLine { line, .. } if line.starts_with("chat backend session: "))
}
fn backend_marker(kind: &EventKind) -> bool {
    matches!(kind, EventKind::LogLine { line, .. } if line == "backend entered")
}

fn stage_run(event: &Event) -> &str {
    event.corr_id().stage_run_id().unwrap()
}

fn is_boundary(event: &Event) -> bool {
    matches!(event.kind(), EventKind::StageBoundary { .. })
}

async fn fixture(stage: StageSpec) -> (Sandbox, Gremlin, ExecutorStage) {
    let (sandbox, mut gremlin) = super::test_harness::GremlinBuilder::new([stage])
        .random_id()
        .build();
    let node = gremlin.definition.next_stage().await.unwrap();
    (sandbox, gremlin, node)
}

async fn chat_fixture(stage: StageSpec) -> (Sandbox, Gremlin, ExecutorStage, InteractiveHandle) {
    let (sandbox, mut gremlin, node) = fixture(stage).await;
    gremlin
        .state
        .patch(&[], &Map::from_iter([("kind".into(), json!("chat"))]));
    let (sessions, handle) = InteractiveSessionFactory::for_chat();
    handle.set_input_registry(gremlin.execution_inputs.clone());
    gremlin.interactive_sessions = Some(sessions);
    (sandbox, gremlin, node, handle)
}

async fn dispatch(
    gremlin: &mut Gremlin,
    node: &ExecutorStage,
) -> (Result<(), super::RunError>, InvocationTrace) {
    let mut bus = Subscription::for_run(gremlin);
    let result = run_stage(node, gremlin).await;
    assert_no_active_invocations(gremlin.state.store_ref());
    (
        result,
        InvocationTrace::new(gremlin.id.to_string(), bus.drain()),
    )
}

fn pipeline_sessions(gremlin: &mut Gremlin) -> InteractiveHandle {
    let (sessions, handle) = InteractiveSessionFactory::for_pipeline();
    gremlin.interactive_sessions = Some(sessions);
    handle
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Success,
    Failure,
    Cancel,
    Abort,
}

impl Outcome {
    async fn finish<T>(
        self,
        case: &str,
        mut task: tokio::task::JoinHandle<(T, Result<(), super::RunError>)>,
        token: &CancelToken,
        kind: &str,
    ) -> Option<T> {
        match self {
            Self::Abort => task.abort(),
            Self::Cancel => token.cancel(),
            _ => {}
        }
        let result = within(10, case, &mut task).await;
        if self == Self::Abort {
            let error = result.err().expect("aborted task completed");
            assert!(error.is_cancelled(), "{case}: {error}");
            return None;
        }
        let (value, result) = result.unwrap_or_else(|error| panic!("{case}: task join: {error}"));
        assert_eq!(result.is_ok(), self == Self::Success, "{case}: {result:?}");
        if let Err(error) = result {
            let expected = format!("scripted {kind} failure");
            assert!(error.to_string().contains(&expected), "{case}: {error}");
        }
        Some(value)
    }
}

fn cancel_token(gremlin: &mut Gremlin) -> Arc<CancelToken> {
    let token = CancelToken::new();
    gremlin.cancel_token = Some(token.clone());
    token
}

async fn write_ready(gremlin: &Gremlin) {
    gremlin
        .state
        .write_into_registry(&Uri::parse("artifact://ready").unwrap(), "ready")
        .await
        .unwrap();
}

fn active_invocations(store: &dyn state::StateStore) -> Map<String, Value> {
    store
        .read_field("active_invocations")
        .expect("invocation bookkeeping must be persisted")
        .as_object()
        .expect("active_invocations must be a map")
        .clone()
}

fn assert_no_active_invocations(store: &dyn state::StateStore) {
    assert_eq!(active_invocations(store), Map::new(), "invocations leaked");
}

fn active_boundaries(events: &[Event]) -> Map<String, Value> {
    events
        .iter()
        .filter_map(|event| match event.kind() {
            EventKind::StageBoundary {
                stage_run_id,
                stage,
                stage_type,
                active: true,
                ..
            } => Some((
                stage_run_id.clone(),
                json!({"stage": stage, "stage_type": stage_type}),
            )),
            _ => None,
        })
        .collect()
}

fn assert_active_boundaries(
    case: &str,
    store: &dyn state::StateStore,
    events: &[Event],
    count: usize,
) {
    let expected = active_boundaries(events);
    assert_eq!(expected.len(), count, "{case}: count");
    assert_eq!(active_invocations(store), expected, "{case}: active");
}

fn assert_terminal(event: &Event, parent: &str) {
    let child = event.corr_id().run().unwrap();
    assert_ne!(child, parent);
    assert_eq!(event.corr_id(), &CorrId::new().with_run(child));
    assert_kind(
        event,
        json!({"type": "run_completed", "id": child, "exit_code": 0}),
    );
}

struct InvocationTrace {
    run: String,
    events: Vec<Event>,
}

impl InvocationTrace {
    fn stream_marker(&self, pair: &[Event], expected: &str, is_stderr: bool) {
        let lines = selected(&self.events, |event| {
            matches!(event.kind(),
        EventKind::ExecOutput { text, .. } if text.trim() == expected)
        });
        assert_eq!(lines.len(), 1, "{expected}: output count");
        self.routed_between(pair, &lines[0]);
        assert!(
            matches!(lines[0].kind(), EventKind::ExecOutput { is_stderr: actual, .. } if *actual == is_stderr)
        );
    }

    fn new(run: impl Into<String>, events: Vec<Event>) -> Self {
        Self {
            run: run.into(),
            events,
        }
    }

    fn boundaries(&self) -> Vec<Event> {
        boundaries(&self.events)
    }

    fn filtered(&self, predicate: impl Fn(&Event) -> bool) -> Self {
        Self::new(self.run.clone(), selected(&self.events, predicate))
    }

    fn pair(&self, events: &[Event], name: &str, kind: &str) {
        let run = self.run.as_str();
        assert_eq!(events.len(), 2, "{name}: pair count");
        assert_eq!(events[0].corr_id(), events[1].corr_id(), "{name}: route");
        self.ordered(name, &events[0], &events[1]);
        for (event, active) in events.iter().zip([true, false]) {
            let corr = event.corr_id();
            let invocation = stage_run(event);
            assert!(!invocation.is_empty(), "{name}: empty stage run");
            let expected = json!({
                "type": "stage_boundary", "id": run, "stage": name,
                "stage_run_id": invocation, "stage_type": kind, "active": active
            });
            assert_kind(event, expected);
            let route = (corr.run(), corr.stage());
            assert_eq!(route, (Some(run), Some(name)), "{name}");
        }
    }

    fn ordered(&self, case: &str, first: &Event, last: &Event) {
        let events = &self.events;
        assert!(
            position(case, events, first) < position(case, events, last),
            "{case}: event order: {events:?}"
        );
    }

    fn chat_output(&self, pair: &[Event], marker: &Event) {
        let chunks = selected(&self.events, |event| chat_marker(event.kind()));
        assert_eq!(chunks.len(), 1);
        self.routed_between(pair, &chunks[0]);
        self.routed_between(pair, marker);
    }

    fn routed_between(&self, pair: &[Event], event: &Event) {
        assert_eq!(event.corr_id(), pair[0].corr_id());
        self.enclosed(pair, event);
    }

    fn enclosed(&self, pair: &[Event], event: &Event) {
        self.ordered("after start", &pair[0], event);
        self.ordered("before end", event, &pair[1]);
    }

    fn stage_pair(&self, name: &str, kind: &str) -> Vec<Event> {
        let pair = self.boundaries();
        self.pair(&pair, name, kind);
        pair
    }

    fn pairs(&self, expected: &[(usize, usize, &str, &str)]) {
        let events = self.boundaries();
        for &(start, end, name, kind) in expected {
            self.pair(&[events[start].clone(), events[end].clone()], name, kind);
        }
    }

    fn nested(&self, leaf: &str, kind: &str) -> Vec<Event> {
        let events = self.boundaries();
        assert_eq!(events.len(), 4, "{leaf}: nested boundary count: {events:?}");
        self.pairs(&[(0, 3, "outer", "sequence"), (1, 2, leaf, kind)]);
        events
    }

    fn exec_pair(&self, name: &str) {
        self.envelopes(&self.stage_pair(name, "exec"));
    }

    fn envelopes(&self, pair: &[Event]) {
        let events = &self.events;
        let mut streams = [false; 2];
        let mut logs = 0;
        for event in events {
            match event.kind() {
                EventKind::ExecOutput {
                    is_stderr, text, ..
                } => {
                    let index = usize::from(*is_stderr);
                    streams[index] |= text.contains(["OUT_MARKER", "ERR_MARKER"][index]);
                }
                EventKind::LogLine { .. } => logs += 1,
                _ => continue,
            }
            self.routed_between(pair, event);
        }
        assert_eq!(streams, [true, true], "undrained streams: {events:?}");
        assert!(logs >= 2, "preparation and streaming logs");
    }
}

async fn dispatch_fixture(stage: StageSpec) -> (Result<(), super::RunError>, InvocationTrace) {
    let (_sandbox, mut gremlin, node) = fixture(stage).await;
    dispatch(&mut gremlin, &node).await
}

async fn dispatch_nested(stage: StageSpec, leaf: &str, kind: &str) -> Result<(), super::RunError> {
    let (result, trace) = dispatch_fixture(sequence("outer", [stage])).await;
    trace.nested(leaf, kind);
    result
}

#[tokio::test]
async fn exec_streams_and_logs_share_boundaries_on_success_and_failure() {
    for rc in [0, 23] {
        let (result, trace) = dispatch_fixture(streams("streams", "", rc)).await;
        assert_eq!(result.is_ok(), rc == 0);
        trace.exec_pair("streams");
    }
}

fn guarded(name: &str, child: StageSpec) -> StageSpec {
    SequenceBuilder::new(name)
        .skip_if_exists("artifact://ready")
        .stage(child)
        .build()
        .unwrap()
}

fn streams(name: &str, prefix: &str, rc: i32) -> StageSpec {
    exec(
        name,
        &format!("printf '{prefix}OUT_MARKER\\n'; printf '{prefix}ERR_MARKER\\n' >&2; exit {rc}"),
    )
}

fn sequence(name: &str, stages: impl IntoIterator<Item = StageSpec>) -> StageSpec {
    stages
        .into_iter()
        .fold(SequenceBuilder::new(name), |builder, stage| {
            builder.stage(stage)
        })
        .build()
        .unwrap()
}

fn agent(name: &str, model: &str) -> StageSpec {
    AgentBuilder::new(name)
        .model(ModelURI::parse(model).unwrap())
        .prompt("hi")
        .build()
        .unwrap()
}

#[tokio::test]
async fn repeated_leaf_has_distinct_stage_run_filters_inside_one_sequence_pair() {
    let stage = SequenceBuilder::new("repeat")
        .max_iterations(2)
        .stage(streams("leaf", "", 0))
        .build()
        .unwrap();
    let (_sandbox, mut gremlin, node) = fixture(stage).await;
    let [mut leaf, mut other] = stage_subscriptions(&gremlin, ["leaf", "absent"]);
    let (result, events) = dispatch(&mut gremlin, &node).await;
    result.unwrap();
    let all = events.boundaries();
    assert_eq!(all.len(), 6);
    events.pairs(&[(0, 5, "repeat", "sequence")]);
    let leaf_events = InvocationTrace::new(&events.run, leaf.drain());
    let leaves = leaf_events.boundaries();
    assert_eq!(leaves.len(), 4);
    for pair in leaves.chunks(2) {
        leaf_events.pair(pair, "leaf", "exec");
        leaf_events
            .filtered(|e| e.corr_id() == pair[0].corr_id())
            .exec_pair("leaf");
    }
    assert_ne!(stage_run(&leaves[0]), stage_run(&leaves[2]));
    let mut ids = HashSet::new();
    for event in [&all[0], &leaves[0], &leaves[2]] {
        assert!(ids.insert(stage_run(event)));
    }
    assert!(other.drain().is_empty());

    // Subscribe to one exact stage run and dispatch the same leaf again: it must not leak.
    assert_rerun_excluded(&mut gremlin, &node, leaves[0].corr_id().clone()).await;
    // Captured live events use the same stage run prefix for both halves.
    let selected =
        leaf_events.filtered(|event| event.corr_id().matches_prefix(leaves[0].corr_id()));
    selected.exec_pair("leaf");
}

#[tokio::test]
async fn nested_leaf_transition_keeps_display_payload_but_uses_leaf_invocation_route() {
    let stage = sequence("outer", [sequence("inner", [exec("leaf", "true")])]);
    let (_sandbox, mut gremlin, node) = fixture(stage).await;
    let [mut leaf, mut outer] = stage_subscriptions(&gremlin, ["leaf", "outer"]);
    let (result, events) = dispatch(&mut gremlin, &node).await;
    result.unwrap();
    let transitions = selected(&events.events, is_transition);
    assert_eq!(transitions.len(), 1);
    let transition = &transitions[0];
    assert_kind(
        transition,
        json!({"type": "stage_transition", "id": gremlin.id.as_str(), "stage": "outer", "sub_stage": "leaf"}),
    );
    let leaf_events = leaf.drain();
    let pair = boundaries(&leaf_events);
    events.pair(&pair, "leaf", "exec");
    events.routed_between(&pair, transition);
    assert_eq!(selected(&leaf_events, is_transition).len(), 1);
    assert!(!outer.drain().iter().any(is_transition));

    // Exact invocation filtering must include the captured transition and exclude reruns.
    let invocation_transitions = selected(&events.events, |event| {
        event.corr_id().matches_prefix(transition.corr_id()) && is_transition(event)
    });
    assert_eq!(invocation_transitions.len(), 1);
    assert_eq!(invocation_transitions[0].corr_id(), transition.corr_id());
    assert_eq!(
        position(
            "filtered transition",
            &events.events,
            &invocation_transitions[0]
        ),
        position("transition", &events.events, transition)
    );
    assert_rerun_excluded(&mut gremlin, &node, transition.corr_id().clone()).await;
}

#[tokio::test]
async fn skipped_sequence_closes_itself_without_dispatching_its_leaf() {
    let stage = guarded("skip", exec("must-not-run", "exit 19"));
    let (_sandbox, mut gremlin, node) = fixture(stage).await;
    write_ready(&gremlin).await;
    let (result, events) = dispatch(&mut gremlin, &node).await;
    result.unwrap();
    events.stage_pair("skip", "sequence");
}

#[tokio::test]
async fn running_sequence_skips_guarded_leaf_but_dispatches_its_sibling() {
    // Leaves have no skip guard; the smallest supported guard is a sequence.
    let guarded = guarded("guarded", exec("skipped", "exit 19"));
    let stage = sequence("outer", [guarded, exec("sibling", "true")]);
    let (_sandbox, mut gremlin, node) = fixture(stage).await;
    write_ready(&gremlin).await;
    let [mut skipped, mut sibling] = stage_subscriptions(&gremlin, ["skipped", "sibling"]);
    let (result, events) = dispatch(&mut gremlin, &node).await;
    result.unwrap();
    assert_eq!(events.boundaries().len(), 6);
    events.pairs(&[
        (0, 5, "outer", "sequence"),
        (1, 2, "guarded", "sequence"),
        (3, 4, "sibling", "exec"),
    ]);
    assert!(boundaries(&skipped.drain()).is_empty());
    InvocationTrace::new(&events.run, sibling.drain()).stage_pair("sibling", "exec");
}

#[tokio::test]
async fn exec_and_preparation_failures_close_leaf_and_enclosing_sequence() {
    for child in [
        exec("bad", "exit 23"),
        ExecBuilder::new("bad")
            .cmd("cat {missing}")
            .interpolate("missing", "artifact://missing")
            .build()
            .unwrap(),
        AgentBuilder::new("bad")
            .prompt("read {missing}")
            .interpolate("missing", "artifact://missing")
            .build()
            .unwrap(),
    ] {
        let kind = if matches!(child, StageSpec::Exec { .. }) {
            "exec"
        } else {
            "agent"
        };
        assert!(dispatch_nested(child, "bad", kind).await.is_err());
    }
}

fn emit(params: &RunParams, kind: EventKind) {
    crate::events::emit_corr_event(params.output_corr_id.as_ref().unwrap(), kind);
}

async fn backend_case(name: &str, outcome: Outcome, readonly: bool) {
    let (spec, _) = invocation_backend(outcome, readonly, false);
    let (_sandbox, mut gremlin, node) = fixture(sequence("outer", [agent("agent", &spec)])).await;
    let token = cancel_token(&mut gremlin);
    let interactive = pipeline_sessions(&mut gremlin);
    let id = gremlin.id.to_string();
    let mut bus = Subscription::for_run(&gremlin);
    let store = gremlin.state.store_handle();
    let task = tokio::spawn(async move { ((), run_stage(&node, &mut gremlin).await) });
    let mut events = bus.until("backend dispatch", backend_marker).await;
    let marker = events.last().unwrap().clone();
    if matches!(outcome, Outcome::Cancel | Outcome::Abort) {
        assert_active_boundaries(name, store.as_ref(), &events, 2);
        let target = interactive.target();
        assert_eq!(
            (target.accepts_commands(), target.stage_run_id()),
            (!readonly, events.last().unwrap().corr_id().stage_run_id()),
            "{name}: target"
        );
    }
    outcome.finish(name, task, &token, "backend").await;
    assert_no_active_invocations(store.as_ref());
    events.extend(bus.drain());
    let trace = InvocationTrace::new(id, events);
    let boundaries = trace.nested("agent", "agent");
    trace.routed_between(&boundaries[1..3], &marker);
}

#[tokio::test]
async fn backend_invocation_outcome_cases() {
    backend_case("backend failure", Outcome::Failure, false).await;
    backend_case("cancellation", Outcome::Cancel, false).await;
    backend_case("task abort", Outcome::Abort, false).await;
    backend_case("readonly native backend", Outcome::Cancel, true).await;
}

fn invocation_backend(
    outcome: Outcome,
    readonly: bool,
    chat: bool,
) -> (String, Arc<tokio::sync::Notify>) {
    let release = Arc::new(tokio::sync::Notify::new());
    let spec = format!("model://anthropic/invocation-{}", state::token_hex(8));
    let backend = ChatBackend {
        release: chat.then(|| release.clone()),
        outcome,
        readonly,
    };
    install_test_backend(&spec, Arc::new(backend));
    (spec, release)
}

struct ChatBackend {
    release: Option<Arc<tokio::sync::Notify>>,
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
        assert_eq!(interactive.accepts_commands(), !self.readonly);
        let session = interactive.snapshot();
        assert_eq!(session.accepts_commands(), interactive.accepts_commands());
        let (kind, line) = match &self.release {
            Some(_) => (
                "chat",
                format!("chat backend session: {}", session.stage_run_id().unwrap()),
            ),
            None => ("backend", "backend entered".into()),
        };
        emit(
            &params,
            EventKind::LogLine {
                id: params.gremlin_id.clone().unwrap(),
                line,
            },
        );
        if let Some(release) = &self.release {
            emit(
                &params,
                EventKind::StreamChunk {
                    text: "CHAT_MARKER".into(),
                },
            );
            release.notified().await;
        }
        if matches!(self.outcome, Outcome::Cancel | Outcome::Abort) {
            params.cancel_token.as_ref().unwrap().cancelled().await;
        }
        if self.outcome != Outcome::Success {
            return Err(ClientError::Runtime {
                message: format!("scripted {kind} failure"),
            });
        }
        Ok(CompletedRun {
            exit_code: 0,
            text_result: Some("chat output".into()),
            summary: None,
            events: None,
            cost_usd: None,
            token_usage: None,
            conversation: None,
        })
    }

    fn model(&self) -> &str {
        "invocation-chat-test"
    }
    fn accepts_commands(&self) -> bool {
        !self.readonly
    }
}

#[tokio::test]
async fn active_invocations_accessor_tracks_blocked_two_stage_pipeline_and_cancellation() {
    let mut releases = Vec::new();
    let stages =
        [("first", Outcome::Success), ("second", Outcome::Cancel)].map(|(name, outcome)| {
            let (spec, release) = invocation_backend(outcome, false, true);
            releases.push(release);
            agent(name, &spec)
        });
    let (_sandbox, mut gremlin, node) = fixture(sequence("outer", stages)).await;
    gremlin
        .state
        .patch(&[], &Map::from_iter([("status".into(), json!("running"))]));
    let token = cancel_token(&mut gremlin);
    pipeline_sessions(&mut gremlin);
    let observer = Gremlin::from(gremlin.id.as_str()).unwrap();
    assert!(observer.active_invocations().is_empty());
    let mut bus = Subscription::for_run(&gremlin);
    let task = tokio::spawn(async move { ((), run_stage(&node, &mut gremlin).await) });
    let mut events = Vec::new();
    let mut previous_leaf = None;
    for (index, name) in ["first", "second"].into_iter().enumerate() {
        events.extend(bus.until("pipeline dispatch", chat_marker).await);
        let active = observer.active_invocations();
        let expected: Map<_, _> = active_boundaries(&events)
            .into_iter()
            .filter(|(_, entry)| entry["stage"] == "outer" || entry["stage"] == name)
            .collect();
        let actual = Map::from_iter(active.iter().map(|entry| {
            (
                entry.stage_run_id.clone(),
                json!({"stage": entry.stage, "stage_type": entry.stage_type}),
            )
        }));
        assert_eq!(active.len(), 2, "sequence and current leaf");
        assert_eq!(actual, expected);
        let leaf_id = stage_run(events.last().unwrap()).to_owned();
        if let Some(previous) = &previous_leaf {
            assert_ne!(previous, &leaf_id);
            assert!(active.iter().all(|entry| &entry.stage_run_id != previous));
            assert!(events.iter().any(|event| matches!(event.kind(),
                EventKind::StageBoundary { stage_run_id, active: false, .. }
                    if stage_run_id == previous)));
        }
        previous_leaf = Some(leaf_id);
        releases[index].notify_one();
    }
    Outcome::Cancel
        .finish("cancelled pipeline", task, &token, "chat")
        .await;
    assert!(observer.active_invocations().is_empty());
    assert_no_active_invocations(observer.state.store_ref());
}

fn queued_chat_input(
    handle: &InteractiveHandle,
    id: &str,
    stage_run_id: &str,
    target: &DebugTarget,
) -> (InputSender, Vec<Receipt>) {
    let (identity, sender) = handle
        .resolve_input(id, stage_run_id, Some("chat-0001"))
        .expect("exact invocation must resolve to its input sender");
    assert_eq!(identity.run_id, id);
    assert_eq!(identity.stage_name, "chat-0001");
    assert_eq!(identity.stage_run_id, stage_run_id);
    assert_eq!(
        (sender.nonce(), sender.is_closed()),
        (Some(target.nonce()), false)
    );
    let receipts = (0..INPUT_CAPACITY)
        .map(|i| sender.try_send(format!("input-{i}"), "hi".into()).unwrap())
        .collect();
    assert_eq!(
        sender.try_send("overflow".into(), "hi".into()).unwrap_err(),
        InputRejected::Full
    );
    let (shutdown, _) = tokio::sync::watch::channel(false);
    let registry = RunRegistry::new(shutdown);
    for (first, second) in [
        (&identity.stage_run_id[..], stage_run_id),
        (stage_run_id, &identity.stage_run_id[..]),
    ] {
        let claim = registry.claim_controller(id, first).unwrap();
        assert!(matches!(
            registry.claim_controller(id, second),
            Err("controller_busy")
        ));
        drop(claim);
    }
    (sender, receipts)
}

#[tokio::test]
async fn chat_input_and_output_use_invocation_identity() {
    // Repeat the same turn name, including on failure, to catch identity reuse.
    for outcome in [
        Outcome::Success,
        Outcome::Failure,
        Outcome::Cancel,
        Outcome::Abort,
    ] {
        chat_invocation_case(outcome).await;
    }
}

async fn chat_invocation_case(outcome: Outcome) {
    let mode = &format!("{outcome:?}");
    let (spec, release) = invocation_backend(outcome, false, true);
    let (_sandbox, mut gremlin, node, handle) = chat_fixture(agent("chat-0001", &spec)).await;
    let id = gremlin.id.to_string();
    let mut bus = Subscription::for_run(&gremlin);
    let store = gremlin.state.store_handle();
    let node = Arc::new(node);
    let mut invocation_ids = HashSet::new();
    for _ in 0..2 {
        let token = cancel_token(&mut gremlin);
        let stage = node.clone();
        let invocation = super::stage_boundary::StageInvocation::new(
            &id,
            "chat-0001",
            "agent",
            Some("turn-0001"),
            store.clone(),
        );
        let invocation_id = invocation.stage_run_id.clone();
        assert_eq!(
            to_value(active_invocations(store.as_ref())).unwrap(),
            json!({invocation_id.clone(): {"stage": "chat-0001", "stage_type": "agent"}})
        );
        let task = tokio::spawn(async move {
            let result = super::run::run_chat_stage(&stage, &mut gremlin, invocation).await;
            (gremlin, result)
        });
        let mut events = bus.until("chat backend dispatch", chat_session).await;
        let marker = events.last().unwrap().clone();
        let stage_run_id = stage_run(&marker);
        assert_eq!(stage_run_id, invocation_id);
        assert_active_boundaries(mode, store.as_ref(), &events, 1);
        let target = handle.target();
        let execution_end = target.end_signal();
        assert_eq!(target.stage_run_id(), Some(stage_run_id));
        assert!(matches!(marker.kind(), EventKind::LogLine { line, .. }
            if line == &format!("chat backend session: {stage_run_id}")));
        let (sender, receipts) = queued_chat_input(&handle, &id, stage_run_id, &target);
        release.notify_one();
        let recovered = outcome.finish(mode, task, &token, "chat").await;
        assert_no_active_invocations(store.as_ref());
        events.extend(bus.drain());
        let trace = InvocationTrace::new(&id, events);
        let pair = trace.stage_pair("chat-0001", "agent");
        assert!(invocation_ids.insert(stage_run(&pair[0]).to_owned()));
        trace.chat_output(&pair, &marker);
        assert!(execution_end.is_ended());
        assert!(sender.is_closed());
        for receipt in receipts {
            assert_eq!(receipt.await.unwrap(), Delivery::NotDelivered);
        }
        assert!(handle.resolve_input(&id, stage_run_id, None).is_none());
        assert_eq!(target.stage_run_id(), Some(stage_run_id));
        if let Some(g) = recovered {
            gremlin = g;
        } else {
            break;
        }
    }
}

#[tokio::test]
async fn incompatible_prepared_identity_is_rejected_and_cleared_by_run_agent() {
    let (spec, _release) = invocation_backend(Outcome::Success, false, true);
    let (_sandbox, mut gremlin, node, handle) = chat_fixture(agent("chat-0001", &spec)).await;
    let target = gremlin
        .prepare_interactive_target_with_commands(true)
        .unwrap();
    let prepared_id = target.stage_run_id().unwrap().to_owned();
    let execution_end = target.end_signal();
    assert!(!execution_end.is_ended());
    let id = gremlin.id.to_string();
    let (result, events) = within(
        10,
        "incompatible identity must fail before backend dispatch",
        dispatch(&mut gremlin, &node),
    )
    .await;
    let error = result.unwrap_err().to_string();
    assert!(error.contains("interactive session identity disagrees with stage invocation"));
    let pair = events.stage_pair("chat-0001", "agent");
    let invocation_id = stage_run(&pair[0]);
    assert_ne!(invocation_id, prepared_id);
    assert!(!events.events.iter().any(|event| chat_session(event.kind())));
    assert!(!events.events.iter().any(|event| chat_marker(event.kind())));
    assert!(execution_end.is_ended());
    assert!(handle.resolve_input(&id, &prepared_id, None).is_none());
    assert!(handle.resolve_input(&id, invocation_id, None).is_none());
    assert!(handle.target().end_signal().is_ended());
}

#[tokio::test]
async fn backend_setup_failure_closes_both_pairs_without_publishing_a_session() {
    // A valid model URI whose command cannot be parsed fails during backend construction.
    let stage = sequence("outer", [agent("bad", "cmd/\"")]);
    let (_sandbox, mut gremlin, node) = fixture(stage).await;
    let interactive = pipeline_sessions(&mut gremlin);
    let before = interactive.target();
    assert_eq!(before.stage_run_id(), None);
    let (result, events) = dispatch(&mut gremlin, &node).await;
    let error = result.unwrap_err();
    assert!(
        error.to_string().contains("failed to parse command"),
        "{error}"
    );
    let after = interactive.target();
    assert_eq!(after.stage_run_id(), None);
    assert_eq!(after.nonce(), before.nonce());
    assert!(!after.accepts_commands());
    events.nested("bad", "agent");
}

#[tokio::test]
async fn missing_output_bail_closes_leaf_and_enclosing_sequence() {
    let writer = AgentBuilder::new("writer")
        .model(ModelURI::parse("cmd/true").unwrap())
        .output(
            "out",
            crate::builders::artifacts::output("artifact://out.md"),
        )
        .prompt("write {out}")
        .build()
        .unwrap();
    assert!(matches!(
        dispatch_nested(writer, "writer", "agent").await,
        Err(super::RunError::Bail { .. })
    ));
}

#[tokio::test]
async fn parallel_children_have_own_run_identities_visible_to_parent_subscription() {
    let stage = ["left", "right"]
        .into_iter()
        .fold(ParallelBuilder::new("fanout"), |builder, name| {
            builder.stage(streams(name, &format!("{}_", name.to_uppercase()), 0))
        })
        .build()
        .unwrap();
    let (result, all) = within(20, "parallel dispatch", dispatch_fixture(stage)).await;
    let id = &all.run;
    result.unwrap();
    let terminals = selected(&all.events, |event| {
        matches!(event.kind(), EventKind::RunCompleted { .. })
    });
    assert_eq!(terminals.len(), 2, "parent terminal count");
    for event in &terminals {
        assert_terminal(event, id);
    }
    let events = all.boundaries();
    assert_eq!(events.len(), 6, "parent boundary count");
    let parent = selected(&events, |e| e.corr_id().run() == Some(id.as_str()));
    all.pair(&parent, "fanout", "parallel");
    let mut child_runs = HashSet::new();
    for name in ["left", "right"] {
        let child = selected(&events, |e| e.corr_id().stage() == Some(name));
        let run = child[0].corr_id().run().unwrap();
        assert_ne!(run, id.as_str());
        assert!(child_runs.insert(run.to_owned()));
        let terminal = terminals
            .iter()
            .find(|event| event.corr_id().run() == Some(run))
            .unwrap();
        all.ordered(name, &child[1], terminal);
        assert!(CorrId::new()
            .with_run(run)
            .matches_prefix(&CorrId::new().with_run(id)));
        let child_trace = InvocationTrace::new(run, all.events.clone());
        child_trace.pair(&child, name, "exec");
        child_trace
            .filtered(|e| e.corr_id() == child[0].corr_id())
            .envelopes(&child);
        let marker = name.to_uppercase();
        for (is_stderr, suffix) in [(false, "OUT_MARKER"), (true, "ERR_MARKER")] {
            all.stream_marker(&child, &format!("{marker}_{suffix}"), is_stderr);
        }
        all.enclosed(&parent, &child[0]);
        all.enclosed(&parent, &child[1]);
    }
}
