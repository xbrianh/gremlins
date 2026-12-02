//! Executor dispatch tests against native bus envelopes, not attachment projections.
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use crate::artifacts::uri::Uri;
use crate::builders::agent::AgentBuilder;
use crate::builders::composite::{ParallelBuilder, SequenceBuilder};
use crate::builders::exec::ExecBuilder;
use crate::clients::backend::{Backend, ClientError, RunParams};
use crate::clients::cancel::CancelToken;
use crate::clients::client::{install_test_backend, Client, ModelURI};
use crate::clients::interactive::InteractiveSession;
use crate::clients::protocol::CompletedRun;
use crate::definition::{ExecutorStage, StageSpec, StaticDefinition};
use crate::events::{
    init_bus, CorrId, DispatchEvent, EventKind, ReceiverHalf, Recv, Subscriber,
    SubscriberRegistration, TryRecvError,
};
use crate::executor::gremlin::{validate_gremlin_id, Gremlin, RuntimeConfig};
use crate::executor::run::run_stage;
use crate::executor::state::{self, StateData};
use crate::schemas::bootstrap::Bootstrap;
use crate::test_support::Sandbox;

struct Subscription {
    _subscriber: Subscriber<EventKind>,
    rx: ReceiverHalf<EventKind>,
}

impl Subscription {
    fn for_run(gremlin: &Gremlin) -> Self {
        Self::new(CorrId::new().with_run(gremlin.id.as_str()))
    }

    fn new(prefix: CorrId) -> Self {
        let (sub, rx) = init_bus()
            .subscribe(SubscriberRegistration::lossless(prefix))
            .unwrap();
        Self {
            _subscriber: sub,
            rx,
        }
    }

    fn drain(&mut self) -> Vec<DispatchEvent<EventKind>> {
        let mut events = Vec::new();
        loop {
            match self.rx.try_recv() {
                Ok(event) => events.push(event),
                Err(TryRecvError::Empty) => return events,
                Err(error) => panic!("unexpected bus receive failure: {error}"),
            }
        }
    }

    fn boundaries(&mut self) -> Vec<DispatchEvent<EventKind>> {
        self.drain().into_iter().filter(is_boundary).collect()
    }
}

fn boundaries(events: &[DispatchEvent<EventKind>]) -> Vec<DispatchEvent<EventKind>> {
    events
        .iter()
        .filter(|event| is_boundary(event))
        .cloned()
        .collect()
}

fn is_boundary(event: &DispatchEvent<EventKind>) -> bool {
    matches!(event.kind(), EventKind::StageBoundary { .. })
}

fn fixture(stage: StageSpec) -> (Sandbox, Gremlin, ExecutorStage) {
    let sandbox = Sandbox::new();
    let id = format!("gr-invocation-{}", state::token_hex(8));
    let state_dir = crate::config::state_root().join(format!("{id}-0001"));
    std::fs::create_dir_all(state_dir.join("artifacts")).unwrap();
    let data = serde_json::json!({
        "id": id, "attempt": "0001", "stage": "starting", "model": "cmd/true"
    });
    state::write_state(&state_dir, data.as_object().unwrap()).unwrap();
    let definition = StaticDefinition::new(
        "invocations".into(),
        PathBuf::from("test.yaml"),
        ModelURI::parse("cmd/true").unwrap(),
        Bootstrap::default(),
        vec![],
        None,
        vec![],
        serde_json::Value::Null,
        None,
    );
    let node = definition.convert_stage(stage);
    let (shutdown, _) = tokio::sync::watch::channel(false);
    let mut runtime_config = RuntimeConfig::snapshot(None);
    runtime_config.registry = Some(Arc::new(super::supervisor::run_registry::RunRegistry::new(
        shutdown,
    )));
    let gremlin = Gremlin {
        id: validate_gremlin_id(&id).unwrap(),
        definition: Box::new(definition),
        definition_path: None,
        model_override: None,
        workdir: None,
        project_root: sandbox.path().to_path_buf(),
        state: StateData::open(&id).unwrap(),
        env: HashMap::new(),
        client: Client::parse("cmd/true").unwrap(),
        loop_iter: "1".into(),
        stage_inputs: HashMap::new(),
        runtime_config,
        cancel_token: None,
        interactive_sessions: None,
        is_daemon_run: false,
        execution_inputs: Default::default(),
        clean_cmds: vec![],
        enclosing_task_models: None,
        enclosing_model: None,
        discovered_skills: None,
        extra_sandbox_roots: vec![],
        native_definition: None,
        accounting: Default::default(),
    };
    (sandbox, gremlin, node)
}

async fn write_ready(gremlin: &Gremlin) {
    gremlin
        .state
        .write_into_registry(&Uri::parse("artifact://ready").unwrap(), "ready")
        .await
        .unwrap();
}

fn active_invocations(store: &dyn state::StateStore) -> serde_json::Map<String, serde_json::Value> {
    store
        .read_field("active_invocations")
        .expect("invocation bookkeeping must be persisted")
        .as_object()
        .expect("active_invocations must be a map")
        .clone()
}

fn assert_no_active_invocations(store: &dyn state::StateStore) {
    assert_no_active_invocations_for_case("invocation cleanup", store);
}

fn assert_no_active_invocations_for_case(case: &str, store: &dyn state::StateStore) {
    let active = active_invocations(store);
    assert!(active.is_empty(), "{case}: invocations leaked: {active:?}");
}

fn assert_active_boundaries(
    case: &str,
    store: &dyn state::StateStore,
    events: &[DispatchEvent<EventKind>],
    expected_count: usize,
) {
    let expected: serde_json::Map<_, _> = events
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
                serde_json::json!({ "stage": stage, "stage_type": stage_type }),
            )),
            _ => None,
        })
        .collect();
    assert_eq!(
        expected.len(),
        expected_count,
        "{case}: active boundary count"
    );
    assert_eq!(
        active_invocations(store),
        expected,
        "{case}: active invocations"
    );
}

fn position(events: &[DispatchEvent<EventKind>], event: &DispatchEvent<EventKind>) -> usize {
    position_for_case("event position", events, event)
}

fn position_for_case(
    case: &str,
    events: &[DispatchEvent<EventKind>],
    event: &DispatchEvent<EventKind>,
) -> usize {
    // EventKind has no PartialEq; compare its complete serialized payload instead.
    let payload = serde_json::to_value(event.kind()).expect("serialize event payload");
    let mut matches = events.iter().enumerate().filter(|(_, candidate)| {
        candidate.corr_id() == event.corr_id()
            && candidate.ts().monotonic() == event.ts().monotonic()
            && candidate.ts().wall() == event.ts().wall()
            && serde_json::to_value(candidate.kind()).expect("serialize candidate payload")
                == payload
    });
    let (index, _) = matches
        .next()
        .unwrap_or_else(|| panic!("{case}: event must be in the collected lossless subscription: expected {event:?}, actual {events:?}"));
    assert!(
        matches.next().is_none(),
        "{case}: event identity must be unambiguous: {event:?} in {events:?}"
    );
    index
}

#[test]
fn position_distinguishes_payloads_with_identical_envelopes() {
    let first = DispatchEvent::new(
        CorrId::new().with_run("same-envelope"),
        EventKind::RunStopped { id: "first".into() },
    );
    let second = DispatchEvent::with_timestamp(
        first.corr_id().clone(),
        EventKind::RunStopped {
            id: "second".into(),
        },
        first.ts(),
    );
    let events = [second.clone(), first.clone()];
    assert_eq!(position(&events, &first), 1);
    assert_eq!(position(&events, &second), 0);
}

fn assert_pair_for_case(
    case: &str,
    events: &[DispatchEvent<EventKind>],
    run: &str,
    name: &str,
    kind: &str,
    all: &[DispatchEvent<EventKind>],
) {
    assert_eq!(
        events.len(),
        2,
        "{case}: expected exactly one boundary pair: {events:?}"
    );
    assert_eq!(
        events[0].corr_id(),
        events[1].corr_id(),
        "{case}: boundary correlation"
    );
    assert!(
        position_for_case(case, all, &events[0]) < position_for_case(case, all, &events[1]),
        "{case}: boundary order: {events:?}"
    );
    for (event, expected_active) in events.iter().zip([true, false]) {
        let EventKind::StageBoundary {
            id,
            stage,
            stage_run_id,
            stage_type,
            active,
        } = event.kind()
        else {
            panic!("{case}: not a boundary: {event:?}");
        };
        assert_eq!(id, run, "{case}: boundary run");
        assert_eq!(stage, name, "{case}: boundary stage");
        assert_eq!(stage_type, kind, "{case}: boundary type");
        assert_eq!(*active, expected_active, "{case}: boundary active");
        assert!(
            !stage_run_id.is_empty(),
            "{case}: empty stage run id: {event:?}"
        );
        assert_eq!(event.corr_id().run(), Some(run), "{case}: envelope run");
        assert_eq!(
            event.corr_id().stage(),
            Some(name),
            "{case}: envelope stage"
        );
        assert_eq!(
            event.corr_id().stage_run_id(),
            Some(stage_run_id.as_str()),
            "{case}: envelope stage run"
        );
    }
}

fn assert_pair(
    events: &[DispatchEvent<EventKind>],
    run: &str,
    name: &str,
    kind: &str,
    all: &[DispatchEvent<EventKind>],
) {
    assert_pair_for_case(name, events, run, name, kind, all);
}

fn assert_nested_pairs(events: &[DispatchEvent<EventKind>], run: &str, leaf: &str, kind: &str) {
    assert_nested_pairs_for_case(leaf, events, run, leaf, kind);
}

fn assert_nested_pairs_for_case(
    case: &str,
    events: &[DispatchEvent<EventKind>],
    run: &str,
    leaf: &str,
    kind: &str,
) {
    assert_eq!(events.len(), 4, "{case}: nested boundary count: {events:?}");
    assert_pair_for_case(
        case,
        &[events[0].clone(), events[3].clone()],
        run,
        "outer",
        "sequence",
        events,
    );
    assert_pair_for_case(case, &events[1..3], run, leaf, kind, events);
}

fn chat_fixture(
    stage: StageSpec,
) -> (
    Sandbox,
    Gremlin,
    ExecutorStage,
    crate::clients::interactive::InteractiveHandle,
) {
    let (sandbox, mut gremlin, node) = fixture(stage);
    gremlin.state.patch(
        &[],
        &[("kind".into(), serde_json::json!("chat"))]
            .into_iter()
            .collect(),
    );
    let (sessions, handle) = crate::clients::interactive::InteractiveSessionFactory::for_chat();
    handle.set_input_registry(gremlin.execution_inputs.clone());
    gremlin.interactive_sessions = Some(sessions);
    (sandbox, gremlin, node, handle)
}

fn assert_exec_envelopes(events: &[DispatchEvent<EventKind>], pair: &[DispatchEvent<EventKind>]) {
    let mut stdout = false;
    let mut stderr = false;
    let mut logs = 0;
    for event in events.iter().filter(|event| {
        matches!(
            event.kind(),
            EventKind::ExecOutput { .. } | EventKind::LogLine { .. }
        )
    }) {
        assert_eq!(event.corr_id(), pair[0].corr_id());
        assert!(position(events, &pair[0]) < position(events, event));
        assert!(position(events, event) < position(events, &pair[1]));
        match event.kind() {
            EventKind::ExecOutput {
                is_stderr, text, ..
            } => {
                stdout |= !is_stderr && text.contains("OUT_MARKER");
                stderr |= *is_stderr && text.contains("ERR_MARKER");
            }
            EventKind::LogLine { .. } => logs += 1,
            _ => unreachable!(),
        }
    }
    assert!(
        stdout && stderr,
        "both streams must drain before end: {events:?}"
    );
    assert!(logs >= 2, "preparation and streaming logs must be scoped");
}

#[tokio::test]
async fn exec_streams_and_logs_share_boundaries_on_success_and_failure() {
    for rc in [0, 23] {
        let stage = exec(
            "streams",
            &format!("printf 'OUT_MARKER\\n'; printf 'ERR_MARKER\\n' >&2; exit {rc}"),
        );
        let (_sandbox, mut gremlin, node) = fixture(stage);
        let mut bus = Subscription::for_run(&gremlin);
        let result = run_stage(&node, &mut gremlin).await;
        assert_eq!(result.is_ok(), rc == 0);
        assert_no_active_invocations(gremlin.state.store_ref());
        let events = bus.drain();
        let pair: Vec<_> = boundaries(&events);
        assert_pair(&pair, gremlin.id.as_str(), "streams", "exec", &events);
        assert_exec_envelopes(&events, &pair);
    }
}

fn exec(name: &str, command: &str) -> StageSpec {
    ExecBuilder::new(name).cmd(command).build().unwrap()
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
        .stage(exec(
            "leaf",
            "printf 'OUT_MARKER\\n'; printf 'ERR_MARKER\\n' >&2",
        ))
        .build()
        .unwrap();
    let (_sandbox, mut gremlin, node) = fixture(stage);
    let prefix = CorrId::new().with_run(gremlin.id.as_str());
    let mut run = Subscription::new(prefix.clone());
    let mut leaf = Subscription::new(prefix.clone().with_stage("leaf"));
    let mut other = Subscription::new(prefix.with_stage("absent"));
    run_stage(&node, &mut gremlin).await.unwrap();
    assert_no_active_invocations(gremlin.state.store_ref());
    let all = run.boundaries();
    assert_eq!(all.len(), 6);
    assert_pair(
        &[all[0].clone(), all[5].clone()],
        gremlin.id.as_str(),
        "repeat",
        "sequence",
        &all,
    );
    let leaf_events = leaf.drain();
    let leaves: Vec<_> = boundaries(&leaf_events);
    assert_eq!(leaves.len(), 4);
    for pair in [&leaves[..2], &leaves[2..]] {
        assert_pair(pair, gremlin.id.as_str(), "leaf", "exec", &leaf_events);
    }
    for pair in leaves.chunks(2) {
        let selected: Vec<_> = leaf_events
            .iter()
            .filter(|e| e.corr_id() == pair[0].corr_id())
            .cloned()
            .collect();
        assert_exec_envelopes(&selected, pair);
    }
    assert_ne!(
        leaves[0].corr_id().stage_run_id(),
        leaves[2].corr_id().stage_run_id()
    );
    let mut ids = HashSet::new();
    for event in [&all[0], &leaves[0], &leaves[2]] {
        assert!(ids.insert(event.corr_id().stage_run_id().unwrap()));
    }
    assert!(other.drain().is_empty());

    // Subscribe to one exact stage run and dispatch the same leaf again: it must not leak.
    let mut exact = Subscription::new(leaves[0].corr_id().clone());
    run_stage(&node, &mut gremlin).await.unwrap();
    assert_no_active_invocations(gremlin.state.store_ref());
    assert!(exact.drain().is_empty());
    // Captured live events use the same stage run prefix for both halves.
    let selected: Vec<_> = leaf_events
        .iter()
        .filter(|event| event.corr_id().matches_prefix(leaves[0].corr_id()))
        .cloned()
        .collect();
    let pair: Vec<_> = boundaries(&selected);
    assert_pair(&pair, gremlin.id.as_str(), "leaf", "exec", &selected);
    assert_exec_envelopes(&selected, &pair);
}

#[tokio::test]
async fn nested_leaf_transition_keeps_display_payload_but_uses_leaf_invocation_route() {
    let stage = SequenceBuilder::new("outer")
        .stage(
            SequenceBuilder::new("inner")
                .stage(exec("leaf", "true"))
                .build()
                .unwrap(),
        )
        .build()
        .unwrap();
    let (_sandbox, mut gremlin, node) = fixture(stage);
    let prefix = CorrId::new().with_run(gremlin.id.as_str());
    let mut all = Subscription::new(prefix.clone());
    let mut leaf = Subscription::new(prefix.clone().with_stage("leaf"));
    let mut outer = Subscription::new(prefix.with_stage("outer"));
    run_stage(&node, &mut gremlin).await.unwrap();
    assert_no_active_invocations(gremlin.state.store_ref());
    let events = all.drain();
    let transitions: Vec<_> = events
        .iter()
        .filter(|event| matches!(event.kind(), EventKind::StageTransition { .. }))
        .collect();
    assert_eq!(transitions.len(), 1);
    let transition = transitions[0];
    let EventKind::StageTransition {
        id,
        stage,
        sub_stage,
    } = transition.kind()
    else {
        unreachable!();
    };
    assert_eq!(id, gremlin.id.as_str());
    assert_eq!(stage, "outer");
    assert_eq!(sub_stage.as_deref(), Some("leaf"));
    let selected = leaf.drain();
    let pair: Vec<_> = boundaries(&selected);
    assert_pair(&pair, gremlin.id.as_str(), "leaf", "exec", &events);
    assert_eq!(transition.corr_id(), pair[0].corr_id());
    assert!(position(&events, &pair[0]) < position(&events, transition));
    assert!(position(&events, transition) < position(&events, &pair[1]));
    assert_eq!(
        selected
            .iter()
            .filter(|event| { matches!(event.kind(), EventKind::StageTransition { .. }) })
            .count(),
        1
    );
    assert!(!outer
        .drain()
        .iter()
        .any(|event| { matches!(event.kind(), EventKind::StageTransition { .. }) }));

    // Exact invocation filtering must include the captured transition and exclude reruns.
    let invocation_transitions: Vec<_> = events
        .iter()
        .filter(|event| event.corr_id().matches_prefix(transition.corr_id()))
        .filter(|event| matches!(event.kind(), EventKind::StageTransition { .. }))
        .collect();
    assert_eq!(invocation_transitions.len(), 1);
    assert_eq!(invocation_transitions[0].corr_id(), transition.corr_id());
    assert_eq!(
        position(&events, invocation_transitions[0]),
        position(&events, transition)
    );
    let mut exact = Subscription::new(transition.corr_id().clone());
    run_stage(&node, &mut gremlin).await.unwrap();
    assert_no_active_invocations(gremlin.state.store_ref());
    assert!(exact.drain().is_empty());
}

#[tokio::test]
async fn skipped_sequence_closes_itself_without_dispatching_its_leaf() {
    let stage = SequenceBuilder::new("skip")
        .skip_if_exists("artifact://ready")
        .stage(exec("must-not-run", "exit 19"))
        .build()
        .unwrap();
    let (_sandbox, mut gremlin, node) = fixture(stage);
    write_ready(&gremlin).await;
    let mut bus = Subscription::for_run(&gremlin);
    run_stage(&node, &mut gremlin).await.unwrap();
    assert_no_active_invocations(gremlin.state.store_ref());
    let events = bus.boundaries();
    assert_pair(&events, gremlin.id.as_str(), "skip", "sequence", &events);
}

#[tokio::test]
async fn running_sequence_skips_guarded_leaf_but_dispatches_its_sibling() {
    // Leaves have no skip guard; the smallest supported guard is a sequence.
    let guarded = SequenceBuilder::new("guarded")
        .skip_if_exists("artifact://ready")
        .stage(exec("skipped", "exit 19"))
        .build()
        .unwrap();
    let stage = SequenceBuilder::new("outer")
        .stage(guarded)
        .stage(exec("sibling", "true"))
        .build()
        .unwrap();
    let (_sandbox, mut gremlin, node) = fixture(stage);
    write_ready(&gremlin).await;
    let prefix = CorrId::new().with_run(gremlin.id.as_str());
    let mut bus = Subscription::new(prefix.clone());
    let mut skipped = Subscription::new(prefix.clone().with_stage("skipped"));
    let mut sibling = Subscription::new(prefix.with_stage("sibling"));

    run_stage(&node, &mut gremlin).await.unwrap();

    assert_no_active_invocations(gremlin.state.store_ref());
    let events = bus.boundaries();
    assert_eq!(events.len(), 6);
    assert_pair(
        &[events[0].clone(), events[5].clone()],
        gremlin.id.as_str(),
        "outer",
        "sequence",
        &events,
    );
    assert_pair(
        &events[1..3],
        gremlin.id.as_str(),
        "guarded",
        "sequence",
        &events,
    );
    assert_pair(
        &events[3..5],
        gremlin.id.as_str(),
        "sibling",
        "exec",
        &events,
    );
    let boundary_order: Vec<_> = events
        .iter()
        .map(|event| match event.kind() {
            EventKind::StageBoundary { stage, active, .. } => (stage.as_str(), *active),
            _ => panic!("expected stage boundary"),
        })
        .collect();
    assert_eq!(
        boundary_order,
        [
            ("outer", true),
            ("guarded", true),
            ("guarded", false),
            ("sibling", true),
            ("sibling", false),
            ("outer", false),
        ]
    );
    assert!(skipped.boundaries().is_empty());
    let sibling_events = sibling.boundaries();
    assert_pair(
        &sibling_events,
        gremlin.id.as_str(),
        "sibling",
        "exec",
        &sibling_events,
    );
}

#[tokio::test]
async fn exec_and_preparation_failures_close_leaf_and_enclosing_sequence() {
    for (child, kind) in [
        (exec("bad", "exit 23"), "exec"),
        (
            ExecBuilder::new("bad")
                .cmd("cat {missing}")
                .interpolate("missing", "artifact://missing")
                .build()
                .unwrap(),
            "exec",
        ),
        (
            AgentBuilder::new("bad")
                .prompt("read {missing}")
                .interpolate("missing", "artifact://missing")
                .build()
                .unwrap(),
            "agent",
        ),
    ] {
        let stage = SequenceBuilder::new("outer").stage(child).build().unwrap();
        let (_sandbox, mut gremlin, node) = fixture(stage);
        let mut bus = Subscription::for_run(&gremlin);
        assert!(run_stage(&node, &mut gremlin).await.is_err());
        assert_no_active_invocations(gremlin.state.store_ref());
        let events = bus.boundaries();
        assert_nested_pairs(&events, gremlin.id.as_str(), "bad", kind);
    }
}

#[derive(Default)]
struct FailingBackend {
    wait_for_cancel: bool,
    readonly: bool,
}

#[async_trait::async_trait]
impl Backend for FailingBackend {
    async fn run(
        &self,
        params: RunParams,
        interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        assert_eq!(interactive.accepts_commands(), !self.readonly);
        assert_eq!(interactive.snapshot().accepts_commands(), !self.readonly);
        let corr = params.output_corr_id.as_ref().unwrap();
        crate::events::emit_corr_event(
            corr,
            EventKind::LogLine {
                id: params.gremlin_id.clone().unwrap(),
                line: "backend entered".into(),
            },
        );
        if self.wait_for_cancel {
            params.cancel_token.as_ref().unwrap().cancelled().await;
        }
        Err(ClientError::Runtime {
            message: "scripted backend failure".into(),
        })
    }
    fn model(&self) -> &str {
        "invocation-tests"
    }
    fn accepts_commands(&self) -> bool {
        !self.readonly
    }
}

async fn backend_case(name: &str, cancel: bool, abort: bool, readonly: bool) {
    let spec = format!("model://anthropic/invocation-{}", state::token_hex(8));
    install_test_backend(
        &spec,
        Arc::new(FailingBackend {
            wait_for_cancel: cancel || abort,
            readonly,
        }),
    );
    let stage = SequenceBuilder::new("outer")
        .stage(agent("agent", &spec))
        .build()
        .unwrap();
    let (_sandbox, mut gremlin, node) = fixture(stage);
    let token = CancelToken::new();
    gremlin.cancel_token = Some(token.clone());
    let (sessions, interactive) =
        crate::clients::interactive::InteractiveSessionFactory::for_pipeline();
    gremlin.interactive_sessions = Some(sessions);
    let id = gremlin.id.to_string();
    let mut bus = Subscription::new(CorrId::new().with_run(&id));
    let store = gremlin.state.store_handle();
    let mut task = tokio::spawn(async move { run_stage(&node, &mut gremlin).await });
    let mut events = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let Recv::Event(event) = bus.rx.recv().await else { panic!("{name}: bus closed before backend entry") };
            let entered = matches!(event.kind(), EventKind::LogLine { line, .. } if line == "backend entered");
            events.push(event);
            if entered { break; }
        }
    }).await.unwrap_or_else(|error| panic!("{name}: backend was not dispatched: {error:?}"));
    if cancel || abort {
        assert_active_boundaries(name, store.as_ref(), &events, 2);
        let target = interactive.target();
        assert_eq!(
            target.accepts_commands(),
            !readonly,
            "{name}: command support"
        );
        assert_eq!(
            target.stage_run_id(),
            events.last().unwrap().corr_id().stage_run_id(),
            "{name}: target stage run"
        );
    }
    if abort {
        task.abort();
    } else if cancel {
        token.cancel();
    }
    let result = tokio::time::timeout(Duration::from_secs(10), &mut task)
        .await
        .unwrap_or_else(|error| panic!("{name}: backend task timed out: {error:?}"));
    if abort {
        let error = result.expect_err(&format!("{name}: aborted task completed"));
        assert!(
            error.is_cancelled(),
            "{name}: expected cancellation: {error:?}"
        );
    } else {
        let outcome =
            result.unwrap_or_else(|error| panic!("{name}: backend task failed to join: {error}"));
        let error = outcome.expect_err(&format!("{name}: backend unexpectedly succeeded"));
        assert!(
            error.to_string().contains("scripted backend failure"),
            "{name}: unexpected backend error: {error:?}"
        );
    }
    assert_no_active_invocations_for_case(name, store.as_ref());
    events.extend(bus.drain());
    let marker = events
        .iter()
        .find(|e| matches!(e.kind(), EventKind::LogLine { line, .. } if line == "backend entered"))
        .unwrap_or_else(|| panic!("{name}: missing backend entry marker: {events:?}"));
    let boundaries: Vec<_> = boundaries(&events);
    assert_nested_pairs_for_case(name, &boundaries, &id, "agent", "agent");
    assert_eq!(
        marker.corr_id(),
        boundaries[1].corr_id(),
        "{name}: pipeline session must use stage run identity"
    );
    assert!(
        position_for_case(name, &events, &boundaries[1]) < position_for_case(name, &events, marker),
        "{name}: backend marker must follow start: {events:?}"
    );
    assert!(
        position_for_case(name, &events, marker) < position_for_case(name, &events, &boundaries[2]),
        "{name}: backend marker must precede end: {events:?}"
    );
}

#[tokio::test]
async fn backend_invocation_outcome_cases() {
    for (name, cancel, abort, readonly) in [
        (
            "backend_failure_closes_both_pairs_and_shares_session_identity",
            false,
            false,
            false,
        ),
        ("cancellation_closes_both_pairs", true, false, false),
        (
            "task_abort_drops_nested_invocations_and_closes_both_pairs",
            false,
            true,
            false,
        ),
        (
            "readonly_backend_under_native_provider_disables_execution_commands",
            true,
            false,
            true,
        ),
    ] {
        backend_case(name, cancel, abort, readonly).await;
    }
}

struct ChatBackend {
    release: Arc<tokio::sync::Notify>,
    wait_for_cancel: bool,
    fail: bool,
}

#[async_trait::async_trait]
impl Backend for ChatBackend {
    async fn run(
        &self,
        params: RunParams,
        interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        assert!(interactive.accepts_commands());
        // Capture input identity independently; output must use the supplied invocation route.
        let session = interactive.snapshot();
        crate::events::emit_corr_event(
            params.output_corr_id.as_ref().unwrap(),
            EventKind::LogLine {
                id: params.gremlin_id.clone().unwrap(),
                line: format!("chat backend session: {}", session.stage_run_id().unwrap()),
            },
        );
        crate::events::emit_corr_event(
            params.output_corr_id.as_ref().unwrap(),
            EventKind::StreamChunk {
                text: "CHAT_MARKER".into(),
            },
        );
        self.release.notified().await;
        if self.wait_for_cancel {
            params.cancel_token.as_ref().unwrap().cancelled().await;
        }
        if self.fail {
            return Err(ClientError::Runtime {
                message: "scripted chat failure".into(),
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
}

#[tokio::test]
async fn active_invocations_accessor_tracks_blocked_two_stage_pipeline_and_cancellation() {
    let mut pipeline = SequenceBuilder::new("outer");
    let mut releases = Vec::new();
    for (name, wait_for_cancel) in [("first", false), ("second", true)] {
        let spec = format!("model://anthropic/blocked-{}", state::token_hex(8));
        let release = Arc::new(tokio::sync::Notify::new());
        install_test_backend(
            &spec,
            Arc::new(ChatBackend {
                release: release.clone(),
                wait_for_cancel,
                fail: wait_for_cancel,
            }),
        );
        releases.push(release);
        pipeline = pipeline.stage(agent(name, &spec));
    }
    let (_sandbox, mut gremlin, node) = fixture(pipeline.build().unwrap());
    gremlin.state.patch(
        &[],
        &[("status".into(), serde_json::json!("running"))]
            .into_iter()
            .collect(),
    );
    let token = CancelToken::new();
    gremlin.cancel_token = Some(token.clone());
    let (sessions, _) = crate::clients::interactive::InteractiveSessionFactory::for_pipeline();
    gremlin.interactive_sessions = Some(sessions);
    let observer = Gremlin::from(gremlin.id.as_str()).unwrap();
    assert!(observer.active_invocations().is_empty());
    let mut bus = Subscription::for_run(&gremlin);
    let mut task = tokio::spawn(async move { run_stage(&node, &mut gremlin).await });
    let mut events = Vec::new();
    let mut previous_leaf = None;
    for (index, name) in ["first", "second"].into_iter().enumerate() {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let Recv::Event(event) = bus.rx.recv().await else {
                    panic!("bus closed");
                };
                let entered = matches!(event.kind(), EventKind::StreamChunk { text }
                    if text == "CHAT_MARKER");
                events.push(event);
                if entered {
                    break;
                }
            }
        })
        .await
        .expect("pipeline stage was not dispatched");
        let active = observer.active_invocations();
        let expected: Vec<_> = events
            .iter()
            .filter_map(|event| match event.kind() {
                EventKind::StageBoundary {
                    stage_run_id,
                    stage,
                    stage_type,
                    active: true,
                    ..
                } if stage == "outer" || stage == name => {
                    Some((stage_run_id.clone(), stage.clone(), stage_type.clone()))
                }
                _ => None,
            })
            .collect();
        let actual: HashSet<_> = active
            .iter()
            .map(|entry| {
                (
                    entry.stage_run_id.clone(),
                    entry.stage.clone(),
                    entry.stage_type.clone(),
                )
            })
            .collect();
        assert_eq!(
            active.len(),
            2,
            "only the enclosing sequence and current leaf are active"
        );
        assert_eq!(actual, expected.into_iter().collect());
        let leaf_id = events
            .last()
            .unwrap()
            .corr_id()
            .stage_run_id()
            .unwrap()
            .to_owned();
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
    token.cancel();
    let result = tokio::time::timeout(Duration::from_secs(10), &mut task)
        .await
        .expect("cancelled pipeline did not finish")
        .unwrap();
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("scripted chat failure"));
    assert!(observer.active_invocations().is_empty());
    assert_no_active_invocations(observer.state.store_ref());
}

#[tokio::test]
async fn chat_input_and_output_use_invocation_identity() {
    // Repeat the same turn name, including on failure, to catch identity reuse.
    for mode in ["success", "failure", "cancel", "abort"] {
        let spec = format!("model://anthropic/chat-invocation-{}", state::token_hex(8));
        let release = Arc::new(tokio::sync::Notify::new());
        install_test_backend(
            &spec,
            Arc::new(ChatBackend {
                release: release.clone(),
                wait_for_cancel: matches!(mode, "cancel" | "abort"),
                fail: mode != "success",
            }),
        );
        let stage = agent("chat-0001", &spec);
        let (_sandbox, mut gremlin, node, handle) = chat_fixture(stage);
        let id = gremlin.id.to_string();
        let mut bus = Subscription::new(CorrId::new().with_run(&id));
        let store = gremlin.state.store_handle();
        let node = Arc::new(node);
        let mut invocation_ids = HashSet::new();
        for _ in 0..if mode == "abort" { 1 } else { 2 } {
            let token = CancelToken::new();
            gremlin.cancel_token = Some(token.clone());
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
                active_invocations(store.as_ref()),
                serde_json::Map::from_iter([(
                    invocation_id.clone(),
                    serde_json::json!({
                        "stage": "chat-0001", "stage_type": "agent",
                    })
                ),])
            );
            let mut task = tokio::spawn(async move {
                let result = super::run::run_chat_stage(&stage, &mut gremlin, invocation).await;
                (gremlin, result)
            });
            let mut events = Vec::new();
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let Recv::Event(event) = bus.rx.recv().await else {
                        panic!("bus closed");
                    };
                    let entered = matches!(event.kind(), EventKind::LogLine { line, .. }
                        if line.starts_with("chat backend session: "));
                    events.push(event);
                    if entered {
                        break;
                    }
                }
            })
            .await
            .expect("chat backend was not dispatched");
            let marker = events.last().unwrap().clone();
            let stage_run_id = marker.corr_id().stage_run_id().unwrap();
            assert_eq!(stage_run_id, invocation_id);
            assert_active_boundaries(mode, store.as_ref(), &events, 1);
            let target = handle.target();
            let execution_end = target.end_signal();
            assert_eq!(target.stage_run_id(), Some(stage_run_id));
            assert!(matches!(marker.kind(), EventKind::LogLine { line, .. }
                if line == &format!("chat backend session: {stage_run_id}")));
            let (identity, sender) = handle
                .resolve_input(&id, stage_run_id, Some("chat-0001"))
                .expect("exact invocation must resolve to its input sender");
            assert_eq!(identity.run_id, id);
            assert_eq!(identity.stage_name, "chat-0001");
            assert_eq!(identity.stage_run_id, stage_run_id);
            assert_eq!(sender.nonce(), Some(target.nonce()));
            assert!(!sender.is_closed());
            let mut receipts = Vec::new();
            for index in 0..crate::clients::execution_input::INPUT_CAPACITY {
                receipts.push(
                    sender
                        .try_send(format!("input-{index}"), "hi".into())
                        .unwrap(),
                );
            }
            assert_eq!(
                sender.try_send("overflow".into(), "hi".into()).unwrap_err(),
                crate::clients::execution_input::InputRejected::Full,
            );
            let (shutdown, _) = tokio::sync::watch::channel(false);
            let registry = crate::executor::supervisor::run_registry::RunRegistry::new(shutdown);
            let claim = registry
                .claim_controller(&id, &identity.stage_run_id)
                .unwrap();
            assert!(matches!(
                registry.claim_controller(&id, stage_run_id),
                Err("controller_busy")
            ));
            drop(claim);
            let claim = registry.claim_controller(&id, stage_run_id).unwrap();
            assert!(matches!(
                registry.claim_controller(&id, &identity.stage_run_id),
                Err("controller_busy")
            ));
            drop(claim);
            release.notify_one();
            if mode == "abort" {
                task.abort();
            } else if mode == "cancel" {
                token.cancel();
            }
            let joined = tokio::time::timeout(Duration::from_secs(10), &mut task)
                .await
                .unwrap();
            // Recover ownership for another invocation, except when deliberately aborted.
            let recovered = if mode == "abort" {
                match joined {
                    Err(error) => assert!(error.is_cancelled()),
                    Ok(_) => panic!("aborted chat task completed"),
                }
                None
            } else {
                let (g, result) = joined.unwrap();
                assert_eq!(result.is_ok(), mode == "success", "{result:?}");
                Some(g)
            };
            assert_no_active_invocations(store.as_ref());
            events.extend(bus.drain());
            let pair: Vec<_> = boundaries(&events);
            assert_pair(&pair, &id, "chat-0001", "agent", &events);
            assert!(invocation_ids.insert(pair[0].corr_id().stage_run_id().unwrap().to_owned()));
            assert_eq!(marker.corr_id(), pair[0].corr_id());
            let chunks: Vec<_> = events.iter().filter(|event| {
                matches!(event.kind(), EventKind::StreamChunk { text } if text == "CHAT_MARKER")
            }).collect();
            assert_eq!(chunks.len(), 1);
            assert_eq!(chunks[0].corr_id(), pair[0].corr_id());
            assert!(position(&events, &pair[0]) < position(&events, chunks[0]));
            assert!(position(&events, chunks[0]) < position(&events, &pair[1]));
            assert!(position(&events, &pair[0]) < position(&events, &marker));
            assert!(position(&events, &marker) < position(&events, &pair[1]));
            assert!(execution_end.is_ended());
            assert!(sender.is_closed());
            for receipt in receipts {
                assert_eq!(
                    receipt.await.unwrap(),
                    crate::clients::execution_input::Delivery::NotDelivered
                );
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
}

#[tokio::test]
async fn incompatible_prepared_identity_is_rejected_and_cleared_by_run_agent() {
    let spec = format!("cmd/chat-incompatible-{}", state::token_hex(8));
    install_test_backend(
        &spec,
        Arc::new(ChatBackend {
            release: Arc::new(tokio::sync::Notify::new()),
            wait_for_cancel: false,
            fail: false,
        }),
    );
    let stage = agent("chat-0001", &spec);
    let (_sandbox, mut gremlin, node, handle) = chat_fixture(stage);
    let target = gremlin
        .prepare_interactive_target_with_commands(true)
        .unwrap();
    let prepared_id = target.stage_run_id().unwrap().to_owned();
    let execution_end = target.end_signal();
    assert!(!execution_end.is_ended());
    let id = gremlin.id.to_string();
    let mut bus = Subscription::new(CorrId::new().with_run(&id));

    let error = tokio::time::timeout(Duration::from_secs(10), run_stage(&node, &mut gremlin))
        .await
        .expect("incompatible identity must fail before dispatching the backend")
        .unwrap_err();
    assert!(error
        .to_string()
        .contains("interactive session identity disagrees with stage invocation"));
    assert_no_active_invocations(gremlin.state.store_ref());
    let events = bus.drain();
    let pair: Vec<_> = boundaries(&events);
    assert_pair(&pair, &id, "chat-0001", "agent", &events);
    let invocation_id = pair[0].corr_id().stage_run_id().unwrap();
    assert_ne!(invocation_id, prepared_id);
    assert!(!events.iter().any(|event| matches!(event.kind(),
        EventKind::LogLine { line, .. } if line.starts_with("chat backend session: "))));
    assert!(!events.iter().any(|event| matches!(event.kind(),
        EventKind::StreamChunk { text } if text == "CHAT_MARKER")));
    assert!(execution_end.is_ended());
    assert!(handle.resolve_input(&id, &prepared_id, None).is_none());
    assert!(handle.resolve_input(&id, invocation_id, None).is_none());
    assert!(handle.target().end_signal().is_ended());
}

#[tokio::test]
async fn backend_setup_failure_closes_both_pairs_without_publishing_a_session() {
    // A valid model URI whose command cannot be parsed fails during backend construction.
    let stage = SequenceBuilder::new("outer")
        .stage(agent("bad", "cmd/\""))
        .build()
        .unwrap();
    let (_sandbox, mut gremlin, node) = fixture(stage);
    let (sessions, interactive) =
        crate::clients::interactive::InteractiveSessionFactory::for_pipeline();
    let before = interactive.target();
    assert_eq!(before.stage_run_id(), None);
    gremlin.interactive_sessions = Some(sessions);
    let mut bus = Subscription::for_run(&gremlin);
    let error = run_stage(&node, &mut gremlin).await.unwrap_err();
    assert!(
        error.to_string().contains("failed to parse command"),
        "{error}"
    );
    let after = interactive.target();
    assert_eq!(after.stage_run_id(), None);
    assert_eq!(after.nonce(), before.nonce());
    assert!(!after.accepts_commands());
    assert_no_active_invocations(gremlin.state.store_ref());
    let events = bus.boundaries();
    assert_nested_pairs(&events, gremlin.id.as_str(), "bad", "agent");
}

#[tokio::test]
async fn missing_output_bail_closes_leaf_and_enclosing_sequence() {
    let stage = SequenceBuilder::new("outer")
        .stage(
            AgentBuilder::new("writer")
                .model(ModelURI::parse("cmd/true").unwrap())
                .output(
                    "out",
                    crate::builders::artifacts::output("artifact://out.md"),
                )
                .prompt("write {out}")
                .build()
                .unwrap(),
        )
        .build()
        .unwrap();
    let (_sandbox, mut gremlin, node) = fixture(stage);
    let mut bus = Subscription::for_run(&gremlin);
    assert!(matches!(
        run_stage(&node, &mut gremlin).await,
        Err(super::RunError::Bail { .. })
    ));
    assert_no_active_invocations(gremlin.state.store_ref());
    let events = bus.boundaries();
    assert_nested_pairs(&events, gremlin.id.as_str(), "writer", "agent");
}

#[tokio::test]
async fn parallel_children_have_own_run_identities_visible_to_parent_subscription() {
    let stage = ParallelBuilder::new("fanout")
        .stage(exec(
            "left",
            "printf 'LEFT_OUT_MARKER\\n'; printf 'LEFT_ERR_MARKER\\n' >&2",
        ))
        .stage(exec(
            "right",
            "printf 'RIGHT_OUT_MARKER\\n'; printf 'RIGHT_ERR_MARKER\\n' >&2",
        ))
        .build()
        .unwrap();
    let (_sandbox, mut gremlin, node) = fixture(stage);
    let id = gremlin.id.to_string();
    let mut bus = Subscription::new(CorrId::new().with_run(&id));
    tokio::time::timeout(Duration::from_secs(20), run_stage(&node, &mut gremlin))
        .await
        .unwrap()
        .unwrap();
    assert_no_active_invocations(gremlin.state.store_ref());
    let all = bus.drain();
    let terminals: Vec<_> = all
        .iter()
        .filter(|event| matches!(event.kind(), EventKind::RunCompleted { .. }))
        .cloned()
        .collect();
    assert_eq!(
        terminals.len(),
        2,
        "child terminals must reach the parent run filter"
    );
    for event in &terminals {
        let EventKind::RunCompleted {
            id: child_id,
            exit_code,
        } = event.kind()
        else {
            unreachable!();
        };
        assert_eq!(*exit_code, 0);
        assert_ne!(child_id, &id);
        assert_eq!(event.corr_id(), &CorrId::new().with_run(child_id));
    }
    let events: Vec<_> = boundaries(&all);
    assert_eq!(
        events.len(),
        6,
        "parent subscription must include both child pairs"
    );
    let parent: Vec<_> = events
        .iter()
        .filter(|e| e.corr_id().run() == Some(id.as_str()))
        .cloned()
        .collect();
    assert_pair(&parent, &id, "fanout", "parallel", &all);
    let mut child_runs = HashSet::new();
    for name in ["left", "right"] {
        let child: Vec<_> = events
            .iter()
            .filter(|e| e.corr_id().stage() == Some(name))
            .cloned()
            .collect();
        let run = child[0].corr_id().run().unwrap();
        assert_ne!(run, id);
        assert!(child_runs.insert(run.to_owned()));
        let terminal = terminals
            .iter()
            .find(|event| event.corr_id().run() == Some(run))
            .unwrap();
        assert!(position(&all, &child[1]) < position(&all, terminal));
        assert!(CorrId::new()
            .with_run(run)
            .matches_prefix(&CorrId::new().with_run(&id)));
        assert_pair(&child, run, name, "exec", &all);
        let output: Vec<_> = all
            .iter()
            .filter(|e| e.corr_id() == child[0].corr_id())
            .cloned()
            .collect();
        assert_exec_envelopes(&output, &child);
        let marker = name.to_uppercase();
        for (is_stderr, suffix) in [(false, "OUT_MARKER"), (true, "ERR_MARKER")] {
            let expected = format!("{marker}_{suffix}");
            let lines: Vec<_> = all
                .iter()
                .filter(|event| {
                    matches!(
                        event.kind(),
                        EventKind::ExecOutput { text, .. } if text.trim() == expected
                    )
                })
                .collect();
            assert_eq!(lines.len(), 1, "missing or duplicated {expected}: {all:?}");
            let line = lines[0];
            assert_eq!(line.corr_id(), child[0].corr_id());
            assert!(position(&all, &child[0]) < position(&all, line));
            assert!(position(&all, line) < position(&all, &child[1]));
            assert!(matches!(
                line.kind(),
                EventKind::ExecOutput { is_stderr: actual, .. } if *actual == is_stderr
            ));
        }
        assert!(position(&all, &parent[0]) < position(&all, &child[0]));
        assert!(position(&all, &child[1]) < position(&all, &parent[1]));
    }
}
