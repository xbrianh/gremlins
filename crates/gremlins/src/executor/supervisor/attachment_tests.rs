use super::*;
use crate::events::{Bus, CorrId, ReceiverHalf, Subscriber, SubscriberRegistration};
use crate::{executor::gremlin::Gremlin, log_record::LogRecord};
use serde_json::json;

fn corr(value: &str) -> CorrId {
    CorrId::try_parse(value).unwrap()
}
fn chunk(text: &str) -> EventKind {
    EventKind::StreamChunk { text: text.into() }
}
fn record(frame: &Value) -> LogRecord {
    LogRecord::decode(&frame.to_string()).unwrap()
}
fn completed() -> EventKind {
    EventKind::RunCompleted { exit_code: 0 }
}
fn assert_record(frame: &Value, corr: &CorrId, kind: &EventKind) {
    assert_eq!(&record(frame).corr_id, corr);
    assert_eq!(frame["event"], json!(kind));
}
type Dispatch = DispatchEvent<EventKind>;
type WatchReader = BufReader<tokio::net::UnixStream>;
type WatchTask = tokio::task::JoinHandle<()>;
type ServerReader = BufReader<tokio::net::unix::OwnedReadHalf>;

struct WatchFixture {
    bus: Bus<EventKind>,
    filter: CorrId,
}

impl WatchFixture {
    fn new(filter: CorrId) -> Self {
        Self {
            bus: Bus::new(),
            filter,
        }
    }

    fn emit(&self, corr: &CorrId, kind: EventKind) {
        self.bus.emit(DispatchEvent::new(corr.clone(), kind));
    }

    fn chunk(&self, corr: &CorrId, text: &str) {
        self.emit(corr, EventKind::StreamChunk { text: text.into() });
    }

    fn frame(&self, dispatch: &DispatchEvent<EventKind>) -> Value {
        watch_frame(dispatch, &self.filter).unwrap()
    }

    fn subscribe(&self, capacity: usize) -> (Subscriber<EventKind>, ReceiverHalf<EventKind>) {
        let filter = self.filter.clone();
        self.bus
            .subscribe_filtered(
                SubscriberRegistration::lag_tolerant(self.filter.clone(), capacity),
                move |event| watch_accepts(event, &filter),
            )
            .unwrap()
    }

    fn subscribe_lossless(&self) -> (Subscriber<EventKind>, ReceiverHalf<EventKind>) {
        self.bus
            .subscribe(SubscriberRegistration::lossless(self.filter.clone()))
            .unwrap()
    }
}

async fn receive(rx: &mut ReceiverHalf<EventKind>, name: &str) -> DispatchEvent<EventKind> {
    let Recv::Event(event) = rx.recv().await else {
        panic!("missing {name}")
    };
    event
}

async fn within<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(std::time::Duration::from_secs(2), future)
        .await
        .unwrap()
}
async fn read_watch_frame(reader: &mut BufReader<tokio::net::UnixStream>) -> Value {
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        socket::read_json_line(reader),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap()
}

async fn assert_watched(reader: &mut WatchReader, selection: &str) {
    assert_eq!(
        read_watch_frame(reader).await,
        json!({"type": "watched", "corr": selection})
    );
}
fn watch_connection() -> (WatchReader, ServerReader, SharedWriter) {
    let (client, server) = tokio::net::UnixStream::pair().unwrap();
    let (read, write) = server.into_split();
    (
        BufReader::new(client),
        BufReader::new(read),
        SharedWriter::new(write),
    )
}
fn start_watch(registry: Arc<RunRegistry>, request: Value) -> (WatchReader, WatchTask) {
    let (client, reader, writer) = watch_connection();
    let task = tokio::spawn(async move {
        handle_watch(&request, &registry, reader, &writer).await;
    });
    (client, task)
}
fn watch_registry() -> Arc<RunRegistry> {
    let (shutdown, _) = tokio::sync::watch::channel(false);
    Arc::new(RunRegistry::new(shutdown))
}
async fn registered_watch(sandbox: &crate::test_support::Sandbox) -> (Arc<RunRegistry>, Gremlin) {
    let registry = watch_registry();
    let gremlin = crate::executor::gremlin::Gremlin::init_chat(
        &registry.reserve_chat_id().await.unwrap(),
        &crate::model_uri::ModelURI::parse("openai/echo").unwrap(),
        "helpful",
        sandbox.path(),
        &Default::default(),
        std::sync::Arc::new(crate::config::Config::default()),
    )
    .unwrap();
    let gremlin = registry
        .register_chat_for_test(gremlin, crate::clients::cancel::CancelToken::new())
        .await;
    (registry, gremlin)
}
async fn acknowledged_watch(
    registry: &Arc<RunRegistry>,
    selection: &str,
) -> (WatchReader, WatchTask) {
    let (mut reader, task) =
        start_watch(registry.clone(), json!({"op": "watch", "corr": selection}));
    assert_watched(&mut reader, selection).await;
    (reader, task)
}
#[tokio::test]
async fn watch_ending_during_liveness_check_still_ends() {
    let sandbox = crate::test_support::Sandbox::new();
    let (registry, gremlin) = registered_watch(&sandbox).await;
    let id = gremlin.id().to_string();
    let selection = format!("r:{id}");
    let request = json!({"op": "watch", "corr": selection});
    let (mut reader, server_read, writer) = watch_connection();
    let map_guard = registry.lock_runs_for_test().await;
    let mut watch = Box::pin(handle_watch(&request, &registry, server_read, &writer));
    assert!(futures::poll!(watch.as_mut()).is_pending());
    crate::events::init_bus().emit(Dispatch::new(corr(&selection), completed()));
    drop(map_guard);
    let task = async {
        assert_watched(&mut reader, &selection).await;
        assert_record(
            &read_watch_frame(&mut reader).await,
            &corr(&selection),
            &completed(),
        );
        assert_eq!(
            read_watch_frame(&mut reader).await,
            json!({"type": "watch_ended"})
        );
    };
    within(async {
        tokio::join!(watch, task);
    })
    .await;
    registry.stop_run(&id).await;
}

#[tokio::test]
async fn watch_rejections_return_error_frames() {
    let mut requests = vec![
        json!({"op": "watch"}),
        json!({"id": "watch-test", "scope": "conversation"}),
        json!({"id": "watch-test", "target": {}}),
        json!({"op": "watch", "corr": "r:P", "id": "P"}),
        json!({"op": "watch", "corr": "r:P", "scope": "run"}),
    ];
    let invalid_fields = json!({
        "corr": [null, 7, {}, "", "not-a-correlation", "s:impl", "r:bad/id"],
        "id stage stage_run_id scope": [null, "", 7, {}],
        "stage_id execution_id target": [null, false, "old", {"stage_id": "old"}, {"execution_id": "old"}],
        "replay": [true, false],
    });
    for (fields, values) in invalid_fields.as_object().unwrap() {
        for field in fields.split_whitespace() {
            for value in values.as_array().unwrap() {
                if field == "target" && !value.is_object() {
                    continue;
                }
                let mut request = json!({"op": "watch", "corr": "r:watch-test"});
                request[field] = value.clone();
                requests.push(request);
            }
        }
    }
    let registry = watch_registry();
    for request in requests {
        let expected = watch_filter(&request).unwrap_err();
        let (mut reader, task) = start_watch(registry.clone(), request.clone());
        let frame = read_watch_frame(&mut reader).await;
        assert_eq!(frame, error_response(&expected), "{request}");
        within(task).await.unwrap();
        for field in ["stage_id", "execution_id", "target", "replay"] {
            if request.get(field).is_some() && request.get("id").is_none() {
                assert_eq!(expected, format!("unsupported watch field '{field}'"));
            }
        }
    }
}
#[tokio::test]
async fn open_watch_rejects_commands_with_execution_id_as_read_only() {
    use tokio::io::AsyncWriteExt;

    let sandbox = crate::test_support::Sandbox::new();
    let (registry, gremlin) = registered_watch(&sandbox).await;
    let id = gremlin.id().to_string();
    for command in [
        json!({"cmd": "pause", "execution_id": "old"}),
        json!({"cmd": "message", "text": "hello"}),
        json!({"cmd": "resume"}),
    ] {
        let (mut reader, task) = acknowledged_watch(&registry, &format!("r:{id}")).await;
        reader
            .get_mut()
            .write_all(format!("{command}\n").as_bytes())
            .await
            .unwrap();
        assert_eq!(
            read_watch_frame(&mut reader).await,
            error_response("watch is read-only; commands are not accepted"),
            "{command}"
        );
        within(task).await.unwrap();
    }
    registry.stop_run(&id).await;
}
#[tokio::test]
async fn watch_live_chunks_use_corr_type_without_boundary_evidence() {
    for stage_type in [
        Some("agent"),
        Some("exec"),
        Some("sequence"),
        Some("parallel"),
        Some("unknown"),
        None,
    ] {
        let filter = CorrId::new().with_run("running-watch");
        let fixture = WatchFixture::new(filter.clone());
        let (_sub, mut rx) = fixture.subscribe(256);
        let untyped = filter
            .clone()
            .with_stage("worker")
            .with_stage_run_id("one")
            .with_turn_token("caller-turn");
        let corr = match stage_type {
            Some(stage_type) => untyped.clone().with_stage_type(stage_type),
            None => untyped.clone(),
        };
        fixture.chunk(&corr, "live");
        let event = receive(&mut rx, "chunk").await;
        let live = fixture.frame(&event);
        assert_eq!(live["event"]["type"], "stream_chunk");
        assert_eq!(live["event"]["text"], "live");
        assert!(live.get("sequence").is_none());
        assert_eq!(record(&live).corr_id.stage_type(), stage_type);
        assert_eq!(record(&live).corr_id.run().unwrap(), "running-watch");
        assert_eq!(record(&live).corr_id.stage().unwrap(), "worker");
        assert_eq!(record(&live).corr_id.stage_run_id().unwrap(), "one");
        assert_eq!(record(&live).corr_id.turn_token().unwrap(), "caller-turn");
        for unrelated in [
            untyped.clone().with_stage("other"),
            untyped.clone().with_stage_run_id("two"),
            untyped.clone().with_run("running-watch.child"),
        ] {
            fixture.chunk(&unrelated, "unknown");
            let event = receive(&mut rx, "chunk").await;
            assert!(fixture.frame(&event).get("stage_type").is_none());
        }
    }
}
#[tokio::test]
async fn watch_untyped_tool_preserves_tool_and_run_identity() {
    let corr = CorrId::new()
        .with_run("unknown-watch")
        .with_stage("worker")
        .with_stage_run_id("one")
        .with_turn_token("turn");
    let fixture = WatchFixture::new(corr.clone());
    let (_sub, mut rx) = fixture.subscribe_lossless();
    fixture.emit(
        &corr,
        EventKind::ToolResult {
            id: "tool-42".into(),
            name: "Bash".into(),
            call: "pwd".into(),
            output: "/work".into(),
            status: crate::events::ToolStatus::Succeeded,
        },
    );
    let event = receive(&mut rx, "tool result").await;
    let frame = fixture.frame(&event);
    assert_eq!(frame["event"]["id"], "tool-42");
    assert_eq!(record(&frame).corr_id.run().unwrap(), "unknown-watch");
    assert_eq!(record(&frame).corr_id.stage_run_id().unwrap(), "one");
    assert_eq!(record(&frame).corr_id.turn_token().unwrap(), "turn");
    assert!(frame.get("stage_type").is_none());
}
#[tokio::test]
async fn watch_boundary_payload_type_wins_without_classifying_later_chunks() {
    let filter = CorrId::new().with_run("closed-watch");
    let corr = filter.clone().with_stage("worker").with_stage_run_id("one");
    let fixture = WatchFixture::new(filter);
    let (_sub, mut rx) = fixture.subscribe_lossless();
    for active in [true, false] {
        fixture.emit(
            &corr.clone().with_stage_type("agent"),
            EventKind::StageBoundary {
                stage: "worker".into(),
                stage_run_id: "one".into(),
                stage_type: "exec".into(),
                active,
            },
        );
        let event = receive(&mut rx, "boundary").await;
        assert_eq!(event.corr_id().stage_type(), Some("agent"));
        assert_eq!(fixture.frame(&event)["event"]["stage_type"], "exec");
        fixture.chunk(&corr, "unclassified");
        let event = receive(&mut rx, "chunk").await;
        assert!(fixture.frame(&event).get("stage_type").is_none());
    }
}
#[tokio::test]
async fn watch_boundaries_never_supply_missing_corr_type() {
    let filter = CorrId::new().with_run("metadata-watch");
    let corr = filter.clone().with_stage("worker").with_stage_run_id("one");
    for (stage, invocation) in [("worker", "one"), ("container", "one"), ("worker", "other")] {
        let fixture = WatchFixture::new(filter.clone());
        let (_sub, mut rx) = fixture.subscribe(16);
        fixture.emit(
            &corr,
            EventKind::StageBoundary {
                stage: stage.into(),
                stage_run_id: invocation.into(),
                stage_type: "agent".into(),
                active: true,
            },
        );
        let event = receive(&mut rx, "boundary").await;
        assert!(event.corr_id().stage_type().is_none());
        assert_eq!(fixture.frame(&event)["event"]["stage_type"], "agent");
        fixture.chunk(&corr, "chunk");
        let event = receive(&mut rx, "chunk").await;
        assert!(fixture.frame(&event).get("stage_type").is_none());
    }
}
#[tokio::test]
async fn stream_watch_first_frame_is_watched_without_replay() {
    let filter = CorrId::new().with_run("live-watch");
    let fixture = WatchFixture::new(filter.clone());
    fixture.chunk(&filter, "pre-subscription chunk");
    let (_sub, rx) = fixture.subscribe(16);
    fixture.chunk(&filter, "queued live chunk");
    let (client, server) = tokio::net::UnixStream::pair().unwrap();
    let (server_read, server_write) = server.into_split();
    let task = tokio::spawn(async move {
        let writer = SharedWriter::new(server_write);
        stream_watch(BufReader::new(server_read), &writer, &filter, rx).await;
    });
    let mut reader = BufReader::new(client);
    let watched = read_watch_frame(&mut reader).await;
    assert_eq!(
        watched,
        serde_json::json!({
            "type": "watched", "corr": "r:live-watch",
        })
    );
    let chunk = read_watch_frame(&mut reader).await;
    assert_eq!(chunk["event"]["type"], "stream_chunk");
    assert_eq!(chunk["event"]["text"], "queued live chunk");
    assert!(chunk.get("sequence").is_none());
    drop(reader);
    tokio::time::timeout(std::time::Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
}
#[tokio::test]
async fn watches_end_with_daemon_announcement_before_eof() {
    for selection in ["r:A", "r:A:s:x", "r:A:s:x:x:inv"] {
        let filter = corr(selection);
        let bus = Bus::new();
        let accepts = filter.clone();
        let (_sub, rx) = bus
            .subscribe_filtered(
                SubscriberRegistration::lag_tolerant(corr("r:A"), 16),
                move |event| watch_accepts(event, &accepts),
            )
            .unwrap();
        let (mut reader, server_read, writer) = watch_connection();
        let task = tokio::spawn(async move {
            stream_watch(server_read, &writer, &filter, rx).await;
        });
        assert_watched(&mut reader, selection).await;
        let (identity, ending) = if selection == "r:A:s:x:x:inv" {
            (
                corr(selection),
                EventKind::StageBoundary {
                    stage: "x".into(),
                    stage_run_id: "inv".into(),
                    stage_type: "agent".into(),
                    active: false,
                },
            )
        } else {
            (corr("r:A"), completed())
        };
        bus.emit(Dispatch::new(identity.clone(), ending.clone()));
        if identity.matches_prefix(&corr(selection)) {
            assert_record(&read_watch_frame(&mut reader).await, &identity, &ending);
        }
        assert_eq!(
            read_watch_frame(&mut reader).await,
            json!({"type": "watch_ended"})
        );
        assert!(within(socket::read_json_line(&mut reader))
            .await
            .unwrap()
            .is_none());
        within(task).await.unwrap();
    }
}

async fn send(writer: &SharedWriter, filter: &CorrId, dispatch: Dispatch) -> bool {
    forward_watch(writer, filter, Recv::Event(dispatch))
        .await
        .unwrap()
}
fn lifecycle_events() -> impl Iterator<Item = EventKind> {
    let events: [EventKind; 4] = serde_json::from_value(json!([
        {"type": "run_started", "definition": "test", "stage": "build"},
        {"type": "run_stopped"}, {"type": "run_completed", "exit_code": 0},
        {"type": "run_failed", "exit_code": 1, "error": null},
    ]))
    .unwrap();
    events.into_iter()
}
async fn queue_route(
    fixture: &WatchFixture,
    writer: &SharedWriter,
    expected: &mut Vec<Dispatch>,
    dispatch: Dispatch,
    matches: bool,
) {
    assert_eq!(watch_accepts(&dispatch, &fixture.filter), matches);
    assert_eq!(watch_frame(&dispatch, &fixture.filter).is_some(), matches);
    assert_eq!(watch_effect(&dispatch, &fixture.filter), WatchEffect::None);
    if matches {
        expected.push(dispatch.clone());
    } else {
        assert!(!send(writer, &fixture.filter, dispatch.clone()).await);
    }
    fixture.bus.emit(dispatch);
}
async fn check_watch_request_routing() {
    let sandbox = crate::test_support::Sandbox::new();
    let (registry, gremlin) = registered_watch(&sandbox).await;
    let id = gremlin.id().to_string();
    let bus = crate::events::init_bus();
    for (selection, event_corr, kind) in [
        (
            format!("r:{id}:x:inv"),
            format!("r:{id}:s:impl:x:inv"),
            chunk("selected"),
        ),
        (
            format!("r:{id}"),
            format!("r:{id}.fanout.1.C"),
            EventKind::info("fanout log"),
        ),
    ] {
        let (mut reader, task) = acknowledged_watch(&registry, &selection).await;
        for other in [
            "r:other:s:impl:x:inv".to_string(),
            format!("r:{id}fix:s:impl:x:inv"),
            format!("r:{id}:s:impl:x:other"),
        ] {
            if other != format!("r:{id}:s:impl:x:other") || selection == format!("r:{id}:x:inv") {
                bus.emit(Dispatch::new(corr(&other), kind.clone()));
            }
        }
        bus.emit(Dispatch::new(corr(&event_corr), kind.clone()));
        let frame = read_watch_frame(&mut reader).await;
        assert_record(&frame, &corr(&event_corr), &kind);
        bus.emit(Dispatch::new(corr(&format!("r:{id}")), completed()));
        within(task).await.unwrap();
    }
    registry.stop_run(&id).await;
}
#[tokio::test]
async fn watch_routes_selectors_descendants_and_completion_by_correlation() {
    check_watch_request_routing().await;
    for selection in ["r:P", "r:P.child", "r:P.child.grandchild", "r:P:x:inv"] {
        let filter = corr(selection);
        let fixture = WatchFixture::new(filter.clone());
        let (_sub, mut rx) = fixture.subscribe(64);
        let selected_run = filter.run().unwrap();
        let descendant_prefix = format!("{selected_run}.");
        let (mut reader, _read, writer) = watch_connection();
        let mut expected = Vec::new();
        for run in "other Prefix P.childish P P.child P.child.grandchild".split_whitespace() {
            for invocation in ["inv", "other"] {
                let id = corr(&format!("r:{run}:s:impl:x:{invocation}"));
                let matches = (run == selected_run || run.starts_with(&descendant_prefix))
                    && filter.stage_run_id().is_none_or(|id| id == invocation);
                for kind in [
                    EventKind::info("first line\nsecond line\n"),
                    chunk("first line\nsecond line\n"),
                ] {
                    let dispatch = Dispatch::new(id.clone(), kind);
                    queue_route(&fixture, &writer, &mut expected, dispatch, matches).await;
                }
            }
            for kind in lifecycle_events().chain([EventKind::RunRemoved {}]) {
                // Exact lifecycle is tested below; descendants must never end the watch.
                if Some(run) == filter.run() {
                    continue;
                }
                let matches =
                    run.starts_with(&descendant_prefix) && filter.stage_run_id().is_none();
                let dispatch = Dispatch::new(CorrId::new().with_run(run), kind);
                queue_route(&fixture, &writer, &mut expected, dispatch, matches).await;
            }
        }
        // Exact completion is a queue/wire sentinel: rejected events cannot hide after it.
        fixture.emit(&filter, completed());
        expected.push(Dispatch::new(filter.clone(), completed()));
        let count = expected.len();
        for (index, expected) in expected.into_iter().enumerate() {
            let dispatch = within(receive(&mut rx, "routed event")).await;
            assert_eq!(dispatch.corr_id(), expected.corr_id());
            assert_eq!(json!(dispatch.kind()), json!(expected.kind()));
            assert_eq!(send(&writer, &filter, dispatch).await, index + 1 == count);
            let frame = read_watch_frame(&mut reader).await;
            assert_record(&frame, expected.corr_id(), expected.kind());
        }
    }
}
#[tokio::test]
async fn watch_terminal_identity_and_restart_rules() {
    let fixture = WatchFixture::new(CorrId::new());
    let (_sub, mut rx) = fixture.subscribe_lossless();
    let stage = CorrId::new().with_run("parent").with_stage("build");
    let exact = stage.clone().with_stage_run_id("chosen");
    for (name, (run, corr_stage, invocation), (payload_stage, payload_invocation), expected) in [
        (
            "exact",
            ("parent", "build", "chosen"),
            ("build", "chosen"),
            WatchEffect::InvocationClosed,
        ),
        (
            "child",
            ("parent.child", "build", "chosen"),
            ("build", "chosen"),
            WatchEffect::InvocationClosed,
        ),
        (
            "childish_other_invocation",
            ("parent.childish", "build", "other"),
            ("build", "chosen"),
            WatchEffect::None,
        ),
        (
            "foreign",
            ("foreign", "build", "chosen"),
            ("build", "chosen"),
            WatchEffect::None,
        ),
        (
            "correlation_stage_mismatch",
            ("parent", "other", "chosen"),
            ("build", "chosen"),
            WatchEffect::None,
        ),
        (
            "payload_stage_mismatch",
            ("parent", "build", "chosen"),
            ("other", "chosen"),
            WatchEffect::None,
        ),
        (
            "correlation_invocation_mismatch",
            ("parent", "build", "other"),
            ("build", "chosen"),
            WatchEffect::None,
        ),
        (
            "payload_invocation_mismatch",
            ("parent", "build", "chosen"),
            ("build", "other"),
            WatchEffect::None,
        ),
    ] {
        fixture.emit(
            &CorrId::new()
                .with_run(run)
                .with_stage(corr_stage)
                .with_stage_run_id(invocation),
            EventKind::StageBoundary {
                stage: payload_stage.into(),
                stage_run_id: payload_invocation.into(),
                stage_type: "agent".into(),
                active: false,
            },
        );
        let Recv::Event(dispatch) = rx.recv().await else {
            panic!("missing boundary")
        };
        assert_eq!(watch_effect(&dispatch, &exact), expected, "{name}");
        assert_eq!(watch_effect(&dispatch, &stage), WatchEffect::None, "{name}");
    }
    for (corr_run, matches) in [
        ("parent", true),
        ("foreign", false),
        ("parent.child", false),
    ] {
        for kind in [
            EventKind::RunStarted {
                definition: "test".into(),
                stage: "build".into(),
            },
            EventKind::RunStopped {},
            EventKind::RunCompleted { exit_code: 0 },
            EventKind::RunFailed {
                exit_code: 1,
                error: None,
            },
        ] {
            let expected = if !matches || matches!(&kind, EventKind::RunStarted { .. }) {
                WatchEffect::None
            } else {
                WatchEffect::RunEnded
            };
            fixture.emit(&CorrId::new().with_run(corr_run), kind);
            let Recv::Event(dispatch) = rx.recv().await else {
                panic!("missing run lifecycle event")
            };
            for filter in [&exact, &stage] {
                assert_eq!(watch_effect(&dispatch, filter), expected);
            }
            if matches {
                let frame = watch_frame(&dispatch, &CorrId::new().with_run("parent")).unwrap();
                assert_eq!(record(&frame).corr_id.run().unwrap(), "parent");
                assert!(frame.get("id").is_none());
            }
        }
    }
}
#[tokio::test]
async fn nested_stage_watch_routes_structural_paths_and_closes_exact_invocation() {
    let filter = watch_filter(&json!({"op":"watch", "corr":"r:P:s:inspect.plan:x:inv"})).unwrap();
    let fixture = WatchFixture::new(CorrId::new().with_run("P"));
    let (_sub, mut rx) = fixture.subscribe_lossless();
    let (mut reader, _read, writer) = watch_connection();
    for (stage, invocation, matches) in [
        ("inspect.plan", "inv", true),
        ("inspect.plan.verify", "inv", true),
        ("inspect.planning", "inv", false),
        ("other.plan", "inv", false),
        ("plan", "inv", false),
        ("inspect.plan", "other", false),
    ] {
        let identity = CorrId::new()
            .with_run("P")
            .with_stage(stage)
            .with_stage_run_id(invocation);
        let dispatch = Dispatch::new(identity.clone(), chunk("nested"));
        assert_eq!(watch_accepts(&dispatch, &filter), matches, "{identity}");
        assert_eq!(watch_frame(&dispatch, &filter).is_some(), matches);
        assert!(!send(&writer, &filter, dispatch).await);
        if matches {
            assert_record(
                &read_watch_frame(&mut reader).await,
                &identity,
                &chunk("nested"),
            );
        }
    }
    for (corr_stage, payload_stage, invocation, active, closes) in [
        ("inspect.plan", "plan", "inv", false, false),
        ("plan", "inspect.plan", "inv", false, false),
        ("other.plan", "other.plan", "inv", false, false),
        ("inspect.plan", "inspect.plan", "other", false, false),
        ("inspect.plan", "inspect.plan", "inv", true, false),
        ("inspect.plan", "inspect.plan", "inv", false, true),
    ] {
        let identity = CorrId::new()
            .with_run("P")
            .with_stage(corr_stage)
            .with_stage_run_id(invocation);
        let kind = EventKind::StageBoundary {
            stage: payload_stage.into(),
            stage_run_id: invocation.into(),
            stage_type: "agent".into(),
            active,
        };
        fixture.emit(&identity, kind.clone());
        let dispatch = within(receive(&mut rx, "nested boundary")).await;
        assert_eq!(send(&writer, &filter, dispatch).await, closes);
        if identity.matches_prefix(&filter) {
            assert_record(&read_watch_frame(&mut reader).await, &identity, &kind);
        }
    }
}

#[test]
fn watch_records_preserve_dispatch_envelope() {
    let filter = corr("r:P");
    let corr = corr("r:P:s:impl:k:2.a3f1:x:inv:q:t1:y:agent");
    for event in [chunk("hello"), completed()] {
        let dispatch = DispatchEvent::new(corr.clone(), event).with_context(
            gremlins_magic_bus::EventContext {
                model: Some("m1".into()),
                task_kind: Some("implement".into()),
            },
        );
        let frame = watch_frame(&dispatch, &filter).unwrap();
        let decoded = record(&frame);
        assert_eq!(decoded.corr_id, corr);
        assert_eq!(decoded.seq, dispatch.seq());
        assert_eq!(decoded.ts, dispatch.ts().wall_millis());
        assert_eq!(decoded.model.as_deref(), Some("m1"));
        assert_eq!(decoded.task_kind.as_deref(), Some("implement"));
        assert_eq!(frame["event"], json!(dispatch.kind()));
        for key in "run_id stage stage_run_id stage_type correlation_stage correlation_turn"
            .split_whitespace()
        {
            assert!(frame.get(key).is_none(), "unexpected {key}");
        }
    }
}
