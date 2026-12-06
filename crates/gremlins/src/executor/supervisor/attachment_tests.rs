use super::*;
use crate::log_record::LogRecord;
fn record(frame: &Value) -> LogRecord {
    LogRecord::decode(&frame.to_string()).unwrap()
}
use crate::events::{Bus, CorrId, ReceiverHalf, Subscriber, SubscriberRegistration};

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

fn watch_registry() -> Arc<RunRegistry> {
    let (shutdown, _) = tokio::sync::watch::channel(false);
    Arc::new(RunRegistry::new(shutdown))
}

fn start_watch(
    registry: Arc<RunRegistry>,
    request: Value,
) -> (
    BufReader<tokio::net::UnixStream>,
    tokio::task::JoinHandle<()>,
) {
    let (client, server) = tokio::net::UnixStream::pair().unwrap();
    let (read, write) = server.into_split();
    let task = tokio::spawn(async move {
        handle_watch(
            &request,
            &registry,
            BufReader::new(read),
            &SharedWriter::new(write),
        )
        .await;
    });
    (BufReader::new(client), task)
}

async fn finish_watch(task: tokio::task::JoinHandle<()>) {
    tokio::time::timeout(std::time::Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn watch_invalid_requests_return_error_frames() {
    use serde_json::json;
    for request in [
        json!({"op": "watch"}),
        json!({"op": "watch", "corr": null}),
        json!({"op": "watch", "corr": 7}),
        json!({"op": "watch", "corr": {}}),
        json!({"op": "watch", "corr": ""}),
        json!({"op": "watch", "corr": "not-a-correlation"}),
        json!({"op": "watch", "corr": "s:impl"}),
        json!({"op": "watch", "corr": "r:bad/id"}),
        json!({"op": "watch", "corr": "r:P", "id": "P"}),
        json!({"op": "watch", "corr": "r:P", "scope": "run"}),
    ] {
        let (mut reader, task) = start_watch(watch_registry(), request.clone());
        let frame = read_watch_frame(&mut reader).await;
        assert_eq!(frame["type"], "error", "{request}: {frame}");
        assert!(frame["message"].as_str().is_some(), "{frame}");
        finish_watch(task).await;
    }
}

#[tokio::test]
async fn watch_corr_requests_stream_selected_invocations_and_fanout_logs() {
    use serde_json::json;
    let dir = tempfile::tempdir().unwrap();
    let registry = watch_registry();
    let gremlin = super::super::chat::create_chat_gremlin(
        "P",
        &crate::model_uri::ModelURI::parse("cmd/echo").unwrap(),
        "helpful",
        dir.path(),
        &Default::default(),
    )
    .unwrap();
    let _gremlin = registry
        .register_chat_gremlin("P".into(), gremlin, super::super::CancelToken::new())
        .await;
    let bus = crate::events::init_bus();
    for (selection, event_corr, kind) in [
        (
            "r:P:x:inv",
            "r:P:s:impl:x:inv",
            EventKind::StreamChunk {
                text: "selected".into(),
            },
        ),
        (
            "r:P",
            "r:P.fanout.1.C",
            EventKind::LogLine {
                level: crate::events::LogLevel::Info,
                line: "fanout log".into(),
            },
        ),
    ] {
        let (mut reader, task) =
            start_watch(registry.clone(), json!({"op": "watch", "corr": selection}));
        assert_eq!(
            read_watch_frame(&mut reader).await,
            json!({"type": "watched", "corr": selection})
        );
        for corr in ["r:other:s:impl:x:inv", "r:Prefix:s:impl:x:inv"] {
            bus.emit(DispatchEvent::new(
                CorrId::try_parse(corr).unwrap(),
                kind.clone(),
            ));
        }
        if selection == "r:P:x:inv" {
            bus.emit(DispatchEvent::new(
                CorrId::try_parse("r:P:s:impl:x:other").unwrap(),
                kind.clone(),
            ));
        }
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(50),
                socket::read_json_line(&mut reader),
            )
            .await
            .is_err(),
            "non-matching events leaked into watch {selection}"
        );
        bus.emit(DispatchEvent::new(
            CorrId::try_parse(event_corr).unwrap(),
            kind.clone(),
        ));
        let frame = read_watch_frame(&mut reader).await;
        assert_eq!(record(&frame).corr_id.to_string(), event_corr);
        assert_eq!(frame["event"], serde_json::to_value(kind).unwrap());
        bus.emit(DispatchEvent::new(
            CorrId::new().with_run("P"),
            EventKind::RunCompleted { exit_code: 0 },
        ));
        finish_watch(task).await;
    }
    registry.stop_run("P").await;
}

#[test]
fn watch_rejects_invalid_selectors_without_broadening() {
    for invalid in [
        serde_json::json!(null),
        serde_json::json!(""),
        serde_json::json!(7),
        serde_json::json!({}),
    ] {
        for key in ["id", "stage", "stage_run_id", "scope"] {
            let mut request = serde_json::json!({"op": "watch", "corr": "r:watch-test"});
            request[key] = invalid.clone();
            assert!(watch_filter(&request).is_err(), "{request}");
        }
    }
    assert!(
        watch_filter(&serde_json::json!({"id": "watch-test", "scope": "conversation"})).is_err()
    );
    assert!(watch_filter(&serde_json::json!({"id": "watch-test", "target": {}})).is_err());
}

#[tokio::test]
async fn watch_unsupported_fields_return_generic_error_frames() {
    use serde_json::json;
    for field in ["stage_id", "execution_id", "target"] {
        for value in [
            Value::Null,
            json!(false),
            json!("old"),
            json!({"stage_id": "old"}),
            json!({"execution_id": "old"}),
        ] {
            if field == "target" && !value.is_object() {
                continue;
            }
            let mut request = json!({"op": "watch", "corr": "r:watch-test"});
            request[field] = value;
            let message = format!("unsupported watch field '{field}'");
            let (mut reader, task) = start_watch(watch_registry(), request.clone());
            assert_eq!(
                read_watch_frame(&mut reader).await,
                error_response(&message),
                "{request}"
            );
            finish_watch(task).await;
        }
    }
}

#[tokio::test]
async fn open_watch_rejects_commands_with_execution_id_as_read_only() {
    use serde_json::json;
    use tokio::io::AsyncWriteExt;

    let dir = tempfile::tempdir().unwrap();
    let registry = watch_registry();
    let gremlin = super::super::chat::create_chat_gremlin(
        "watch-test",
        &crate::model_uri::ModelURI::parse("cmd/echo").unwrap(),
        "helpful",
        dir.path(),
        &Default::default(),
    )
    .unwrap();
    let _gremlin = registry
        .register_chat_gremlin(
            "watch-test".into(),
            gremlin,
            super::super::CancelToken::new(),
        )
        .await;
    let (mut reader, task) = start_watch(registry, json!({"op": "watch", "corr": "r:watch-test"}));
    assert_eq!(
        read_watch_frame(&mut reader).await,
        json!({"type": "watched", "corr": "r:watch-test"})
    );

    reader
        .get_mut()
        .write_all(b"{\"cmd\":\"pause\",\"execution_id\":\"old\"}\n")
        .await
        .unwrap();
    assert_eq!(
        read_watch_frame(&mut reader).await,
        error_response("watch is read-only; commands are not accepted")
    );
    finish_watch(task).await;
}

#[test]
fn watch_rejects_replay_true_and_false() {
    for replay in [true, false] {
        assert_eq!(
            watch_filter(
                &serde_json::json!({"op": "watch", "corr": "r:watch-test", "replay": replay})
            )
            .unwrap_err(),
            "unsupported watch field 'replay'"
        );
    }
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
async fn watch_a_routes_logs_and_completion_by_correlation_only() {
    let a = CorrId::new().with_run("watch-a");
    let fixture = WatchFixture::new(a.clone());
    let (_sub, mut rx) = fixture.subscribe(16);
    let (client, server) = tokio::net::UnixStream::pair().unwrap();
    let (_server_read, server_write) = server.into_split();
    let writer = SharedWriter::new(server_write);
    let mut reader = BufReader::new(client);

    for run in ["watch-b", "watch-ab"] {
        let corr = CorrId::new().with_run(run);
        for kind in [
            EventKind::LogLine {
                level: crate::events::LogLevel::Info,
                line: format!("{run} log"),
            },
            EventKind::RunStarted {
                definition: "test".into(),
                stage: "build".into(),
            },
            EventKind::RunCompleted { exit_code: 0 },
            EventKind::RunFailed {
                exit_code: 1,
                error: None,
            },
            EventKind::RunStopped {},
            EventKind::RunRemoved {},
        ] {
            let dispatch = DispatchEvent::new(corr.clone(), kind.clone());
            assert!(!watch_accepts(&dispatch, &a), "{run}: {kind:?}");
            assert!(watch_frame(&dispatch, &a).is_none(), "{run}: {kind:?}");
            assert!(!forward_watch(&writer, &a, Recv::Event(dispatch))
                .await
                .unwrap());
            fixture.emit(&corr, kind);
        }
    }
    fixture.emit(
        &a,
        EventKind::LogLine {
            level: crate::events::LogLevel::Info,
            line: "A log".into(),
        },
    );
    fixture.emit(&a, EventKind::RunCompleted { exit_code: 0 });

    let log = receive(&mut rx, "A log").await;
    assert_eq!(log.corr_id().run(), Some("watch-a"));
    assert!(watch_accepts(&log, &a));
    assert!(!forward_watch(&writer, &a, Recv::Event(log)).await.unwrap());
    assert_eq!(
        read_watch_frame(&mut reader).await["event"],
        serde_json::json!({"type": "log_line", "level": "info", "line": "A log"})
    );

    let completion = receive(&mut rx, "A completion").await;
    assert_eq!(completion.corr_id().run(), Some("watch-a"));
    assert!(watch_accepts(&completion, &a));
    assert!(forward_watch(&writer, &a, Recv::Event(completion))
        .await
        .unwrap());
    assert_eq!(
        read_watch_frame(&mut reader).await["event"],
        serde_json::json!({"type": "run_completed", "exit_code": 0})
    );
}

#[tokio::test]
async fn watch_dot_descendants_route_multiline_logs_and_chunks_without_ending_parent() {
    let runs = ["dot-watch", "dot-watch.child", "dot-watch.child.grandchild"];
    for (selected, selected_run) in runs.iter().enumerate() {
        let filter = CorrId::new().with_run(*selected_run);
        let fixture = WatchFixture::new(filter.clone());
        let (_sub, mut rx) = fixture.subscribe(32);
        let (client, server) = tokio::net::UnixStream::pair().unwrap();
        let (_server_read, server_write) = server.into_split();
        let writer = SharedWriter::new(server_write);
        let mut reader = BufReader::new(client);

        for run in runs.iter().skip(selected + 1) {
            let corr = CorrId::new().with_run(*run);
            for kind in [
                EventKind::RunStarted {
                    definition: "test".into(),
                    stage: "build".into(),
                },
                EventKind::RunCompleted { exit_code: 0 },
                EventKind::RunFailed {
                    exit_code: 1,
                    error: None,
                },
                EventKind::RunStopped {},
                EventKind::RunRemoved {},
            ] {
                let dispatch = DispatchEvent::new(corr.clone(), kind.clone());
                assert!(watch_accepts(&dispatch, &filter));
                assert!(watch_frame(&dispatch, &filter).is_some());
                assert_eq!(watch_effect(&dispatch, &filter), WatchEffect::None);
                fixture.emit(&corr, kind);
                let received = receive(&mut rx, "descendant lifecycle").await;
                let expected = watch_frame(&received, &filter).unwrap();
                assert!(!forward_watch(&writer, &filter, Recv::Event(received))
                    .await
                    .unwrap());
                assert_eq!(read_watch_frame(&mut reader).await, expected);
            }
        }

        for (index, run) in runs.iter().enumerate() {
            let corr = CorrId::new().with_run(*run);
            let line = format!("{run} first line\n{run} second line\n");
            for kind in [
                EventKind::LogLine {
                    level: crate::events::LogLevel::Info,
                    line: line.clone(),
                },
                EventKind::StreamChunk { text: line.clone() },
            ] {
                let dispatch = DispatchEvent::new(corr.clone(), kind.clone());
                assert_eq!(watch_accepts(&dispatch, &filter), index >= selected);
                assert_eq!(watch_frame(&dispatch, &filter).is_some(), index >= selected);
                fixture.emit(&corr, kind);
            }
        }
        for run in runs.iter().skip(selected) {
            for (kind, field) in [("log_line", "line"), ("stream_chunk", "text")] {
                let dispatch = receive(&mut rx, kind).await;
                assert!(!forward_watch(&writer, &filter, Recv::Event(dispatch))
                    .await
                    .unwrap());
                let frame = read_watch_frame(&mut reader).await;
                assert_eq!(frame["event"]["type"], kind);
                assert_eq!(record(&frame).corr_id.run().unwrap(), *run);
                assert_eq!(
                    frame["event"][field],
                    format!("{run} first line\n{run} second line\n")
                );
            }
        }
        fixture.emit(&filter, EventKind::RunCompleted { exit_code: 0 });
        let completion = receive(&mut rx, "exact completion").await;
        assert!(forward_watch(&writer, &filter, Recv::Event(completion))
            .await
            .unwrap());
        let frame = read_watch_frame(&mut reader).await;
        assert_eq!(frame["event"]["type"], "run_completed");
        assert_eq!(record(&frame).corr_id.run().unwrap(), *selected_run);
    }
}

#[tokio::test]
async fn watch_terminal_identity_and_restart_rules() {
    let fixture = WatchFixture::new(CorrId::new());
    let (_sub, mut rx) = fixture.subscribe_lossless();
    let stage = CorrId::new().with_run("parent").with_stage("build");
    let exact = stage.clone().with_stage_run_id("chosen");
    for (
        name,
        (run, corr_stage, invocation),
        (_payload_run, payload_stage, payload_invocation),
        expected,
    ) in [
        (
            "exact",
            ("parent", "build", "chosen"),
            ("parent", "build", "chosen"),
            WatchEffect::InvocationClosed,
        ),
        (
            "child",
            ("parent.child", "build", "chosen"),
            ("parent.child", "build", "chosen"),
            WatchEffect::InvocationClosed,
        ),
        (
            "childish_other_invocation",
            ("parent.childish", "build", "other"),
            ("parent.childish", "build", "chosen"),
            WatchEffect::None,
        ),
        (
            "foreign",
            ("foreign", "build", "chosen"),
            ("foreign", "build", "chosen"),
            WatchEffect::None,
        ),
        (
            "payload_run_mismatch",
            ("parent", "build", "chosen"),
            ("other", "build", "chosen"),
            WatchEffect::InvocationClosed,
        ),
        (
            "child_payload_parent",
            ("parent.child", "build", "chosen"),
            ("parent", "build", "chosen"),
            WatchEffect::InvocationClosed,
        ),
        (
            "correlation_stage_mismatch",
            ("parent", "other", "chosen"),
            ("parent", "build", "chosen"),
            WatchEffect::None,
        ),
        (
            "payload_stage_mismatch",
            ("parent", "build", "chosen"),
            ("parent", "other", "chosen"),
            WatchEffect::None,
        ),
        (
            "correlation_invocation_mismatch",
            ("parent", "build", "other"),
            ("parent", "build", "chosen"),
            WatchEffect::None,
        ),
        (
            "payload_invocation_mismatch",
            ("parent", "build", "chosen"),
            ("parent", "build", "other"),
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
            let expected = if !matches {
                WatchEffect::None
            } else if matches!(&kind, EventKind::RunStarted { .. }) {
                WatchEffect::RunStarted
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

#[test]
fn watch_records_preserve_dispatch_envelope() {
    use std::str::FromStr;
    let corr = CorrId::from_str("r:P:s:impl:k:2.a3f1:x:inv:q:t1:y:agent").unwrap();
    let filter = CorrId::new().with_run("P");
    for event in [
        EventKind::StreamChunk {
            text: "hello".into(),
        },
        EventKind::RunCompleted { exit_code: 0 },
    ] {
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
        assert_eq!(
            frame["event"],
            serde_json::to_value(dispatch.kind()).unwrap()
        );
        for key in [
            "run_id",
            "stage",
            "stage_run_id",
            "stage_type",
            "correlation_stage",
            "correlation_turn",
        ] {
            assert!(frame.get(key).is_none(), "unexpected {key}");
        }
    }
}
