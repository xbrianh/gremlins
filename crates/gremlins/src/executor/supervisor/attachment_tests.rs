use super::*;
use gremlins_magic_bus::{Bus, CorrId, SubscriberRegistration};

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

    fn frame(&self, dispatch: &DispatchEvent<EventKind>) -> Value {
        watch_frame(dispatch, &self.filter).unwrap()
    }

    fn subscribe(
        &self,
        capacity: usize,
    ) -> (
        gremlins_magic_bus::Subscriber<EventKind>,
        gremlins_magic_bus::ReceiverHalf<EventKind>,
    ) {
        let filter = self.filter.clone();
        self.bus
            .subscribe_filtered(
                SubscriberRegistration::lag_tolerant(self.filter.clone(), capacity),
                move |event| watch_accepts(event, &filter),
            )
            .unwrap()
    }

    fn subscribe_lossless(
        &self,
    ) -> (
        gremlins_magic_bus::Subscriber<EventKind>,
        gremlins_magic_bus::ReceiverHalf<EventKind>,
    ) {
        self.bus
            .subscribe(SubscriberRegistration::lossless(self.filter.clone()))
            .unwrap()
    }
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
            let mut request = serde_json::json!({"id": "watch-test"});
            request[key] = invalid.clone();
            assert!(watch_filter(&request).is_err(), "{request}");
        }
    }
    assert!(
        watch_filter(&serde_json::json!({"id": "watch-test", "scope": "conversation"})).is_err()
    );
    assert!(watch_filter(&serde_json::json!({"id": "watch-test", "target": {}})).is_err());
    assert!(
        retired_target_error(&serde_json::json!({"target": {"execution_id": "old"}})).is_some()
    );
}

#[test]
fn watch_rejects_replay_true_and_false() {
    for replay in [true, false] {
        assert_eq!(
            watch_filter(&serde_json::json!({"id": "watch-test", "replay": replay})).unwrap_err(),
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
        fixture.emit(
            &corr,
            EventKind::StreamChunk {
                text: "live".into(),
            },
        );
        let Recv::Event(event) = rx.recv().await else {
            panic!("missing chunk")
        };
        let live = fixture.frame(&event);
        assert_eq!(live["type"], "stream_chunk");
        assert_eq!(live["text"], "live");
        assert!(live.get("sequence").is_none());
        assert_eq!(live.get("stage_type").and_then(Value::as_str), stage_type);
        assert_eq!(live["run_id"], "running-watch");
        assert_eq!(live["stage"], "worker");
        assert_eq!(live["stage_run_id"], "one");
        assert_eq!(live["correlation_turn"], "caller-turn");
        for unrelated in [
            untyped.clone().with_stage("other"),
            untyped.clone().with_stage_run_id("two"),
            untyped.clone().with_run("running-watch:child"),
        ] {
            fixture.emit(
                &unrelated,
                EventKind::StreamChunk {
                    text: "unknown".into(),
                },
            );
            let Recv::Event(event) = rx.recv().await else {
                panic!("missing chunk")
            };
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
    let Recv::Event(event) = rx.recv().await else {
        panic!("missing tool result")
    };
    let frame = fixture.frame(&event);
    assert_eq!(frame["id"], "tool-42");
    assert_eq!(frame["run_id"], "unknown-watch");
    assert_eq!(frame["stage_run_id"], "one");
    assert_eq!(frame["correlation_turn"], "turn");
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
                id: "closed-watch".into(),
                stage: "worker".into(),
                stage_run_id: "one".into(),
                stage_type: "exec".into(),
                active,
            },
        );
        let Recv::Event(event) = rx.recv().await else {
            panic!("missing boundary")
        };
        assert_eq!(event.corr_id().stage_type(), Some("agent"));
        assert_eq!(fixture.frame(&event)["stage_type"], "exec");
        fixture.emit(
            &corr,
            EventKind::StreamChunk {
                text: "unclassified".into(),
            },
        );
        let Recv::Event(event) = rx.recv().await else {
            panic!("missing chunk")
        };
        assert!(fixture.frame(&event).get("stage_type").is_none());
    }
}

#[tokio::test]
async fn watch_boundaries_never_supply_missing_corr_type() {
    let filter = CorrId::new().with_run("metadata-watch");
    let corr = filter.clone().with_stage("worker").with_stage_run_id("one");
    for (run, stage, invocation) in [
        ("metadata-watch", "worker", "one"),
        ("other", "worker", "one"),
        ("metadata-watch", "container", "one"),
        ("metadata-watch", "worker", "other"),
    ] {
        let fixture = WatchFixture::new(filter.clone());
        let (_sub, mut rx) = fixture.subscribe(16);
        fixture.emit(
            &corr,
            EventKind::StageBoundary {
                id: run.into(),
                stage: stage.into(),
                stage_run_id: invocation.into(),
                stage_type: "agent".into(),
                active: true,
            },
        );
        let Recv::Event(event) = rx.recv().await else {
            panic!("missing boundary")
        };
        assert!(event.corr_id().stage_type().is_none());
        // Valid boundaries retain their payload type; mismatched run ids are rejected.
        if run == "metadata-watch" {
            assert_eq!(fixture.frame(&event)["stage_type"], "agent");
        } else {
            assert!(watch_frame(&event, &filter).is_none());
        }
        fixture.emit(
            &corr,
            EventKind::StreamChunk {
                text: "chunk".into(),
            },
        );
        let Recv::Event(event) = rx.recv().await else {
            panic!("missing chunk")
        };
        assert!(fixture.frame(&event).get("stage_type").is_none());
    }
}

#[tokio::test]
async fn stream_watch_first_frame_is_watched_without_replay() {
    let filter = CorrId::new().with_run("live-watch");
    let fixture = WatchFixture::new(filter.clone());
    fixture.emit(
        &filter,
        EventKind::StreamChunk {
            text: "pre-subscription chunk".into(),
        },
    );
    let (_sub, rx) = fixture.subscribe(16);
    fixture.emit(
        &filter,
        EventKind::StreamChunk {
            text: "queued live chunk".into(),
        },
    );
    let (client, server) = tokio::net::UnixStream::pair().unwrap();
    let (server_read, server_write) = server.into_split();
    let task = tokio::spawn(async move {
        let writer = SharedWriter::new(server_write);
        stream_watch(BufReader::new(server_read), &writer, &filter, rx).await;
    });
    let mut reader = BufReader::new(client);
    let watched = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        socket::read_json_line(&mut reader),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    assert_eq!(
        watched,
        serde_json::json!({
            "type": "watched", "id": "live-watch", "scope": "run",
            "stage": null, "stage_run_id": null,
        })
    );
    let chunk = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        socket::read_json_line(&mut reader),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    assert_eq!(chunk["type"], "stream_chunk");
    assert_eq!(chunk["text"], "queued live chunk");
    assert!(chunk.get("sequence").is_none());
    drop(reader);
    tokio::time::timeout(std::time::Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn watch_terminal_identity_and_restart_rules() {
    let fixture = WatchFixture::new(CorrId::new());
    let (_sub, mut rx) = fixture.subscribe_lossless();
    let stage = CorrId::new().with_run("parent").with_stage("build");
    let exact = stage.clone().with_stage_run_id("chosen");
    for (run, payload_run, corr_stage, payload_stage, invocation, payload_invocation, expected) in [
        (
            "parent",
            "parent",
            "build",
            "build",
            "chosen",
            "chosen",
            WatchEffect::InvocationClosed,
        ),
        (
            "parent:child",
            "parent:child",
            "build",
            "build",
            "chosen",
            "chosen",
            WatchEffect::InvocationClosed,
        ),
        (
            "parent:childish",
            "parent:childish",
            "build",
            "build",
            "other",
            "chosen",
            WatchEffect::None,
        ),
        (
            "foreign",
            "foreign",
            "build",
            "build",
            "chosen",
            "chosen",
            WatchEffect::None,
        ),
        (
            "parent",
            "other",
            "build",
            "build",
            "chosen",
            "chosen",
            WatchEffect::None,
        ),
        (
            "parent:child",
            "parent",
            "build",
            "build",
            "chosen",
            "chosen",
            WatchEffect::None,
        ),
        (
            "parent",
            "parent",
            "other",
            "build",
            "chosen",
            "chosen",
            WatchEffect::None,
        ),
        (
            "parent",
            "parent",
            "build",
            "other",
            "chosen",
            "chosen",
            WatchEffect::None,
        ),
        (
            "parent",
            "parent",
            "build",
            "build",
            "other",
            "chosen",
            WatchEffect::None,
        ),
        (
            "parent",
            "parent",
            "build",
            "build",
            "chosen",
            "other",
            WatchEffect::None,
        ),
    ] {
        fixture.emit(
            &CorrId::new()
                .with_run(run)
                .with_stage(corr_stage)
                .with_stage_run_id(invocation),
            EventKind::StageBoundary {
                id: payload_run.into(),
                stage: payload_stage.into(),
                stage_run_id: payload_invocation.into(),
                stage_type: "agent".into(),
                active: false,
            },
        );
        let Recv::Event(dispatch) = rx.recv().await else {
            panic!("missing boundary")
        };
        assert_eq!(watch_effect(&dispatch, &exact), expected);
        assert_eq!(watch_effect(&dispatch, &stage), WatchEffect::None);
    }
    for (corr_run, payload_run, matches) in [
        ("parent", "parent", true),
        ("foreign", "parent", false),
        ("parent", "foreign", false),
        ("parent:child", "parent:child", false),
        ("parent:child", "parent", false),
        ("parent", "parent:child", false),
    ] {
        for kind in [
            EventKind::RunStarted {
                id: payload_run.into(),
                definition: "test".into(),
                stage: "build".into(),
            },
            EventKind::RunStopped {
                id: payload_run.into(),
            },
            EventKind::RunCompleted {
                id: payload_run.into(),
                exit_code: 0,
            },
            EventKind::RunFailed {
                id: payload_run.into(),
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
        }
    }
}
