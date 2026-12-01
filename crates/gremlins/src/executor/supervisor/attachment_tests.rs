use super::*;
use gremlins_magic_bus::{Bus, CorrId, SubscriberRegistration};

struct WatchFixture {
    bus: Bus<EventKind>,
    filter: CorrId,
}

impl WatchFixture {
    fn new(filter: CorrId, history_limit: usize) -> Self {
        Self {
            bus: Bus::with_history_limits(history_limit, history_limit),
            filter,
        }
    }

    fn emit(&self, corr: &CorrId, kind: EventKind) {
        self.bus.emit(DispatchEvent::new(corr.clone(), kind));
    }

    fn frame(&self, dispatch: &DispatchEvent<EventKind>) -> Value {
        watch_frame(dispatch, &self.filter).unwrap()
    }

    fn chunk(&self, corr: &CorrId, text: &str) -> Value {
        self.frame(&DispatchEvent::new(
            corr.clone(),
            EventKind::StreamChunk { text: text.into() },
        ))
    }

    fn subscribe(
        &self,
        capacity: usize,
    ) -> (
        gremlins_magic_bus::Subscriber<EventKind>,
        gremlins_magic_bus::ReceiverHalf<EventKind>,
        gremlins_magic_bus::HistorySnapshot<EventKind>,
    ) {
        self.subscribe_with(SubscriberRegistration::lag_tolerant(
            self.filter.clone(),
            capacity,
        ))
    }

    fn subscribe_lossless(
        &self,
    ) -> (
        gremlins_magic_bus::Subscriber<EventKind>,
        gremlins_magic_bus::ReceiverHalf<EventKind>,
        gremlins_magic_bus::HistorySnapshot<EventKind>,
    ) {
        self.subscribe_with(SubscriberRegistration::lossless(self.filter.clone()))
    }

    fn subscribe_with(
        &self,
        registration: SubscriberRegistration,
    ) -> (
        gremlins_magic_bus::Subscriber<EventKind>,
        gremlins_magic_bus::ReceiverHalf<EventKind>,
        gremlins_magic_bus::HistorySnapshot<EventKind>,
    ) {
        self.bus.subscribe_with_history(registration).unwrap()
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

#[tokio::test]
async fn watch_corr_type_survives_evicted_or_absent_boundary_in_replay_and_live() {
    for stage_type in [
        Some("agent"),
        Some("exec"),
        Some("sequence"),
        Some("parallel"),
        Some("unknown"),
        None,
    ] {
        let filter = CorrId::new().with_run("running-watch");
        let fixture = WatchFixture::new(filter.clone(), 1);
        let untyped = filter
            .clone()
            .with_stage("worker")
            .with_stage_run_id("one")
            .with_turn_token("caller-turn");
        let corr = match stage_type {
            Some(stage_type) => untyped.clone().with_stage_type(stage_type),
            None => untyped.clone(),
        };
        let boundary = |active| {
            DispatchEvent::new(
                corr.clone(),
                EventKind::StageBoundary {
                    id: "running-watch".into(),
                    stage: "worker".into(),
                    stage_run_id: "one".into(),
                    stage_type: stage_type.unwrap_or("unknown").into(),
                    active,
                },
            )
        };
        // Only one case has boundary evidence; all other typed cases have none.
        if stage_type == Some("agent") {
            fixture.bus.emit(boundary(true));
        }
        fixture.emit(
            &corr,
            EventKind::TurnStarted {
                stage_run_id: "one".into(),
            },
        );
        fixture.emit(
            &corr,
            EventKind::StreamChunk {
                text: "retained".into(),
            },
        );
        let (_, mut rx, history) = fixture.subscribe(256);
        assert!(!history.complete);
        assert_eq!(history.events.len(), 1);
        assert!(matches!(
            history.events[0].kind(),
            EventKind::StreamChunk { .. }
        ));
        let cut = history.through_sequence;
        let retained = fixture.frame(&history.events[0]);
        assert_eq!(retained["type"], "stream_chunk");
        assert_eq!(retained["sequence"], cut);
        assert_eq!(
            retained.get("stage_type").and_then(Value::as_str),
            stage_type
        );
        fixture
            .bus
            .emit_async(DispatchEvent::new(
                corr.clone(),
                EventKind::StreamChunk {
                    text: "live".into(),
                },
            ))
            .await;
        let Recv::Event(event) = rx.recv().await else {
            panic!("missing chunk")
        };
        let live = fixture.frame(&event);
        assert_eq!(live["sequence"], cut + 1);
        assert_eq!(live.get("stage_type").and_then(Value::as_str), stage_type);
        assert_eq!(live["stage_run_id"], "one");
        assert_eq!(live["correlation_turn"], "caller-turn");
        // Other stages, invocations, and descendant runs cannot inherit this type.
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
        if stage_type.is_some() {
            fixture.bus.emit(boundary(false));
            let _ = rx.recv().await;
            fixture.emit(
                &untyped,
                EventKind::StreamChunk {
                    text: "after close".into(),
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
async fn watch_truncated_replay_uses_corr_type_without_guessing_agents() {
    for stage_type in ["agent", "exec", "sequence", "parallel", "unknown"] {
        let filter = CorrId::new().with_run("truncated-watch");
        let fixture = WatchFixture::new(filter.clone(), 2);
        let corr = filter
            .clone()
            .with_stage("worker")
            .with_stage_run_id("one")
            .with_turn_token("caller-turn")
            .with_stage_type(stage_type);
        let boundary = |active| {
            DispatchEvent::new(
                corr.clone(),
                EventKind::StageBoundary {
                    id: "truncated-watch".into(),
                    stage: "worker".into(),
                    stage_run_id: "one".into(),
                    stage_type: stage_type.into(),
                    active,
                },
            )
        };
        fixture.bus.emit(boundary(true));
        fixture.emit(
            &corr,
            EventKind::StreamChunk {
                text: "retained".into(),
            },
        );
        fixture.bus.emit(boundary(false));
        let (_, _, history) = fixture.subscribe(256);
        assert!(!history.complete);
        assert_eq!(history.events.len(), 2);
        let chunk = fixture.frame(&history.events[0]);
        assert_eq!(chunk["type"], "stream_chunk");
        assert_eq!(chunk["sequence"], 2);
        assert_eq!(chunk["stage_type"], stage_type);
        assert_eq!(chunk["stage_run_id"], "one");
        assert_eq!(chunk["correlation_turn"], "caller-turn");
        assert_eq!(fixture.frame(&history.events[1])["active"], false);
        // Closing evidence must not classify an untyped later frame.
        let after_close = fixture.chunk(
            &filter.clone().with_stage("worker").with_stage_run_id("one"),
            "after close",
        );
        assert!(after_close.get("stage_type").is_none());
        for unrelated in [
            filter.clone().with_stage("worker").with_stage_run_id("two"),
            CorrId::new()
                .with_run("truncated-watch:child")
                .with_stage("worker")
                .with_stage_run_id("one"),
        ] {
            let frame = fixture.chunk(&unrelated, "unknown");
            assert!(frame.get("stage_type").is_none());
        }
    }
    {
        let corr = CorrId::new()
            .with_run("unknown-watch")
            .with_stage("worker")
            .with_stage_run_id("one")
            .with_turn_token("turn");
        let fixture = WatchFixture::new(corr.clone(), 1);
        let frame = fixture.chunk(&corr, "retained");
        assert_eq!(frame["type"], "stream_chunk");
        assert!(frame.get("stage_type").is_none());
        assert_eq!(frame["stage_run_id"], "one");
        assert_eq!(frame["correlation_turn"], "turn");
        let tool = DispatchEvent::new(
            corr.clone(),
            EventKind::ToolResult {
                id: "tool-42".into(),
                name: "Bash".into(),
                call: "pwd".into(),
                output: "/work".into(),
            },
        );
        let frame = fixture.frame(&tool);
        assert_eq!(frame["id"], "tool-42");
        assert_eq!(frame["run_id"], "unknown-watch");
    }
}

#[test]
fn watch_boundary_payload_type_wins_without_classifying_later_chunks() {
    let filter = CorrId::new().with_run("closed-watch");
    let corr = filter.clone().with_stage("worker").with_stage_run_id("one");
    let fixture = WatchFixture::new(filter.clone(), 4);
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
    }
    let (_, _, history) = fixture.subscribe_lossless();
    for dispatch in &history.events {
        assert_eq!(dispatch.corr_id().stage_type(), Some("agent"));
        assert_eq!(fixture.frame(dispatch)["stage_type"], "exec");
    }
    let frame = fixture.chunk(&corr, "late");
    assert!(frame.get("stage_type").is_none());
}

#[test]
fn watch_boundaries_never_supply_missing_corr_type() {
    let filter = CorrId::new().with_run("metadata-watch");
    let corr = filter.clone().with_stage("worker").with_stage_run_id("one");
    for (run, stage, invocation) in [
        ("metadata-watch", "worker", "one"),
        ("other", "worker", "one"),
        ("metadata-watch", "container", "one"),
        ("metadata-watch", "worker", "other"),
    ] {
        let fixture = WatchFixture::new(filter.clone(), 1);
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
        fixture.emit(
            &corr,
            EventKind::StreamChunk {
                text: "chunk".into(),
            },
        );
        let (_, _, history) = fixture.subscribe(16);
        assert!(fixture
            .frame(&history.events[0])
            .get("stage_type")
            .is_none());
        let frame = fixture.chunk(&corr, "unclassified");
        assert!(frame.get("stage_type").is_none());
    }
}

#[test]
fn watch_terminal_identity_and_restart_rules() {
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
        let dispatch = DispatchEvent::new(
            CorrId::new()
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
            let dispatch = DispatchEvent::new(CorrId::new().with_run(corr_run), kind);
            for filter in [&exact, &stage] {
                assert_eq!(watch_effect(&dispatch, filter), expected);
            }
        }
    }
}
