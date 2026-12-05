use gremlins_magic_bus::{Bus, CorrId, DispatchEvent, ParseCorrIdError, SubscriberRegistration};

#[test]
fn daemon_round_trips_opaque_values() {
    for value in [
        "daemon",
        "daemon.child",
        "daemon:child",
        r"daemon\child",
        "守护进程",
    ] {
        let id = CorrId::new().with_daemon(value);
        assert_eq!(id.daemon(), Some(value));
        assert_eq!(id.to_string().parse::<CorrId>(), Ok(id));
    }
    assert_eq!(CorrId::new().with_daemon("worker").to_string(), "d:worker");
    assert_eq!(CorrId::new().daemon(), None);
    assert_eq!(
        CorrId::new().with_daemon("old").with_daemon("new").daemon(),
        Some("new")
    );
}

#[test]
fn daemon_parser_validation() {
    for (input, error) in [
        ("d:", ParseCorrIdError::EmptyValue),
        ("d", ParseCorrIdError::MissingColon),
        ("d:worker:", ParseCorrIdError::TrailingDelimiter),
        (r"d:bad\escape", ParseCorrIdError::InvalidEscape),
        ("d:one:d:two", ParseCorrIdError::DuplicateTag),
    ] {
        assert_eq!(CorrId::try_parse(input), Err(error), "{input}");
    }
    for segment in [
        "r:run",
        "s:stage",
        "k:task",
        "l:launch",
        "t:1",
        "c:tool",
        "a:1",
        "x:invocation",
        "q:token",
        "y:type",
    ] {
        for input in [format!("d:worker:{segment}"), format!("{segment}:d:worker")] {
            assert_eq!(
                CorrId::try_parse(&input),
                Err(ParseCorrIdError::MixedDaemonRoot),
                "{input}"
            );
        }
    }
}

#[test]
fn builders_reject_every_mixed_segment_in_both_orders() {
    let builders: [fn(CorrId) -> CorrId; 10] = [
        |id| id.with_run("run"),
        |id| id.with_stage("stage"),
        |id| id.with_task("task"),
        |id| id.with_launch("launch"),
        |id| id.with_turn(1),
        |id| id.with_tool("tool"),
        |id| id.with_attempt(1),
        |id| id.with_stage_run_id("invocation"),
        |id| id.with_turn_token("token"),
        |id| id.with_stage_type("type"),
    ];
    for build in builders {
        assert!(std::panic::catch_unwind(|| build(CorrId::new().with_daemon("worker"))).is_err());
        assert!(std::panic::catch_unwind(|| build(CorrId::new()).with_daemon("worker")).is_err());
    }
    assert!(std::panic::catch_unwind(|| CorrId::new().with_daemon("")).is_err());
}

#[test]
fn daemon_prefix_is_exact_and_isolated_from_lifecycle() {
    let daemon = CorrId::new().with_daemon("worker");
    assert!(daemon.matches_prefix(&CorrId::new()));
    assert!(daemon.matches_prefix(&daemon));
    for other in [
        CorrId::new(),
        CorrId::new().with_daemon("worker.child"),
        CorrId::new().with_daemon("worker:child"),
        CorrId::new().with_daemon("workers"),
        CorrId::new().with_run("worker"),
        CorrId::new().with_stage("worker"),
    ] {
        assert!(!other.matches_prefix(&daemon));
        assert!(!daemon.matches_prefix(&other) || other == CorrId::new());
    }
}

#[test]
fn bus_routes_only_exact_daemon_and_wildcard_subscriptions() {
    let bus = Bus::new();
    let daemon = CorrId::new().with_daemon("worker");
    let (_exact, mut exact) = bus
        .subscribe(SubscriberRegistration::lossless(daemon.clone()))
        .unwrap();
    let (_all, mut all) = bus
        .subscribe(SubscriberRegistration::lossless(CorrId::new()))
        .unwrap();
    let (_run, mut run) = bus
        .subscribe(SubscriberRegistration::lossless(
            CorrId::new().with_run("worker"),
        ))
        .unwrap();
    for (id, payload) in [
        (daemon, 1),
        (CorrId::new().with_daemon("worker.child"), 2),
        (CorrId::new().with_run("worker"), 3),
    ] {
        bus.emit(DispatchEvent::new(id, payload));
    }
    assert_eq!(*exact.try_recv().unwrap().kind(), 1);
    assert!(exact.try_recv().is_err());
    for payload in 1..=3 {
        assert_eq!(*all.try_recv().unwrap().kind(), payload);
    }
    assert_eq!(*run.try_recv().unwrap().kind(), 3);
    assert!(run.try_recv().is_err());
}
