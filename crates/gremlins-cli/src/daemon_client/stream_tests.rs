use super::*;

use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tokio::time::timeout;

fn connection() -> (mpsc::Sender<Value>, Opened, tokio::task::AbortHandle) {
    let (tx, rx) = mpsc::channel(1024);
    let task = tokio::spawn(std::future::pending());
    let abort = task.abort_handle();
    (tx, (rx, task), abort)
}

fn reconnecting(
    initial: Opened,
    reopened: Opened,
    error: &'static str,
) -> (WatchStream, mpsc::Receiver<Value>, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let mut reopened = Some(reopened);
    let (watch, rx) = spawn("run".into(), initial, move || {
        count.fetch_add(1, Ordering::SeqCst);
        let opened = reopened.take();
        async move { opened.ok_or_else(|| error.into()) }
    });
    (watch, rx, calls)
}

fn frame(text: u64) -> Value {
    record(
        "r:run",
        json!({"type":"log_line", "level":"info", "line":text.to_string()}),
    )
}

async fn next(rx: &mut mpsc::Receiver<Value>) -> Value {
    timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap()
}

async fn notices(rx: &mut mpsc::Receiver<Value>, id: &str) {
    assert_eq!(
        next(rx).await,
        json!({
            "type":"reconnecting", "id":id,
            "message":"watch transport disconnected; retrying: reader closed before recovery"
        })
    );
    assert_eq!(
        next(rx).await,
        json!({
            "type":"reconnected", "id":id,
            "message":"watch reconnected; live events during the outage were not shown"
        })
    );
}

async fn assert_closed(rx: &mut mpsc::Receiver<Value>) {
    assert!(timeout(Duration::from_secs(1), rx.recv())
        .await
        .unwrap()
        .is_none());
}

async fn settle() {
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn outbox_held_notices_prevent_overtaking_even_with_channel_capacity() {
    let (tx, mut rx) = mpsc::channel(4);
    let mut outbox = Outbox::new(tx, "run".into());
    outbox.push_notice("reconnected", "ready");
    outbox.enqueue_or_hold(frame(1), false).unwrap();
    outbox.enqueue_or_hold(frame(2), false).unwrap();
    let terminal = record("r:run", json!({"type":"ended", "reason":"done"}));
    outbox.enqueue_or_hold(terminal.clone(), true).unwrap();

    assert!(rx.try_recv().is_err());
    assert_eq!(
        outbox.pop_for_send(),
        Some(json!({"type":"reconnected", "id":"run", "message":"ready"}))
    );
    assert_eq!(
        outbox.pop_for_send(),
        Some(json!({"type":"lagged", "id":"run",
            "message":"watch output overflow: frames were dropped"}))
    );
    assert_eq!(outbox.pop_for_send(), Some(terminal));
    assert!(outbox.is_empty());
    assert_eq!(outbox.pop_for_send(), None);
}

#[tokio::test]
async fn outbox_lag_dedup_resets_when_notice_is_sent() {
    let (tx, mut rx) = mpsc::channel(1);
    let mut outbox = Outbox::new(tx, "run".into());
    outbox.enqueue_or_hold(frame(1), false).unwrap();
    assert_eq!(rx.try_recv().unwrap(), frame(1));
    outbox.enqueue_or_hold(frame(2), false).unwrap();
    outbox.enqueue_or_hold(frame(3), false).unwrap();
    outbox.enqueue_or_hold(frame(4), false).unwrap();
    assert_eq!(outbox.pop_for_send().unwrap()["type"], "lagged");
    assert!(outbox.is_empty());
    outbox.enqueue_or_hold(frame(5), false).unwrap();
    assert_eq!(outbox.pop_for_send().unwrap()["type"], "lagged");
    assert!(outbox.is_empty());
}

#[tokio::test]
async fn repeated_frames_across_reconnect_without_dedup() {
    let (tx, initial, _) = connection();
    let (reconnect_tx, reopened, _) = connection();
    let (mut watch, mut rx, calls) = reconnecting(initial, reopened, "unexpected extra reconnect");
    tx.send(frame(1)).await.unwrap();
    tx.send(frame(2)).await.unwrap();
    assert_eq!(next(&mut rx).await, frame(1));
    assert_eq!(next(&mut rx).await, frame(2));
    drop(tx);
    for value in [1, 2, 3, 3, 100] {
        reconnect_tx.send(frame(value)).await.unwrap();
    }
    let idless_log = json!({"type":"log", "text":"same"});
    reconnect_tx.send(idless_log.clone()).await.unwrap();
    reconnect_tx.send(idless_log.clone()).await.unwrap();
    notices(&mut rx, "run").await;
    for value in [1, 2, 3, 3, 100] {
        assert_eq!(next(&mut rx).await, frame(value));
    }
    assert_eq!(next(&mut rx).await, idless_log);
    assert_eq!(next(&mut rx).await, idless_log);
    settle().await;
    assert!(rx.try_recv().is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    watch.cancel().await;
}

#[tokio::test]
async fn overflow_is_nonblocking_and_reports_lag_without_another_frame() {
    let (tx, initial, _) = connection();
    let (mut watch, mut rx) = spawn("run".into(), initial, || async { Err("offline".into()) });
    for value in 1..=CAPACITY as u64 + 1 {
        tx.send(frame(value)).await.unwrap();
    }
    settle().await;
    // Keep lag pending across a second burst; input must not accumulate.
    for value in 1000..2000 {
        tx.send(frame(value)).await.unwrap();
    }
    settle().await;
    // All input was consumed despite a completely full outgoing queue.
    assert_eq!(tx.capacity(), 1024);
    for value in 1..=256 {
        assert_eq!(next(&mut rx).await, frame(value));
    }
    let gap = next(&mut rx).await;
    assert_eq!(gap["type"], "lagged");
    assert!(gap["message"].as_str().unwrap().contains("overflow"));
    settle().await;
    assert!(rx.try_recv().is_err());
    tx.send(frame(257)).await.unwrap();
    assert_eq!(next(&mut rx).await, frame(257));
    watch.cancel().await;
}

#[tokio::test]
async fn empty_reopens_do_not_repeat_outage_warning_before_fresh_frames() {
    let (tx, initial, _) = connection();
    let (empty_tx, empty, _) = connection();
    let (again_tx, again, _) = connection();
    let (live_tx, live, _) = connection();
    let (fresh_tx, fresh, _) = connection();
    drop(empty_tx);
    drop(again_tx);
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let mut connections = std::collections::VecDeque::from([empty, again, live, fresh]);
    let (mut watch, mut rx) = spawn("run".into(), initial, move || {
        count.fetch_add(1, Ordering::SeqCst);
        let opened = connections.pop_front();
        async move { opened.ok_or_else(|| "unexpected reconnect".into()) }
    });
    tx.send(frame(1)).await.unwrap();
    assert_eq!(next(&mut rx).await, frame(1));
    drop(tx);
    live_tx.send(frame(2)).await.unwrap();
    notices(&mut rx, "run").await;
    for _ in 0..2 {
        assert_eq!(
            next(&mut rx).await,
            json!({
                "type":"reconnected", "id":"run",
                "message":"watch reconnected; live events during the outage were not shown"
            })
        );
    }
    assert_eq!(next(&mut rx).await, frame(2));
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    settle().await;
    assert!(matches!(
        rx.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    drop(live_tx);
    fresh_tx.send(frame(3)).await.unwrap();
    notices(&mut rx, "run").await;
    assert_eq!(next(&mut rx).await, frame(3));
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    watch.cancel().await;
}

#[tokio::test]
async fn failed_opener_then_success_reports_one_outage_before_reconnected() {
    let (tx, initial, _) = connection();
    let (live_tx, live, _) = connection();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let mut live = Some(live);
    let (mut watch, mut rx) = spawn("run".into(), initial, move || {
        let n = count.fetch_add(1, Ordering::SeqCst);
        let result = if n == 0 {
            Err("fake offline".into())
        } else {
            live.take().ok_or_else(|| "unexpected reconnect".into())
        };
        async move { result }
    });
    tx.send(frame(1)).await.unwrap();
    assert_eq!(next(&mut rx).await, frame(1));
    drop(tx);
    live_tx.send(frame(2)).await.unwrap();
    assert_eq!(next(&mut rx).await["type"], "reconnecting");
    assert_eq!(next(&mut rx).await["type"], "reconnected");
    assert_eq!(next(&mut rx).await, frame(2));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    settle().await;
    assert!(matches!(
        rx.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    watch.cancel().await;
}

#[tokio::test]
async fn initial_connection_has_no_reconnected_notice() {
    let (tx, initial, _) = connection();
    let (mut watch, mut rx) = spawn("run".into(), initial, || async {
        panic!("initial connection must not reopen")
    });
    settle().await;
    assert!(matches!(
        rx.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    tx.send(frame(1)).await.unwrap();
    assert_eq!(next(&mut rx).await, frame(1));
    settle().await;
    assert!(matches!(
        rx.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    watch.cancel().await;
}

#[tokio::test]
async fn reopening_preserves_notice_order_after_queued_output() {
    let (tx, initial, _) = connection();
    let (live_tx, live, _) = connection();
    let (mut watch, mut rx, _) = reconnecting(initial, live, "unexpected reconnect");
    for value in 0..=CAPACITY as u64 {
        tx.send(frame(value)).await.unwrap();
    }
    settle().await;
    drop(tx);
    settle().await;
    let terminal = record("r:run", json!({"type":"ended", "reason":"done"}));
    live_tx.send(terminal.clone()).await.unwrap();
    for value in 0..CAPACITY as u64 {
        assert_eq!(next(&mut rx).await, frame(value));
    }
    assert_eq!(next(&mut rx).await["type"], "lagged");
    notices(&mut rx, "run").await;
    assert_eq!(next(&mut rx).await, terminal);
    assert_closed(&mut rx).await;
    watch.cancel().await;
}

#[tokio::test]
async fn blocked_receiver_pauses_flapping_reopens_and_remains_cancellable() {
    let (tx, initial, _) = connection();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let (mut watch, _rx) = spawn("run".into(), initial, move || {
        count.fetch_add(1, Ordering::SeqCst);
        let (sender, opened, _) = connection();
        drop(sender);
        async move { Ok(opened) }
    });
    for value in 0..CAPACITY as u64 {
        tx.send(frame(value)).await.unwrap();
    }
    settle().await;
    drop(tx);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    timeout(Duration::from_secs(1), watch.cancel())
        .await
        .unwrap();
}

#[tokio::test]
async fn losses_after_reopen_have_a_new_lag_notice() {
    let (tx, initial, _) = connection();
    let (live_tx, live, _) = connection();
    let (mut watch, mut rx, _) = reconnecting(initial, live, "unexpected reconnect");
    for value in 0..=CAPACITY as u64 {
        tx.send(frame(value)).await.unwrap();
    }
    settle().await;
    drop(tx);
    for value in 0..CAPACITY as u64 {
        assert_eq!(next(&mut rx).await, frame(value));
    }
    assert_eq!(next(&mut rx).await["type"], "lagged");
    notices(&mut rx, "run").await;
    // A new overflow must be reported after the reconnect, independently
    // of the pre-outage loss notice.
    for value in 0..=CAPACITY as u64 {
        live_tx.send(frame(value)).await.unwrap();
    }
    settle().await;
    let mut delivered = 0;
    loop {
        let value = next(&mut rx).await;
        if value["type"] == "lagged" {
            break;
        }
        assert_eq!(value, frame(delivered));
        delivered += 1;
    }
    assert!(delivered <= CAPACITY as u64);
    watch.cancel().await;
}

#[tokio::test]
async fn terminal_retained_on_overflow_follows_lag_and_stops() {
    let (tx, initial, abort) = connection();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let (mut watch, mut rx) = spawn("run".into(), initial, move || {
        count.fetch_add(1, Ordering::SeqCst);
        async { Err("unexpected reconnect".into()) }
    });
    tx.send(frame(1)).await.unwrap();
    assert_eq!(next(&mut rx).await, frame(1));
    tx.send(frame(2)).await.unwrap();
    assert_eq!(next(&mut rx).await, frame(2));
    for value in 3..=CAPACITY as u64 + 2 {
        tx.send(frame(value)).await.unwrap();
    }
    let terminal = record("r:run", json!({"type":"ended", "reason":"done"}));
    tx.send(terminal.clone()).await.unwrap();
    settle().await;
    for value in 3..=CAPACITY as u64 + 2 {
        assert_eq!(next(&mut rx).await, frame(value));
    }
    assert_eq!(next(&mut rx).await["type"], "lagged");
    assert_eq!(next(&mut rx).await, terminal);
    assert_closed(&mut rx).await;
    settle().await;
    assert!(abort.is_finished());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    watch.cancel().await;
}

#[tokio::test]
async fn general_opener_honors_terminal_predicate_and_closes_without_extra_open() {
    let scope = "custom";
    let (tx, initial, initial_abort) = connection();
    let (reconnect_tx, reopened, reconnect_abort) = connection();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let mut reopened = Some(reopened);
    let (mut watch, mut rx) = spawn_with_terminal(
        scope.into(),
        initial,
        move || {
            count.fetch_add(1, Ordering::SeqCst);
            let opened = reopened.take();
            async move { opened.ok_or_else(|| "unexpected reopen".into()) }
        },
        move |frame| frame["type"] == "complete" && frame["scope"] == scope,
    );
    tx.send(frame(1)).await.unwrap();
    assert_eq!(next(&mut rx).await, frame(1));
    drop(tx);
    reconnect_tx.send(frame(1)).await.unwrap();
    reconnect_tx.send(frame(2)).await.unwrap();
    let foreign = json!({"type":"complete", "scope":"other"});
    reconnect_tx.send(foreign.clone()).await.unwrap();
    let terminal = json!({"type":"complete", "scope":scope});
    reconnect_tx.send(terminal.clone()).await.unwrap();
    notices(&mut rx, "custom").await;
    assert_eq!(next(&mut rx).await, frame(1));
    assert_eq!(next(&mut rx).await, frame(2));
    assert_eq!(next(&mut rx).await, foreign);
    assert_eq!(next(&mut rx).await, terminal);
    assert_closed(&mut rx).await;
    watch.cancel().await;
    assert!(initial_abort.is_finished());
    assert!(reconnect_abort.is_finished());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn watch_selector_constructs_only_run_stage_and_invocation() {
    for (stage, invocation, expected) in [
        (None, None, "r:run"),
        (Some("stage"), None, "r:run:s:stage"),
        (None, Some("invocation"), "r:run:x:invocation"),
        (
            Some("stage"),
            Some("invocation"),
            "r:run:s:stage:x:invocation",
        ),
    ] {
        let corr = watch_selector(String::from("run"), stage, invocation);
        assert_eq!(corr.to_string(), expected);
        assert_eq!(
            watch_request(corr).unwrap(),
            json!({"op":"watch", "corr":expected})
        );
    }
    let corr = watch_selector("run:escaped", Some("stage:escaped"), Some("inv:escaped"));
    let parsed = CorrId::from_str(&corr.to_string()).unwrap();
    assert_eq!(parsed.run(), Some("run:escaped"));
    assert_eq!(parsed.stage(), Some("stage:escaped"));
    assert_eq!(parsed.stage_run_id(), Some("inv:escaped"));
    assert!(parsed.task().is_none());
    assert!(parsed.tool().is_none());
    assert!(parsed.turn_token().is_none());
    assert!(parsed.stage_type().is_none());
}

#[test]
fn request_corr_parses_strings_without_requiring_watch_scope() {
    for selector in [
        "",
        "r:run",
        "s:stage",
        "x:invocation",
        "r:run:s:stage:x:invocation",
    ] {
        let request = json!({"op":"watch", "corr":selector, "extra":true});
        assert_eq!(
            request_corr(&request).unwrap().to_string(),
            CorrId::from_str(selector).unwrap().to_string()
        );
    }
    for request in [
        Value::Null,
        json!([]),
        json!("r:run"),
        json!({}),
        json!({"op":"watch", "id":"run"}),
        json!({"corr":null}),
        json!({"corr":42}),
        json!({"corr":false}),
        json!({"corr":[]}),
        json!({"corr":{"r":"run"}}),
        json!({"corr":"not-a-corr"}),
        json!({"corr":"r:"}),
        json!({"corr":"r:run:x:"}),
    ] {
        assert!(request_corr(&request).is_none(), "{request}");
    }
}

#[test]
fn watch_request_preserves_selectors() {
    for selector in ["", "s:stage", "x:invocation"] {
        assert!(watch_request(CorrId::from_str(selector).unwrap()).is_err());
    }
    for selector in [
        "r:run",
        "r:run:s:stage",
        "r:run:x:invocation",
        "r:run:s:stage:x:invocation",
    ] {
        let request = watch_request(CorrId::from_str(selector).unwrap()).unwrap();
        assert_eq!(request, json!({"op":"watch", "corr":selector}));
    }
    let corr = CorrId::new()
        .with_run("run")
        .with_stage("stage:escaped")
        .with_task("task.child")
        .with_turn(3)
        .with_tool("tool")
        .with_attempt(2)
        .with_stage_run_id("invocation")
        .with_turn_token("token")
        .with_stage_type("agent");
    let expected = corr.to_string();
    assert_eq!(
        watch_request(corr).unwrap(),
        json!({"op":"watch", "corr":expected})
    );
}

fn record(corr: &str, event: Value) -> Value {
    let frame = json!({"ts":1, "seq":1, "corr_id":corr, "event":event});
    gremlins::log_record::LogRecord::from_value(&frame).unwrap();
    frame
}

#[test]
fn subscription_terminal_matches_run_and_scope() {
    let run = watch_request(CorrId::new().with_run("A")).unwrap();
    let stage = watch_request(CorrId::new().with_run("A").with_stage("s")).unwrap();
    let exact = watch_request(
        CorrId::new()
            .with_run("A")
            .with_stage("s")
            .with_stage_run_id("inv"),
    )
    .unwrap();
    let invocation = watch_request(CorrId::new().with_run("A").with_stage_run_id("inv")).unwrap();
    let boundary = record(
        "r:A:s:s:x:inv:y:agent",
        json!({"type":"stage_boundary",
        "stage":"s", "stage_run_id":"inv", "stage_type":"agent", "active":false}),
    );
    assert!(!subscription_terminal(&run, &boundary));
    assert!(!subscription_terminal(&stage, &boundary));
    assert!(subscription_terminal(&exact, &boundary));
    assert!(subscription_terminal(&invocation, &boundary));
    for (key, value) in [
        ("stage", json!("other")),
        ("stage_run_id", json!("other")),
        ("active", json!(true)),
    ] {
        let mut foreign = boundary.clone();
        foreign["event"][key] = value;
        assert!(!subscription_terminal(&exact, &foreign));
    }
    for corr in [
        "r:B:s:s:x:inv:y:agent",
        "r:A:s:other:x:inv:y:agent",
        "r:A:s:s:x:sibling:y:agent",
    ] {
        let mut foreign = boundary.clone();
        foreign["corr_id"] = json!(corr);
        assert!(!subscription_terminal(&exact, &foreign));
    }
    for kind in ["run_completed", "run_failed", "run_stopped", "run_removed"] {
        for request in [&run, &stage, &exact, &invocation] {
            let event = json!({"type":kind, "exit_code":0});
            assert!(subscription_terminal(
                request,
                &record("r:A", event.clone())
            ));
            assert!(!subscription_terminal(request, &record("r:B", event)));
            assert!(!subscription_terminal(
                request,
                &json!({"type":kind, "run_id":"A"})
            ));
        }
    }
    let ended = json!({"type":"ended", "reason":"done"});
    assert!(subscription_terminal(&exact, &record("r:A", ended.clone())));
    assert!(!subscription_terminal(
        &exact,
        &record("r:B", ended.clone())
    ));
    assert!(!subscription_terminal(&run, &record("r:A:q:t1", ended)));
}

#[test]
fn invocation_terminal_matches_stage_subtrees_and_exact_invocations() {
    for (selector, identity, stage, invocation, expected) in [
        (
            "r:RUN:s:inspect:x:inv",
            "r:RUN:s:inspect:x:inv",
            "inspect",
            "inv",
            true,
        ),
        (
            "r:RUN:s:inspect:x:inv",
            "r:RUN:s:inspect.plan:x:inv",
            "inspect.plan",
            "inv",
            true,
        ),
        (
            "r:RUN:s:inspect:x:inv",
            "r:RUN:s:inspector:x:inv",
            "inspector",
            "inv",
            false,
        ),
        (
            "r:RUN:s:inspect.plan:x:inv",
            "r:RUN:s:inspect.plan:x:inv",
            "inspect.plan",
            "inv",
            true,
        ),
        (
            "r:RUN:s:inspect.plan:x:inv",
            "r:RUN:s:inspect:x:inv",
            "inspect",
            "inv",
            false,
        ),
        (
            "r:RUN:s:inspect.plan:x:inv",
            "r:RUN:s:inspect.planner:x:inv",
            "inspect.planner",
            "inv",
            false,
        ),
        (
            "r:RUN:s:inspect:x:inv",
            "r:RUN:s:inspect.plan:x:inv.child",
            "inspect.plan",
            "inv.child",
            false,
        ),
        (
            "r:RUN:s:inspect:x:inv",
            "r:RUN:s:inspect.plan:x:inv",
            "inspector",
            "inv",
            false,
        ),
        (
            "r:RUN:s:inspect:x:inv",
            "r:RUN.child:s:inspect.plan:x:inv",
            "inspect.plan",
            "inv",
            false,
        ),
        (
            "r:RUN:s:inspect:k:review:x:inv",
            "r:RUN:s:inspect.plan:k:review.fix:x:inv",
            "inspect.plan",
            "inv",
            true,
        ),
        (
            "r:RUN:s:inspect:k:review:x:inv",
            "r:RUN:s:inspect.plan:k:reviewer:x:inv",
            "inspect.plan",
            "inv",
            false,
        ),
    ] {
        let request = watch_request(CorrId::from_str(selector).unwrap()).unwrap();
        let boundary = record(
            identity,
            json!({"type":"stage_boundary", "stage":stage,
            "stage_run_id":invocation, "stage_type":"agent", "active":false}),
        );
        assert_eq!(
            subscription_terminal(&request, &boundary),
            expected,
            "{selector} {identity}"
        );
    }
}

#[test]
fn descendant_run_completion_does_not_end_parent_subtree_watch() {
    for selector in ["r:RUN", "r:RUN:s:inspect", "r:RUN:s:inspect:x:inv"] {
        let request = watch_request(CorrId::from_str(selector).unwrap()).unwrap();
        for kind in ["run_completed", "run_failed", "run_stopped", "run_removed"] {
            for run in ["RUN.child", "RUN.child.grand", "RUNner"] {
                assert!(
                    !subscription_terminal(
                        &request,
                        &record(&format!("r:{run}"), json!({"type":kind, "exit_code":0}))
                    ),
                    "{selector} {run} {kind}"
                );
            }
            assert!(subscription_terminal(
                &request,
                &record("r:RUN", json!({"type":kind, "exit_code":0}))
            ));
        }
    }
}

#[test]
fn malformed_request_corr_never_terminates() {
    let terminal = record("r:A", json!({"type":"run_completed", "exit_code":0}));
    let boundary = record(
        "r:A:s:s:x:inv",
        json!({"type":"stage_boundary", "stage":"s", "stage_run_id":"inv",
            "stage_type":"agent", "active":false}),
    );
    for request in [
        json!({"op":"watch"}),
        json!({"op":"watch", "scope":"run", "id":"A", "stage_run_id":"inv"}),
        json!({"op":"watch", "corr":null}),
        json!({"op":"watch", "corr":42}),
        json!({"op":"watch", "corr":"r:"}),
        json!({"op":"watch", "corr":"not-a-corr"}),
        json!({"op":"watch", "corr":"r:A:x:"}),
        json!({"op":"watch", "corr":""}),
        json!({"op":"watch", "corr":"x:inv"}),
    ] {
        assert!(!subscription_terminal(&request, &terminal), "{request}");
        assert!(!subscription_terminal(&request, &boundary), "{request}");
    }
}

#[tokio::test]
async fn invocation_stream_ends_only_on_its_runs_completion() {
    let request = watch_request(CorrId::new().with_run("A").with_stage_run_id("inv")).unwrap();
    let (tx, initial, _) = connection();
    let (mut watch, mut rx) = spawn_with_terminal(
        "A".into(),
        initial,
        || async { Err("unexpected reconnect".into()) },
        move |frame| subscription_terminal(&request, frame),
    );
    let foreign = record("r:B", json!({"type":"run_completed", "exit_code":0}));
    tx.send(foreign.clone()).await.unwrap();
    assert_eq!(next(&mut rx).await, foreign);
    let terminal = record("r:A", json!({"type":"run_completed", "exit_code":0}));
    tx.send(terminal.clone()).await.unwrap();
    assert_eq!(next(&mut rx).await, terminal);
    assert_closed(&mut rx).await;
    watch.cancel().await;
}
