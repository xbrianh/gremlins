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

fn frame(sequence: u64) -> Value {
    json!({"type":"log", "id":"run", "sequence":sequence, "text":"same"})
}

async fn next(rx: &mut mpsc::Receiver<Value>) -> Value {
    timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap()
}

async fn settle() {
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn replay_dedups_sequences_not_content_and_does_not_resend() {
    let (tx, initial, _) = connection();
    let (replay_tx, replay, _) = connection();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let mut replay = Some(replay);
    let (mut watch, mut rx) = spawn("run".into(), initial, move || {
        count.fetch_add(1, Ordering::SeqCst);
        let opened = replay.take();
        async move { opened.ok_or_else(|| "unexpected extra reconnect".into()) }
    });
    tx.send(frame(1)).await.unwrap();
    tx.send(frame(2)).await.unwrap();
    assert_eq!(next(&mut rx).await, frame(1));
    assert_eq!(next(&mut rx).await, frame(2));
    drop(tx);
    for seq in [1, 2, 3, 3, 4] {
        replay_tx.send(frame(seq)).await.unwrap();
    }
    let unsequenced = json!({"type":"log", "text":"same"});
    replay_tx.send(unsequenced.clone()).await.unwrap();
    replay_tx.send(unsequenced.clone()).await.unwrap();
    assert_eq!(next(&mut rx).await, frame(3));
    assert_eq!(next(&mut rx).await, frame(4));
    assert_eq!(next(&mut rx).await, unsequenced);
    assert_eq!(next(&mut rx).await, unsequenced);
    settle().await;
    assert!(rx.try_recv().is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    watch.cancel().await;
}

#[tokio::test]
async fn daemon_history_gap_is_reported_once_across_replay() {
    let (tx, initial, _) = connection();
    let (replay_tx, replay, _) = connection();
    let mut replay = Some(replay);
    let (mut watch, mut rx) = spawn("run".into(), initial, move || {
        let opened = replay.take();
        async move { opened.ok_or_else(|| "unexpected reconnect".into()) }
    });
    let gap = json!({"type":"history_gap", "id":"run",
        "reason":"history_incomplete", "through_sequence":10,
        "evicted_through_sequence":5});
    tx.send(gap.clone()).await.unwrap();
    tx.send(frame(6)).await.unwrap();
    assert_eq!(next(&mut rx).await, gap);
    assert_eq!(next(&mut rx).await, frame(6));
    drop(tx);
    replay_tx.send(gap.clone()).await.unwrap();
    replay_tx.send(frame(6)).await.unwrap();
    replay_tx.send(frame(10)).await.unwrap();
    assert_eq!(next(&mut rx).await, frame(10));
    // A different retained-history cut is a new gap, not a duplicate.
    let mut new_gap = gap;
    new_gap["evicted_through_sequence"] = json!(8);
    replay_tx.send(new_gap.clone()).await.unwrap();
    assert_eq!(next(&mut rx).await, new_gap);
    settle().await;
    assert!(rx.try_recv().is_err());
    watch.cancel().await;
}

#[tokio::test]
async fn daemon_history_gap_survives_a_full_output_queue_once() {
    let (tx, initial, _) = connection();
    let (mut watch, mut rx) = spawn("run".into(), initial, || async { Err("offline".into()) });
    for seq in 1..=CAPACITY as u64 {
        tx.send(frame(seq)).await.unwrap();
    }
    let gap = json!({"type":"history_gap", "id":"run",
        "reason":"history_incomplete", "through_sequence":1000,
        "evicted_through_sequence":500});
    tx.send(gap.clone()).await.unwrap();
    tx.send(gap.clone()).await.unwrap();
    settle().await;
    assert_eq!(tx.capacity(), 1024);
    for seq in 1..=CAPACITY as u64 {
        assert_eq!(next(&mut rx).await, frame(seq));
    }
    assert_eq!(next(&mut rx).await, gap);
    settle().await;
    assert!(rx.try_recv().is_err());
    watch.cancel().await;
}

#[tokio::test]
async fn global_sequence_skips_in_filtered_watch_are_not_history_gaps() {
    let (tx, initial, _) = connection();
    let (mut watch, mut rx) = spawn("run".into(), initial, || async {
        Err("unexpected reconnect".into())
    });
    for seq in [2, 10, 100] {
        tx.send(frame(seq)).await.unwrap();
        assert_eq!(next(&mut rx).await, frame(seq));
    }
    settle().await;
    assert!(rx.try_recv().is_err());
    watch.cancel().await;
}

#[tokio::test]
async fn overflow_is_nonblocking_and_reports_lag_without_another_frame() {
    let (tx, initial, _) = connection();
    let (mut watch, mut rx) = spawn("run".into(), initial, || async { Err("offline".into()) });
    for seq in 1..=300 {
        tx.send(frame(seq)).await.unwrap();
    }
    settle().await;
    // All input was consumed despite a completely full outgoing queue.
    assert_eq!(tx.capacity(), 1024);
    for seq in 1..=256 {
        assert_eq!(next(&mut rx).await, frame(seq));
    }
    let gap = next(&mut rx).await;
    assert_eq!(gap["type"], "lagged");
    assert!(gap["message"].as_str().unwrap().contains("overflow"));
    settle().await;
    assert!(rx.try_recv().is_err());
    // Dropped frames did not advance the cursor.
    tx.send(frame(257)).await.unwrap();
    assert_eq!(next(&mut rx).await, frame(257));
    watch.cancel().await;
}

#[tokio::test]
async fn cancel_and_drop_abort_owned_reader() {
    let (_tx, initial, abort) = connection();
    let (mut watch, mut rx) = spawn("run".into(), initial, || async { Err("offline".into()) });
    watch.cancel().await;
    assert!(
        abort.is_finished(),
        "cancel must join even an unpolled reader"
    );
    watch.cancel().await;
    assert!(abort.is_finished());
    assert!(rx.recv().await.is_none());

    let (_tx, initial, abort) = connection();
    let (watch, mut rx) = spawn("run".into(), initial, || async { Err("offline".into()) });
    drop(watch);
    settle().await;
    assert!(abort.is_finished());
    assert!(rx.recv().await.is_none());
}

#[tokio::test]
async fn cancel_joins_started_reader_before_returning() {
    struct Finished(Arc<AtomicUsize>);
    impl Drop for Finished {
        fn drop(&mut self) {
            self.0.store(1, Ordering::SeqCst);
        }
    }
    let finished = Arc::new(AtomicUsize::new(0));
    let guard = Finished(finished.clone());
    let (started_tx, started_rx) = oneshot::channel();
    let reader = tokio::spawn(async move {
        let _guard = guard;
        let _ = started_tx.send(());
        std::future::pending::<()>().await;
    });
    started_rx.await.unwrap();
    let (_tx, rx) = mpsc::channel(1);
    let (mut watch, _rx) = spawn("run".into(), (rx, reader), || async {
        Err("offline".into())
    });
    watch.cancel().await;
    assert_eq!(finished.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn receiver_drop_cleans_up_reader() {
    let (_tx, initial, abort) = connection();
    let (mut watch, rx) = spawn("run".into(), initial, || async { Err("offline".into()) });
    drop(rx);
    settle().await;
    assert!(watch.task.as_ref().unwrap().is_finished());
    assert!(abort.is_finished());
    watch.cancel().await;
}

#[tokio::test]
async fn only_matching_run_terminal_stops_without_reopening() {
    for kind in ["run_completed", "run_failed", "run_stopped", "ended"] {
        let (tx, initial, abort) = connection();
        let (mut watch, mut rx) = spawn("run".into(), initial, || async {
            panic!("terminal must not reconnect");
            #[allow(unreachable_code)]
            Err("unexpected".into())
        });
        let foreign = json!({"type":kind,"id":"other"});
        tx.send(foreign.clone()).await.unwrap();
        tx.send(frame(1)).await.unwrap();
        for key in ["correlation_turn", "turn", "chat_turn"] {
            let mut ended = json!({"type":"ended", "id":"run"});
            ended[key] = json!(1);
            tx.send(ended.clone()).await.unwrap();
        }
        let terminal = json!({"type":kind,"run_id":"run"});
        tx.send(terminal.clone()).await.unwrap();
        assert_eq!(next(&mut rx).await, foreign);
        assert_eq!(next(&mut rx).await, frame(1));
        for key in ["correlation_turn", "turn", "chat_turn"] {
            let ended = next(&mut rx).await;
            assert_eq!(ended[key], 1);
        }
        assert_eq!(next(&mut rx).await, terminal);
        assert!(timeout(Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .is_none());
        settle().await;
        assert!(abort.is_finished());
        watch.cancel().await;
    }
}

#[test]
fn ended_requires_matching_run_and_no_turn_alias() {
    for id_key in ["id", "run_id"] {
        let mut ended = json!({"type":"ended"});
        assert!(!is_terminal("run", &ended));
        ended[id_key] = json!("other");
        assert!(!is_terminal("run", &ended));
        ended[id_key] = json!("run");
        assert!(is_terminal("run", &ended));
        for key in ["correlation_turn", "turn", "chat_turn"] {
            for turn in [json!("1"), json!(1), json!(0), json!("")] {
                ended[key] = turn;
                assert!(!is_terminal("run", &ended));
            }
            ended[key] = Value::Null;
            assert!(is_terminal("run", &ended));
        }
    }
}

#[tokio::test]
async fn successful_first_retry_is_silent() {
    let (tx, initial, _) = connection();
    let (replay_tx, replay, _) = connection();
    let mut replay = Some(replay);
    let (mut watch, mut rx) = spawn("run".into(), initial, move || {
        let opened = replay.take();
        async move { opened.ok_or_else(|| "offline".into()) }
    });
    drop(tx);
    replay_tx.send(frame(1)).await.unwrap();
    assert_eq!(next(&mut rx).await, frame(1));
    watch.cancel().await;
}

#[tokio::test]
async fn first_recovery_closing_without_activity_warns_once() {
    for history in [
        vec![],
        vec![frame(1)],
        vec![json!({"type":"replay_checkpoint", "id":"run"})],
        vec![frame(1), json!({"type":"replay_checkpoint", "id":"run"})],
    ] {
        let (tx, initial, _) = connection();
        let (replay_tx, replay, _) = connection();
        let (again_tx, again, _) = connection();
        let (live_tx, live, _) = connection();
        let mut connections = std::collections::VecDeque::from([replay, again, live]);
        let (mut watch, mut rx) = spawn("run".into(), initial, move || {
            let opened = connections.pop_front();
            async move { opened.ok_or_else(|| "offline".into()) }
        });
        tx.send(frame(1)).await.unwrap();
        assert_eq!(next(&mut rx).await, frame(1));
        drop(tx);
        for value in &history {
            replay_tx.send(value.clone()).await.unwrap();
        }
        drop(replay_tx);
        // A second successful handshake without activity is the same outage.
        again_tx.send(frame(1)).await.unwrap();
        drop(again_tx);
        for value in &history {
            if value["type"] == "replay_checkpoint" {
                assert_eq!(next(&mut rx).await, *value);
            }
        }
        let warning = next(&mut rx).await;
        assert_eq!(warning["type"], "history_gap");
        assert!(warning["message"]
            .as_str()
            .unwrap()
            .contains("reader closed"));
        live_tx.send(frame(2)).await.unwrap();
        assert_eq!(next(&mut rx).await, frame(2));
        drop(live_tx);
        // Fresh activity makes a subsequent outage eligible for a warning.
        assert_eq!(next(&mut rx).await["type"], "history_gap");
        watch.cancel().await;
    }
}

#[tokio::test]
async fn failures_warn_once_per_outage_and_recover() {
    let (tx, initial, _) = connection();
    let (replay_tx, replay, _) = connection();
    let (last_tx, last, _) = connection();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let mut replay = Some(replay);
    let mut last = Some(last);
    let (mut watch, mut rx) = spawn("run".into(), initial, move || {
        let n = count.fetch_add(1, Ordering::SeqCst);
        let result = match n {
            2 => Ok(replay.take().unwrap()),
            4 => Ok(last.take().unwrap()),
            _ => Err("fake offline".into()),
        };
        async move { result }
    });
    drop(tx);
    let warning = next(&mut rx).await;
    assert_eq!(warning["type"], "history_gap");
    assert!(warning["message"]
        .as_str()
        .unwrap()
        .contains("fake offline"));
    replay_tx.send(frame(1)).await.unwrap();
    assert_eq!(next(&mut rx).await, frame(1));
    drop(replay_tx);
    assert_eq!(next(&mut rx).await["type"], "history_gap");
    last_tx.send(frame(2)).await.unwrap();
    assert_eq!(next(&mut rx).await, frame(2));
    assert_eq!(calls.load(Ordering::SeqCst), 5);
    watch.cancel().await;
}

#[tokio::test]
async fn replay_only_reconnect_does_not_reset_outage_warning() {
    let (tx, initial, _) = connection();
    let (replay_tx, replay, _) = connection();
    let (live_tx, live, _) = connection();
    let mut replay = Some(replay);
    let mut live = Some(live);
    let mut calls = 0;
    let (mut watch, mut rx) = spawn("run".into(), initial, move || {
        let result = match calls {
            1 => Ok(replay.take().unwrap()),
            3 => Ok(live.take().unwrap()),
            _ => Err("offline".into()),
        };
        calls += 1;
        async move { result }
    });
    tx.send(frame(1)).await.unwrap();
    assert_eq!(next(&mut rx).await, frame(1));
    drop(tx);
    assert_eq!(next(&mut rx).await["type"], "history_gap");
    replay_tx.send(frame(1)).await.unwrap();
    let checkpoint = json!({"type":"replay_checkpoint", "id":"run"});
    replay_tx.send(checkpoint.clone()).await.unwrap();
    drop(replay_tx);
    assert_eq!(next(&mut rx).await, checkpoint);
    live_tx.send(frame(2)).await.unwrap();
    // No second warning for the replay-only connection's failure.
    assert_eq!(next(&mut rx).await, frame(2));
    drop(live_tx);
    // Fresh activity restores warning eligibility for the next outage.
    assert_eq!(next(&mut rx).await["type"], "history_gap");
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
    for seq in 1..=256 {
        tx.send(frame(seq)).await.unwrap();
    }
    let terminal = json!({"type":"ended", "id":"run", "sequence":257});
    tx.send(terminal.clone()).await.unwrap();
    settle().await;
    for seq in 1..=256 {
        assert_eq!(next(&mut rx).await, frame(seq));
    }
    assert_eq!(next(&mut rx).await["type"], "lagged");
    assert_eq!(next(&mut rx).await, terminal);
    assert!(timeout(Duration::from_secs(1), rx.recv())
        .await
        .unwrap()
        .is_none());
    settle().await;
    assert!(abort.is_finished());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    watch.cancel().await;
}

#[tokio::test]
async fn pending_lag_drops_bursts_without_advancing_cursor() {
    let (tx, initial, _) = connection();
    let (mut watch, mut rx) = spawn("run".into(), initial, || async { Err("offline".into()) });
    for seq in 1..=CAPACITY as u64 + 1 {
        tx.send(frame(seq)).await.unwrap();
    }
    settle().await;
    // Keep the gap pending while much more input arrives. No side queue grows.
    for seq in 1000..2000 {
        tx.send(frame(seq)).await.unwrap();
    }
    settle().await;
    assert_eq!(tx.capacity(), 1024);
    for seq in 1..=CAPACITY as u64 {
        assert_eq!(next(&mut rx).await, frame(seq));
    }
    assert_eq!(next(&mut rx).await["type"], "lagged");
    settle().await;
    assert!(rx.try_recv().is_err());
    tx.send(frame(CAPACITY as u64 + 1)).await.unwrap();
    assert_eq!(next(&mut rx).await, frame(CAPACITY as u64 + 1));
    watch.cancel().await;
}

#[tokio::test]
async fn duplicate_terminal_does_not_stop_live_stream() {
    let (tx, initial, _) = connection();
    let (mut watch, mut rx) = spawn("run".into(), initial, || async { Err("offline".into()) });
    tx.send(frame(10)).await.unwrap();
    assert_eq!(next(&mut rx).await, frame(10));
    tx.send(json!({"type":"run_completed", "id":"run", "sequence":10}))
        .await
        .unwrap();
    tx.send(frame(11)).await.unwrap();
    assert_eq!(next(&mut rx).await, frame(11));
    let terminal = json!({"type":"run_completed", "id":"run", "sequence":12});
    tx.send(terminal.clone()).await.unwrap();
    assert_eq!(next(&mut rx).await, terminal);
    assert!(timeout(Duration::from_secs(1), rx.recv())
        .await
        .unwrap()
        .is_none());
    watch.cancel().await;
}

#[tokio::test]
async fn general_opener_replays_each_scope_and_closes_without_extra_open() {
    for scope in ["run", "stage", "log", "chat"] {
        let (tx, initial, initial_abort) = connection();
        let (replay_tx, replay, replay_abort) = connection();
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let mut replay = Some(replay);
        let (mut watch, mut rx) = spawn_with_terminal(
            scope.into(),
            initial,
            move || {
                count.fetch_add(1, Ordering::SeqCst);
                let opened = replay.take();
                async move { opened.ok_or_else(|| "unexpected reopen".into()) }
            },
            move |frame| frame["type"] == "finished" && frame["scope"] == scope,
        );
        tx.send(frame(1)).await.unwrap();
        assert_eq!(next(&mut rx).await, frame(1));
        drop(tx);
        replay_tx.send(frame(1)).await.unwrap();
        replay_tx.send(frame(2)).await.unwrap();
        let foreign = json!({"type":"finished", "scope":"other"});
        replay_tx.send(foreign.clone()).await.unwrap();
        let terminal = json!({"type":"finished", "scope":scope});
        replay_tx.send(terminal.clone()).await.unwrap();
        assert_eq!(next(&mut rx).await, frame(2));
        assert_eq!(next(&mut rx).await, foreign);
        assert_eq!(next(&mut rx).await, terminal);
        assert!(timeout(Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .is_none());
        watch.cancel().await;
        assert!(initial_abort.is_finished());
        assert!(replay_abort.is_finished());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn selectors_and_completion_match_native_protocol() {
    assert_eq!(
        watch_request("r".into(), None, None).unwrap()["scope"],
        "run"
    );
    let stage = watch_request("r".into(), Some("s".into()), None).unwrap();
    assert_eq!(stage["scope"], "run");
    assert_eq!(stage["stage"], "s");
    assert!(stage.get("stage_run_id").is_none());
    let run = watch_request("r".into(), None, None).unwrap();
    assert!(run.get("stage").is_none());
    assert!(run.get("stage_run_id").is_none());
    let invocation = watch_request("r".into(), None, Some("i".into())).unwrap();
    assert!(invocation.get("stage").is_none());
    assert_eq!(invocation["stage_run_id"], "i");
    let exact = watch_request("r".into(), Some("s".into()), Some("i".into())).unwrap();
    let end = json!({"type":"stage_boundary","id":"r","run_id":"r",
        "stage":"s","stage_run_id":"i","stage_type":"agent","active":false,"sequence":42});
    assert!(subscription_terminal(&exact, &end));
    assert!(subscription_terminal(&invocation, &end));
    let mut other_stage = end.clone();
    other_stage["stage"] = json!("other");
    assert!(subscription_terminal(&invocation, &other_stage));
    assert!(!subscription_terminal(&exact, &other_stage));
    let mut other_invocation = end.clone();
    other_invocation["stage_run_id"] = json!("other");
    assert!(!subscription_terminal(&invocation, &other_invocation));
    assert!(!subscription_terminal(&stage, &end));
    assert!(!subscription_terminal(&run, &end));
    for (key, value) in [
        ("type", json!("stage_completed")),
        ("active", json!(true)),
        ("active", Value::Null),
        ("active", json!("false")),
        ("id", json!("child")),
        ("id", Value::Null),
        ("run_id", json!("child")),
        ("stage", json!("other")),
        ("stage_run_id", json!("replacement")),
        ("stage_run_id", Value::Null),
        ("correlation_stage", json!("other")),
    ] {
        let mut foreign = end.clone();
        foreign[key] = value;
        assert!(!subscription_terminal(&exact, &foreign), "{foreign}");
    }
    for kind in [
        "run_completed",
        "run_failed",
        "run_stopped",
        "run_removed",
        "ended",
    ] {
        assert!(subscription_terminal(
            &exact,
            &json!({"type":kind,"id":"r"})
        ));
        assert!(!subscription_terminal(
            &exact,
            &json!({"type":kind,"id":"other"})
        ));
    }
    assert!(!subscription_terminal(
        &exact,
        &json!({"type":"ended","id":"r","turn":"t"})
    ));
    let log = json!({"op":"log","id":"r"});
    assert!(!subscription_terminal(
        &log,
        &json!({"type":"run_completed","id":"r"})
    ));
    assert!(subscription_terminal(
        &log,
        &json!({"type":"log_completed","id":"r"})
    ));
}

#[tokio::test]
async fn native_boundary_closes_only_exact_watch_without_reopening() {
    for (stage, exact) in [(Some("s"), false), (Some("s"), true), (None, true)] {
        let request = watch_request(
            "r".into(),
            stage.map(str::to_owned),
            exact.then(|| "i".into()),
        )
        .unwrap();
        let (tx, initial, reader) = connection();
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let (mut watch, mut rx) = spawn_with_terminal(
            "r".into(),
            initial,
            move || {
                count.fetch_add(1, Ordering::SeqCst);
                async { Err("unexpected reopen".into()) }
            },
            move |frame| subscription_terminal(&request, frame),
        );
        for (sequence, invocation, active) in [(1, "i", true), (2, "child", false), (3, "i", false)]
        {
            let boundary = json!({"type":"stage_boundary","id":"r","run_id":"r",
                "stage":"s","stage_run_id":invocation,"stage_type":"agent",
                "active":active,"sequence":sequence});
            tx.send(boundary.clone()).await.unwrap();
            assert_eq!(next(&mut rx).await, boundary);
        }
        if !exact {
            let replacement = json!({"type":"stage_boundary","id":"r","run_id":"r",
                "stage":"s","stage_run_id":"replacement","stage_type":"agent",
                "active":true,"sequence":4});
            tx.send(replacement.clone()).await.unwrap();
            assert_eq!(next(&mut rx).await, replacement);
            let end = json!({"type":"run_completed","id":"r","run_id":"r","sequence":5});
            tx.send(end.clone()).await.unwrap();
            assert_eq!(next(&mut rx).await, end);
        }
        assert!(timeout(Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .is_none());
        watch.cancel().await;
        assert!(reader.is_finished());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn log_replay_uses_offsets_and_preserves_multiline_sequences() {
    let (tx, initial, _) = connection();
    let request = json!({"op":"log","id":"r"});
    let (mut watch, mut rx) = spawn_with_terminal(
        "r".into(),
        initial,
        || async { Err("unexpected reopen".into()) },
        move |frame| subscription_terminal(&request, frame),
    );
    for offset in [0, 1, 0, 1, 2] {
        tx.send(json!({"type":"log_line","id":"r","offset":offset,"sequence":10,"line":"same"}))
            .await
            .unwrap();
    }
    // Legacy log frames without offsets fall back to sequence deduplication.
    for sequence in [11, 11, 12] {
        tx.send(json!({"type":"log_line","id":"r","sequence":sequence,"line":"legacy"}))
            .await
            .unwrap();
    }
    tx.send(json!({"type":"log_completed","id":"r"}))
        .await
        .unwrap();
    for offset in 0..3 {
        assert_eq!(next(&mut rx).await["offset"], offset);
    }
    for sequence in [11, 12] {
        assert_eq!(next(&mut rx).await["sequence"], sequence);
    }
    assert_eq!(next(&mut rx).await["type"], "log_completed");
    assert!(timeout(Duration::from_secs(1), rx.recv())
        .await
        .unwrap()
        .is_none());
    watch.cancel().await;
}

#[tokio::test]
async fn id_only_run_removed_closes_without_reopening() {
    let request = watch_request("r".into(), None, Some("i".into())).unwrap();
    let (tx, initial, reader) = connection();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let (mut watch, mut rx) = spawn_with_terminal(
        "r".into(),
        initial,
        move || {
            count.fetch_add(1, Ordering::SeqCst);
            async { Err("unexpected reopen".into()) }
        },
        move |frame| subscription_terminal(&request, frame),
    );
    let foreign = json!({"type":"run_removed","id":"other"});
    tx.send(foreign.clone()).await.unwrap();
    assert_eq!(next(&mut rx).await, foreign);
    let removed = json!({"type":"run_removed","id":"r"});
    tx.send(removed.clone()).await.unwrap();
    assert_eq!(next(&mut rx).await, removed);
    assert!(timeout(Duration::from_secs(1), rx.recv())
        .await
        .unwrap()
        .is_none());
    watch.cancel().await;
    assert!(reader.is_finished());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn cancellation_interrupts_pending_opener() {
    let (tx, initial, _) = connection();
    let (started_tx, mut started_rx) = mpsc::channel(1);
    let (mut watch, mut rx) = spawn("run".into(), initial, move || {
        let started = started_tx.clone();
        async move {
            started.send(()).await.unwrap();
            std::future::pending().await
        }
    });
    drop(tx);
    timeout(Duration::from_secs(1), started_rx.recv())
        .await
        .unwrap()
        .unwrap();
    timeout(Duration::from_secs(1), watch.cancel())
        .await
        .unwrap();
    assert!(rx.recv().await.is_none());
}
