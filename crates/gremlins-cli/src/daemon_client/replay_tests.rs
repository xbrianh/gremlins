//! Replay policy through the real session, a fake wire, and isolated state logs.
use super::{
    test_transport::{bounded, FakeTransport, Opening},
    DaemonSession, SessionEvent,
};
use gremlins::events::CorrId;
use serde_json::{json, Value};
use std::{
    fs,
    io::Write,
    path::PathBuf,
    process::Command,
    str::FromStr,
    sync::{atomic::AtomicBool, Arc, Mutex},
    time::Duration,
};
use tokio::sync::mpsc;

const RUN: &str = "gr-replay-test";

// State-root is process-global in the library. Never change its environment in
// the test runner; use the same child-process isolation as log_follow tests.
fn sandbox(name: &str, test: impl std::future::Future<Output = ()>) {
    const CHILD: &str = "GREMLINS_REPLAY_TEST_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let root = tempfile::tempdir().unwrap();
        let completed = root.path().join("completed");
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &format!("daemon_client::replay_tests::{name}"),
                "--nocapture",
            ])
            .env(CHILD, &completed)
            .env("GREMLINS_SANDBOX_ROOT", root.path())
            .output()
            .unwrap();
        assert!(
            output.status.success() && completed.is_file(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    tokio::runtime::Runtime::new().unwrap().block_on(test);
    fs::write(std::env::var_os(CHILD).unwrap(), b"completed").unwrap();
}

fn state(finished: bool) -> PathBuf {
    let dir = gremlins::config::state_root().join(format!("{RUN}-0001"));
    fs::create_dir_all(&dir).unwrap();
    fs::write(
        dir.join("state.json"),
        json!({"id":RUN,"exit_code":if finished {Some(0)} else {None}}).to_string(),
    )
    .unwrap();
    if finished {
        fs::write(dir.join("finished"), b"").unwrap();
    }
    dir
}
fn record(seq: u64, ts: u64, corr: &str, text: &str) -> Value {
    json!({"seq":seq,"ts":ts,"corr_id":corr,"event":{"type":"log_line","level":"info","line":text}})
}
fn line(seq: u64) -> Value {
    record(seq, seq, &format!("r:{RUN}"), &seq.to_string())
}
fn append(dir: &std::path::Path, records: &[Value]) {
    let mut file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join("log"))
        .unwrap();
    for record in records {
        writeln!(file, "{record}").unwrap();
    }
    file.flush().unwrap();
}
struct Fixture {
    session: DaemonSession,
    opens: mpsc::UnboundedReceiver<Opening>,
    events: mpsc::Receiver<SessionEvent>,
}
impl Fixture {
    fn new() -> Self {
        let (requests, _) = mpsc::unbounded_channel();
        let (opens_tx, opens) = mpsc::unbounded_channel();
        let (operations, _) = mpsc::unbounded_channel();
        let transport = Arc::new(FakeTransport {
            session_id: "owner",
            requests,
            opens: opens_tx,
            operations,
            closed: AtomicBool::new(false),
            before_write: Mutex::new(None),
            write_entered: tokio::sync::Notify::new(),
        });
        let mut session = DaemonSession::from_transport(transport, "reserved".into());
        let events = session.take_events();
        Self {
            session,
            opens,
            events,
        }
    }
    fn start(&self, n: usize) -> u64 {
        self.session
            .open_watch_async_with_replay(json!("replay"), CorrId::new().with_run(RUN), n)
    }
    async fn event(&mut self) -> SessionEvent {
        bounded(self.events.recv()).await.unwrap()
    }
    async fn opened(&mut self, id: u64, success: bool) {
        match self.event().await {
            SessionEvent::SubscriptionOpened {
                id: actual,
                tag,
                result,
            } => {
                assert_eq!(actual, id);
                assert_eq!(tag, json!("replay"));
                assert_eq!(result.is_ok(), success, "{result:?}");
            }
            other => panic!("expected opened, got {other:?}"),
        }
    }
    async fn frame(&mut self, id: u64) -> Value {
        match self.event().await {
            SessionEvent::Subscription { id: actual, frame } => {
                assert_eq!(actual, id);
                frame
            }
            other => panic!("expected frame, got {other:?}"),
        }
    }
    async fn completed(&mut self, id: u64) {
        assert!(
            matches!(self.event().await, SessionEvent::SubscriptionCompleted { id: actual } if actual == id)
        );
    }
    async fn accept(&mut self) -> (mpsc::Sender<Value>, tokio::task::AbortHandle) {
        let opening = bounded(self.opens.recv()).await.unwrap();
        assert_eq!(opening.session, "owner");
        assert_eq!(opening.request["op"], "watch");
        let (tx, rx) = mpsc::channel(32);
        let task = tokio::spawn(std::future::pending());
        let handle = task.abort_handle();
        opening.reply.send(Ok((rx, task))).unwrap();
        (tx, handle)
    }
    async fn quiet(&mut self) {
        assert!(
            tokio::time::timeout(Duration::from_millis(40), self.events.recv())
                .await
                .is_err()
        );
    }
}

#[test]
fn finished_tail_counts_matching_records_and_skips_malformed() {
    sandbox(
        "finished_tail_counts_matching_records_and_skips_malformed",
        async {
            let dir = state(true);
            let corr = format!("r:{RUN}:s:wanted");
            let a = record(1, 1, &corr, "one\ntwo");
            let b = record(3, 3, &corr, "three");
            let c = record(5, 5, &corr, "five\nsix");
            let d = record(7, 7, &corr, "seven");
            let e = record(8, 8, &corr, "eight");
            append(
                &dir,
                &[
                    a.clone(),
                    record(2, 2, &format!("r:{RUN}:s:other"), "excluded"),
                    b,
                    record(4, 4, &format!("r:{RUN}:s:other"), "excluded"),
                    c.clone(),
                    record(6, 6, &format!("r:{RUN}:s:other"), "excluded"),
                    d.clone(),
                    e.clone(),
                ],
            );
            writeln!(
                fs::OpenOptions::new()
                    .append(true)
                    .open(dir.join("log"))
                    .unwrap(),
                "malformed\n{{}}"
            )
            .unwrap();
            let mut f = Fixture::new();
            let id = f.session.open_watch_async_with_replay(
                json!("replay"),
                CorrId::from_str(&corr).unwrap(),
                3,
            );
            f.opened(id, true).await;
            assert_eq!(f.frame(id).await, c);
            assert_eq!(f.frame(id).await, d);
            assert_eq!(f.frame(id).await, e);
            f.completed(id).await;
            assert!(
                f.opens.try_recv().is_err(),
                "finished replay must not open watch"
            );
            f.session.close().await;
        },
    );
}

#[test]
fn finished_missing_log_is_empty_and_zero_tail_is_empty() {
    sandbox(
        "finished_missing_log_is_empty_and_zero_tail_is_empty",
        async {
            let dir = state(true);
            let mut f = Fixture::new();
            let id = f.start(10);
            f.opened(id, true).await;
            f.completed(id).await;
            append(&dir, &[line(1)]);
            let id = f.start(0);
            f.opened(id, true).await;
            f.completed(id).await;
            assert!(f.opens.try_recv().is_err());
            f.session.close().await;
        },
    );
}

#[test]
fn watch_open_error_is_reported_without_tail() {
    sandbox("watch_open_error_is_reported_without_tail", async {
        let dir = state(false);
        append(&dir, &[line(1)]);
        let mut f = Fixture::new();
        let id = f.start(10);
        let opening = bounded(f.opens.recv()).await.unwrap();
        opening.reply.send(Err("test open failure".into())).unwrap();
        f.opened(id, false).await;
        f.quiet().await;
        f.session.close().await;
    });
}

#[test]
fn unreadable_log_reports_open_error() {
    sandbox("unreadable_log_reports_open_error", async {
        let dir = state(true);
        fs::create_dir(dir.join("log")).unwrap();
        let mut f = Fixture::new();
        let id = f.start(10);
        f.opened(id, false).await;
        f.quiet().await;
        assert!(f.opens.try_recv().is_err());
        f.session.close().await;
    });
}

#[test]
fn running_tail_read_waits_for_ack_capacity() {
    sandbox("running_tail_read_waits_for_ack_capacity", async {
        use std::{future::Future, task::Poll};

        let dir = state(false);
        append(&dir, &[line(1)]);
        let mut f = Fixture::new();
        let (events, receiver) = mpsc::channel(1);
        f.events = receiver;
        events
            .send(SessionEvent::SubscriptionCompleted { id: 999 })
            .await
            .unwrap();
        let id = 123;
        let mut run = Box::pin(super::replay::run(
            (id, json!("replay")),
            CorrId::new().with_run(RUN),
            10,
            f.session.transport.clone(),
            events,
            false,
        ));
        // Advance through the watch request, then accept the watched ack.
        std::future::poll_fn(|cx| {
            assert!(run.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        let (_wire, _) = f.accept().await;
        // The next poll reaches SubscriptionOpened delivery, blocked by the
        // occupied event slot. No timer or scheduler timing is involved.
        std::future::poll_fn(|cx| {
            assert!(run.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        append(&dir, &[line(2)]);
        f.completed(999).await;
        let task = tokio::spawn(run);
        f.opened(id, true).await;
        assert_eq!(f.frame(id).await, line(1));
        assert_eq!(f.frame(id).await, line(2));
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        f.session.close().await;
    });
}

#[test]
fn running_burst_queued_before_snapshot_exceeds_tail_without_stalling() {
    sandbox(
        "running_burst_queued_before_snapshot_exceeds_tail_without_stalling",
        async {
            use std::{future::Future, task::Poll};

            let dir = state(false);
            append(&dir, &(1..=10).map(line).collect::<Vec<_>>());
            let mut f = Fixture::new();
            let (events, receiver) = mpsc::channel(1);
            f.events = receiver;
            events
                .send(SessionEvent::SubscriptionCompleted { id: 999 })
                .await
                .unwrap();
            let id = 123;
            let mut run = Box::pin(super::replay::run(
                (id, json!("replay")),
                CorrId::new().with_run(RUN),
                3,
                f.session.transport.clone(),
                events,
                false,
            ));
            std::future::poll_fn(|cx| {
                assert!(run.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            let (wire, _) = f.accept().await;
            std::future::poll_fn(|cx| {
                assert!(run.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            // SubscriptionOpened is blocked, so all ten frames precede the scan.
            for seq in 1..=10 {
                wire.send(line(seq)).await.unwrap();
            }
            bounded(async {
                while wire.capacity() != wire.max_capacity() {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            f.completed(999).await;
            let task = tokio::spawn(run);
            f.opened(id, true).await;
            for seq in 8..=10 {
                assert_eq!(f.frame(id).await, line(seq));
            }
            append(&dir, &[line(11)]);
            wire.send(line(11)).await.unwrap();
            assert_eq!(f.frame(id).await, line(11));
            f.quiet().await;
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            f.session.close().await;
        },
    );
}

#[test]
fn running_ack_precedes_tail_and_dedup_uses_seq_ts_and_corr() {
    sandbox(
        "running_ack_precedes_tail_and_dedup_uses_seq_ts_and_corr",
        async {
            let dir = state(false);
            let original = line(1);
            append(&dir, std::slice::from_ref(&original));
            let mut f = Fixture::new();
            let id = f.start(1);
            let (wire, _) = f.accept().await;
            f.opened(id, true).await;
            assert_eq!(f.frame(id).await, original);
            wire.send(original).await.unwrap();
            let different_ts = record(1, 99, &format!("r:{RUN}"), "different timestamp");
            append(&dir, std::slice::from_ref(&different_ts));
            wire.send(different_ts.clone()).await.unwrap();
            assert_eq!(f.frame(id).await, different_ts);
            let different_corr = record(1, 99, &format!("r:{RUN}:s:other"), "different corr");
            wire.send(different_corr.clone()).await.unwrap();
            assert_eq!(f.frame(id).await, different_corr);
            f.quiet().await;
            f.session.close().await;
        },
    );
}

#[test]
fn running_overlap_replays_tail_then_live_records_once() {
    sandbox(
        "running_overlap_replays_tail_then_live_records_once",
        async {
            let dir = state(false);
            append(&dir, &(1..=10).map(line).collect::<Vec<_>>());
            let mut f = Fixture::new();
            let id = f.start(3);
            let (wire, _) = f.accept().await;
            f.opened(id, true).await;
            for seq in 8..=10 {
                assert_eq!(f.frame(id).await, line(seq));
            }
            // Observe the entire tail before introducing overlapping live frames.
            for seq in 9..=12 {
                wire.send(line(seq)).await.unwrap();
            }
            append(&dir, &[line(11), line(12)]);
            for seq in 11..=12 {
                assert_eq!(f.frame(id).await, line(seq));
            }
            f.quiet().await;
            f.session.close().await;
        },
    );
}

#[test]
fn running_gap_replays_missing_records_before_live_boundary_once() {
    sandbox(
        "running_gap_replays_missing_records_before_live_boundary_once",
        async {
            let dir = state(false);
            append(&dir, &(1..=5).map(line).collect::<Vec<_>>());
            let mut f = Fixture::new();
            let id = f.start(3);
            let (wire, _) = f.accept().await;
            f.opened(id, true).await;
            for seq in 3..=5 {
                assert_eq!(f.frame(id).await, line(seq));
            }
            // Observe the entire tail before introducing the live boundary.
            wire.send(line(8)).await.unwrap();
            append(&dir, &[line(6), line(7), line(8)]);
            for seq in 6..=8 {
                assert_eq!(f.frame(id).await, line(seq));
            }
            f.quiet().await;
            f.session.close().await;
        },
    );
}

#[test]
fn catchup_stops_before_first_unseen_frame_then_releases_held_frames() {
    sandbox(
        "catchup_stops_before_first_unseen_frame_then_releases_held_frames",
        async {
            let dir = state(false);
            append(&dir, &[line(1)]);
            let mut f = Fixture::new();
            let id = f.start(1);
            let (wire, _) = f.accept().await;
            f.opened(id, true).await;
            assert_eq!(f.frame(id).await, line(1));
            append(&dir, &[line(2)]);
            wire.send(line(3)).await.unwrap();
            wire.send(line(4)).await.unwrap();
            // A notice must bypass the pending disk boundary, not wait for F.
            let notice = json!({"type":"lagged","id":RUN,"message":"test notice"});
            wire.send(notice.clone()).await.unwrap();
            // Catch-up records may be emitted while waiting; the notice must still
            // arrive without the boundary record ever having been persisted.
            let first = f.frame(id).await;
            if first == line(2) {
                assert_eq!(f.frame(id).await, notice);
            } else {
                assert_eq!(first, notice);
            }
            append(&dir, &[line(3), line(5)]);
            if first != line(2) {
                assert_eq!(f.frame(id).await, line(2));
            }
            assert_eq!(f.frame(id).await, line(3));
            assert_eq!(f.frame(id).await, line(4));
            f.quiet().await; // line 5 is beyond F and must not leak from disk.
            f.session.close().await;
        },
    );
}

#[test]
fn held_frame_with_snapshot_key_is_preserved_verbatim_after_boundary() {
    sandbox(
        "held_frame_with_snapshot_key_is_preserved_verbatim_after_boundary",
        async {
            let dir = state(false);
            append(&dir, &[line(1)]);
            let mut f = Fixture::new();
            let id = f.start(1);
            let (wire, _) = f.accept().await;
            f.opened(id, true).await;
            assert_eq!(f.frame(id).await, line(1));
            let mut repeated = line(1);
            repeated["extension"] = json!({"opaque": [1, 2, 3]});
            wire.send(line(3)).await.unwrap();
            wire.send(repeated.clone()).await.unwrap();
            let notice = json!({"type":"lagged","id":RUN,"message":"held frames queued"});
            wire.send(notice.clone()).await.unwrap();
            assert_eq!(f.frame(id).await, notice);
            append(&dir, &[line(2), line(3)]);
            assert_eq!(f.frame(id).await, line(2));
            assert_eq!(f.frame(id).await, line(3));
            assert_eq!(f.frame(id).await, repeated);
            f.quiet().await;
            f.session.close().await;
        },
    );
}

#[test]
fn running_missing_log_appearing_later_replays_gap_before_boundary() {
    sandbox(
        "running_missing_log_appearing_later_replays_gap_before_boundary",
        async {
            let dir = state(false);
            assert!(!dir.join("log").exists());
            let mut f = Fixture::new();
            let id = f.start(3);
            let (wire, _) = f.accept().await;
            f.opened(id, true).await;
            f.quiet().await;
            wire.send(line(3)).await.unwrap();
            let notice = json!({"type":"lagged","id":RUN,"message":"boundary queued"});
            wire.send(notice.clone()).await.unwrap();
            assert_eq!(f.frame(id).await, notice);
            f.quiet().await;
            append(&dir, &[line(1), line(2), line(3)]);
            for seq in 1..=3 {
                assert_eq!(f.frame(id).await, line(seq));
            }
            f.quiet().await;
            f.session.close().await;
        },
    );
}

#[test]
fn finished_before_boundary_drains_remaining_log_and_held_frames() {
    sandbox(
        "finished_before_boundary_drains_remaining_log_and_held_frames",
        async {
            let dir = state(false);
            append(&dir, &[line(1)]);
            let mut f = Fixture::new();
            let id = f.start(1);
            let (wire, _) = f.accept().await;
            f.opened(id, true).await;
            assert_eq!(f.frame(id).await, line(1));
            wire.send(line(3)).await.unwrap();
            wire.send(line(4)).await.unwrap();
            append(&dir, &[line(2)]);
            fs::write(dir.join("finished"), b"").unwrap();
            assert_eq!(f.frame(id).await, line(2));
            assert_eq!(f.frame(id).await, line(3));
            assert_eq!(f.frame(id).await, line(4));
            f.quiet().await;
            // Finishing on disk is only a catch-up fallback, not a wire EOF.
            wire.send(line(5)).await.unwrap();
            assert_eq!(f.frame(id).await, line(5));
            let terminal = json!({"seq":6,"ts":6,"corr_id":format!("r:{RUN}"),
                "event":{"type":"ended","reason":"done"}});
            wire.send(terminal.clone()).await.unwrap();
            assert_eq!(f.frame(id).await, terminal);
            f.completed(id).await;
            f.session.close().await;
        },
    );
}

#[test]
fn closed_wire_drains_history_and_held_frames_without_waiting_for_log() {
    sandbox(
        "closed_wire_drains_history_and_held_frames_without_waiting_for_log",
        async {
            let dir = state(false);
            append(&dir, &[line(1)]);
            let mut f = Fixture::new();
            let id = f.start(1);
            let (wire, _) = f.accept().await;
            f.opened(id, true).await;
            assert_eq!(f.frame(id).await, line(1));
            append(&dir, &[line(2)]);
            let terminal = json!({"seq":3,"ts":3,"corr_id":format!("r:{RUN}"),
            "event":{"type":"ended","reason":"done"}});
            wire.send(line(3)).await.unwrap();
            wire.send(terminal.clone()).await.unwrap();
            assert_eq!(f.frame(id).await, line(2));
            assert_eq!(f.frame(id).await, line(3));
            assert_eq!(f.frame(id).await, terminal);
            f.completed(id).await;
            f.session.close().await;
        },
    );
}

#[test]
fn cancellation_interrupts_handshake_and_waiting_boundary() {
    sandbox(
        "cancellation_interrupts_handshake_and_waiting_boundary",
        async {
            let dir = state(false);
            append(&dir, &[line(1)]);
            let mut f = Fixture::new();
            let id = f.start(1);
            let opening = bounded(f.opens.recv()).await.unwrap();
            bounded(f.session.close_subscription(id)).await;
            assert!(opening.reply.is_closed());
            f.quiet().await;
            let id = f.start(1);
            let (wire, reader) = f.accept().await;
            f.opened(id, true).await;
            assert_eq!(f.frame(id).await, line(1));
            wire.send(line(3)).await.unwrap();
            f.quiet().await;
            bounded(f.session.close_subscription(id)).await;
            bounded(async {
                while !reader.is_finished() {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            append(&dir, &[line(2), line(3)]);
            f.quiet().await;
            f.session.close().await;
        },
    );
}

#[test]
fn running_unreadable_log_is_acknowledged_before_scan_error() {
    sandbox(
        "running_unreadable_log_is_acknowledged_before_scan_error",
        async {
            let dir = state(false);
            fs::create_dir(dir.join("log")).unwrap();
            let mut f = Fixture::new();
            let id = f.start(10);
            let (_wire, _) = f.accept().await;
            // A successful wire open is acknowledged even when the subsequent
            // tail scan fails; it must not be turned into an open failure.
            f.opened(id, true).await;
            let error = f.frame(id).await;
            assert_eq!(error["type"], "error");
            assert!(error["message"].as_str().is_some_and(|s| !s.is_empty()));
            f.completed(id).await;
            f.session.close().await;
        },
    );
}

#[test]
fn joined_stream_preserves_duplicate_keys_scope_and_raw_fields() {
    sandbox(
        "joined_stream_preserves_duplicate_keys_scope_and_raw_fields",
        async {
            let dir = state(false);
            append(&dir, &[line(1)]);
            let mut f = Fixture::new();
            let id = f.start(1);
            let (wire, _) = f.accept().await;
            f.opened(id, true).await;
            assert_eq!(f.frame(id).await, line(1));
            append(&dir, &[line(2)]);
            wire.send(line(2)).await.unwrap();
            assert_eq!(f.frame(id).await, line(2));
            // Joining ends replay policy, including deduplication and prefix
            // filtering. No decode/re-encode may discard extension fields.
            let mut extended = line(2);
            extended["extension"] = json!({"opaque": [1, 2, 3]});
            let outside = record(9, 9, "r:another-run", "wire owns scope");
            for frame in [line(1), line(2), line(2), extended, outside] {
                wire.send(frame.clone()).await.unwrap();
                assert_eq!(f.frame(id).await, frame);
            }
            f.quiet().await;
            f.session.close().await;
        },
    );
}

#[test]
fn finished_tail_preserves_records_with_identical_keys() {
    sandbox(
        "finished_tail_preserves_records_with_identical_keys",
        async {
            let dir = state(true);
            let first = line(1);
            let second = record(1, 1, &format!("r:{RUN}"), "same key, distinct record");
            append(&dir, &[first.clone(), first.clone(), second.clone()]);
            let mut f = Fixture::new();
            let id = f.start(3);
            f.opened(id, true).await;
            assert_eq!(f.frame(id).await, first);
            assert_eq!(f.frame(id).await, first);
            assert_eq!(f.frame(id).await, second);
            f.completed(id).await;
            assert!(f.opens.try_recv().is_err());
            f.session.close().await;
        },
    );
}
