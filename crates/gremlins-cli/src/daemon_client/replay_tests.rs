//! Replay policy through the real session, a fake wire, and isolated state logs.
use super::{
    test_transport::{bounded, FakeTransport, Opening},
    DaemonSession, SessionEvent,
};
use gremlins::{
    events::CorrId,
    store_test_support::{seed_completed_replay, seed_unfinished_replay, ReplayCleanup, ReplayLog},
};
use serde_json::{json, Value};
use std::{collections::VecDeque, future::Future, io::Write, time::Duration};
use tokio::sync::mpsc;
const RUN: &str = "gr-replay-test";
type Wire = mpsc::Sender<Result<Value, String>>;

// State-root is process-global; each scenario runs in an isolated subprocess.
macro_rules! scenario {
    ($name:ident, $body:expr) => {
        #[test]
        fn $name() {
            if let Some(completed) = std::env::var_os("GREMLINS_REPLAY_CHILD") {
                tokio::runtime::Runtime::new().unwrap().block_on($body);
                std::fs::write(completed, b"completed").unwrap();
            } else {
                let root = tempfile::tempdir().unwrap();
                let completed = root.path().join("completed");
                let output = std::process::Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        concat!(module_path!(), "::", stringify!($name))
                            .split_once("::")
                            .unwrap()
                            .1,
                        "--nocapture",
                    ])
                    .env("GREMLINS_REPLAY_CHILD", &completed)
                    .env("GREMLINS_SANDBOX_ROOT", root.path())
                    .output()
                    .unwrap();
                assert!(output.status.success(), "{:?}", output);
                assert!(completed.is_file(), "child did not complete: {output:?}");
            }
        }
    };
}
pub(crate) use scenario;
fn record(seq: u64, ts: u64, suffix: &str) -> Value {
    json!({"seq":seq,"ts":ts,"corr_id":format!("r:{RUN}{suffix}"),"event":{"type":"log_line","level":"info","line":"one\ntwo"}})
}
fn line(seq: u64) -> Value {
    record(seq, seq, "")
}
fn lines(range: std::ops::RangeInclusive<u64>) -> Vec<Value> {
    range.map(line).collect()
}
fn terminal() -> Value {
    json!({"seq":99,"ts":99,"corr_id":format!("r:{RUN}"),"event":{"type":"ended","reason":"done"}})
}
fn notice() -> Value {
    json!({"type":"lagged","id":RUN,"message":"fence"})
}
async fn send(wire: &Wire, frames: &[Value]) {
    for frame in frames {
        wire.send(Ok(frame.clone())).await.unwrap();
    }
}
async fn until(mut ready: impl FnMut() -> bool) {
    bounded(async {
        while !ready() {
            tokio::task::yield_now().await;
        }
    })
    .await;
}
async fn pending<F: Future>(mut future: std::pin::Pin<&mut F>) {
    std::future::poll_fn(|cx| {
        assert!(future.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
}
struct Fixture {
    log: ReplayLog,
    cleanup: ReplayCleanup,
    session: DaemonSession,
    opens: mpsc::UnboundedReceiver<Opening>,
    events: mpsc::Receiver<SessionEvent>,
    id: u64,
    pending: VecDeque<Value>,
}
impl Fixture {
    fn new(finished: bool, records: &[Value]) -> Self {
        let (log, cleanup) = if finished {
            seed_completed_replay()
        } else {
            seed_unfinished_replay()
        };
        if finished {
            log.finish();
        }
        let (tx, opens) = mpsc::unbounded_channel();
        let mut session = DaemonSession::from_transport(
            std::sync::Arc::new(FakeTransport {
                session_id: "owner",
                requests: mpsc::unbounded_channel().0,
                opens: tx,
                operations: mpsc::unbounded_channel().0,
                closed: false.into(),
                before_write: None.into(),
                write_entered: tokio::sync::Notify::new(),
            }),
            "owner".into(),
            "reserved".into(),
        );
        let fixture = Self {
            log,
            cleanup,
            events: session.take_events(),
            session,
            opens,
            id: 0,
            pending: VecDeque::new(),
        };
        fixture.append(records);
        fixture
    }
    fn append(&self, records: &[Value]) {
        if !records.is_empty() {
            self.text(&records.iter().map(|r| format!("{r}\n")).collect::<String>());
        }
    }
    fn text(&self, text: &str) {
        let mut log = self.log.append_create();
        log.write_all(text.as_bytes()).unwrap();
    }
    fn start(&mut self, n: usize, suffix: &str) {
        self.id = self.session.open_watch_async_with_replay(
            json!("replay"),
            format!("r:{RUN}{suffix}").parse().unwrap(),
            n,
        );
    }
    async fn batch(&mut self) -> Vec<Value> {
        assert!(self.pending.is_empty(), "unconsumed batch frames");
        match tokio::time::timeout(Duration::from_secs(5), self.events.recv())
            .await
            .expect("timed out waiting for subscription batch")
            .expect("subscription event channel closed while waiting for batch")
        {
            SessionEvent::Subscription { id, frames } if id == self.id => {
                assert!(!frames.is_empty(), "empty subscription batch");
                frames
            }
            other => panic!("expected subscription batch: {other:?}"),
        }
    }
    async fn frame(&mut self) -> Value {
        if let Some(frame) = self.pending.pop_front() {
            return frame;
        }
        match bounded(self.events.recv()).await.unwrap() {
            SessionEvent::Subscription { id, frames } if id == self.id => {
                self.pending.extend(frames);
                self.pending.pop_front().expect("empty subscription batch")
            }
            SessionEvent::SubscriptionOpened { id, tag, result } if id == self.id => {
                assert_eq!(tag, json!("replay"));
                json!(result.is_ok())
            }
            SessionEvent::SubscriptionCompleted { id } if id == self.id => json!("completed"),
            other => panic!("unexpected event: {other:?}"),
        }
    }
    async fn frames(&mut self, expected: &[Value]) {
        for frame in expected {
            assert_eq!(&self.frame().await, frame);
        }
    }
    async fn quiet(&mut self) {
        assert!(
            self.pending.is_empty(),
            "unexpected buffered frames: {:?}",
            self.pending
        );
        let event = tokio::time::timeout(Duration::from_millis(40), self.events.recv()).await;
        assert!(event.is_err(), "unexpected event while quiet: {event:?}");
    }
    async fn accept(&mut self) -> (Wire, tokio::task::AbortHandle) {
        let opening = bounded(self.opens.recv()).await.unwrap();
        let request = (opening.session.as_str(), opening.request["op"].as_str());
        assert_eq!(request, ("owner", Some("watch")));
        let (tx, rx) = mpsc::channel(32);
        let task = tokio::spawn(std::future::pending());
        let handle = task.abort_handle();
        opening.reply.send(Ok((rx, task))).unwrap();
        (tx, handle)
    }
    async fn watch(&mut self, n: usize) -> (Wire, tokio::task::AbortHandle) {
        self.start(n, "");
        let wire = self.accept().await;
        self.frames(&[json!(true)]).await;
        wire
    }
    async fn close(mut self) {
        self.quiet().await;
        self.session.close().await;
        self.cleanup.remove();
    }
}
fn large_lines(range: std::ops::RangeInclusive<u64>) -> Vec<Value> {
    range
        .map(|seq| {
            let mut value = line(seq);
            value["event"]["line"] = json!("x".repeat(4096));
            value
        })
        .collect()
}
scenario!(live_large_history_is_one_batch, async {
    let initial = large_lines(1..=100);
    let mut f = Fixture::new(false, &initial);
    let (wire, _) = f.watch(100).await;
    // No future wire record is needed to display the complete initial history.
    assert_eq!(f.batch().await, initial);
    f.quiet().await;
    send(&wire, &[notice()]).await;
    f.frames(&[notice()]).await;
    let catchup = large_lines(101..=180);
    assert!(serde_json::to_vec(&catchup).unwrap().len() > 3 * 64 * 1024);
    f.append(&catchup);
    send(&wire, &[line(181)]).await;
    f.quiet().await; // All disk chunks stay held until the boundary.
    f.append(&[line(181), line(182)]);
    assert_eq!(f.batch().await, catchup);
    assert_eq!(f.batch().await, vec![line(181)]);
    f.quiet().await;
    send(&wire, &[terminal(), json!({"type":"watch_ended"})]).await;
    f.frames(&[terminal(), json!("completed")]).await;
    f.close().await;
});
scenario!(idle_live_history_deduplicates_later_wire_overlap, async {
    let mut f = Fixture::new(false, &lines(1..=5));
    let (wire, _) = f.watch(3).await;
    assert_eq!(f.batch().await, lines(3..=5));
    f.quiet().await; // Wire is still open and has sent no records.
    send(&wire, &lines(1..=5)).await;
    f.quiet().await;
    f.append(&[line(6)]);
    send(&wire, &[line(6)]).await;
    f.frames(&[line(6)]).await;
    f.close().await;
});
scenario!(finished_large_tail_is_one_batch, async {
    let records = large_lines(1..=100);
    assert!(serde_json::to_vec(&records).unwrap().len() > 3 * 64 * 1024);
    let mut f = Fixture::new(true, &records);
    f.start(100, "");
    f.frames(&[json!(true)]).await;
    assert_eq!(f.batch().await, records);
    f.frames(&[json!("completed")]).await;
    assert!(f.opens.try_recv().is_err());
    f.close().await;
});
scenario!(finished_tail_and_source_errors, async {
    let mut f = Fixture::new(true, &[]);
    for n in [10, 0] {
        f.start(n, "");
        f.frames(&[json!(true), json!("completed")]).await;
        f.append(&[line(1)]);
    }
    let b = record(3, 3, ":s:wanted");
    let mut c = b.clone();
    c["event"]["line"] = json!("same key, distinct record");
    let mut foreign = line(4);
    foreign["corr_id"] = json!("r:another-run");
    f.append(&[
        record(1, 1, ":s:wanted"),
        b.clone(),
        record(2, 2, ":s:other"),
        b.clone(),
        foreign,
        c.clone(),
        json!({}),
    ]);
    f.text("malformed\n");
    f.start(3, ":s:wanted");
    f.frames(&[json!(true), b.clone(), b, c, json!("completed")])
        .await;
    assert!(f.opens.try_recv().is_err());
    f.close().await;
    for mode in 0..3 {
        let mut f = Fixture::new(mode == 0, &[]);
        if mode == 2 {
            f.append(&[line(1)]);
        } else {
            f.log.obstruct();
        }
        f.start(10, "");
        let _wire = if mode == 1 {
            Some(f.accept().await)
        } else {
            None
        };
        if mode == 2 {
            let opening = bounded(f.opens.recv()).await.unwrap();
            opening.reply.send(Err("open failed".into())).unwrap();
        }
        f.frames(&[json!(mode == 1)]).await;
        if mode == 1 {
            let error = f.frame().await;
            assert_eq!(error["type"], "error");
            assert!(!error["message"].as_str().unwrap().is_empty());
            f.frames(&[json!("completed")]).await;
        }
        assert!(f.opens.try_recv().is_err());
        f.close().await;
    }
});
scenario!(overlap_key_and_gap, async {
    for (seq, ts, suffix) in [(2, 1, ""), (1, 2, ""), (1, 1, ":s:other")] {
        let mut f = Fixture::new(false, &[line(1)]);
        let (wire, _) = f.watch(1).await;
        assert_eq!(f.batch().await, vec![line(1)]);
        send(&wire, &[line(1)]).await;
        f.quiet().await;
        let candidate = [record(seq, ts, suffix)];
        send(&wire, &candidate).await;
        f.append(&candidate);
        f.frames(&candidate).await;
        f.close().await;
    }
    let mut f = Fixture::new(false, &lines(1..=5));
    let (wire, _) = f.watch(3).await;
    assert_eq!(f.batch().await, lines(3..=5));
    send(&wire, &[line(4), line(5), line(8)]).await;
    f.append(&lines(6..=8));
    assert_eq!(f.batch().await, lines(6..=7));
    f.frames(&[line(8)]).await;
    let mut opaque = line(5);
    opaque["extension"] = json!({"opaque":[1,2,3]});
    let mut foreign = line(9);
    foreign["corr_id"] = json!("r:another-run");
    let raw = [line(4), line(8), line(8), opaque, foreign];
    send(&wire, &raw).await;
    f.frames(&raw).await;
    f.close().await;
});
scenario!(late_log_and_early_endings_hold_raw, async {
    // A terminal closes WatchStream before the absent disk boundary arrives.
    for ending in 0..3 {
        let mut f = Fixture::new(false, &[]);
        let (wire, _) = f.watch(3).await;
        assert!(!f.log.exists());
        let mut opaque = line(1);
        opaque["extension"] = json!([1, 2, 3]);
        let held = [line(3), line(4), opaque];
        send(&wire, &held).await;
        send(&wire, &[notice()]).await;
        f.frames(&[notice()]).await;
        f.quiet().await;
        f.append(&lines(1..=2));
        f.quiet().await;
        match ending {
            0 => f.append(&[line(3), line(5)]),
            1 => f.log.finish(),
            _ => send(&wire, &[terminal(), json!({"type":"watch_ended"})]).await,
        }
        assert_eq!(f.batch().await, lines(1..=2));
        f.frames(&held).await;
        if ending < 2 {
            f.quiet().await; // Neither disk EOF nor finished marker ends the live wire.
            send(&wire, &[terminal(), json!({"type":"watch_ended"})]).await;
        }
        f.frames(&[terminal(), json!("completed")]).await;
        f.close().await;
    }
});
scenario!(cancellation_interrupts_handshake_and_wait, async {
    let mut f = Fixture::new(false, &[line(1)]);
    f.start(1, "");
    let opening = bounded(f.opens.recv()).await.unwrap();
    bounded(f.session.close_subscription(f.id)).await;
    assert!(opening.reply.is_closed());
    f.quiet().await;
    let (wire, reader) = f.watch(1).await;
    assert_eq!(f.batch().await, vec![line(1)]);
    send(&wire, &[line(3)]).await;
    f.quiet().await;
    bounded(f.session.close_subscription(f.id)).await;
    until(|| reader.is_finished()).await;
    f.append(&lines(2..=3));
    f.close().await;
});
scenario!(ack_gates_snapshot_and_burst, async {
    let mut f = Fixture::new(false, &lines(1..=9));
    let (events, receiver) = mpsc::channel(1);
    f.events = receiver;
    events
        .try_send(SessionEvent::SubscriptionCompleted { id: 999 })
        .unwrap();
    f.id = 123;
    let mut run = Box::pin(super::replay::run(
        (f.id, json!("replay")),
        CorrId::new().with_run(RUN),
        3,
        f.session.transport.clone(),
        events,
        false,
    ));
    let (wire, _) = tokio::select! {
        wire = f.accept() => wire,
        _ = run.as_mut() => panic!("replay completed before opening its subscription"),
    };
    pending(run.as_mut()).await;
    f.append(&[line(10)]); // Snapshot must wait for ack capacity.
    send(&wire, &lines(1..=10)).await;
    until(|| wire.capacity() == wire.max_capacity()).await;
    assert!(matches!(
        bounded(f.events.recv()).await,
        Some(SessionEvent::SubscriptionCompleted { id: 999 })
    ));
    let task = tokio::spawn(run);
    f.frames(&[json!(true)]).await;
    assert_eq!(f.batch().await, lines(8..=10));
    f.quiet().await;
    send(&wire, &[line(11)]).await;
    f.append(&[line(11)]);
    f.frames(&[line(11)]).await;
    f.quiet().await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let (_events, receiver) = mpsc::channel(1);
    f.events = receiver;
    f.close().await;
});

scenario!(
    prequeued_boundary_combines_snapshot_and_multichunk_catchup,
    async {
        let initial = large_lines(1..=40);
        let catchup = large_lines(41..=120);
        let mut f = Fixture::new(false, &[]);
        let (events, receiver) = mpsc::channel(1);
        f.events = receiver;
        events
            .try_send(SessionEvent::SubscriptionCompleted { id: 999 })
            .unwrap();
        f.id = 123;
        let decode = |values: &[Value]| {
            values
                .iter()
                .map(|value| gremlins::log_record::LogRecord::from_value(value).unwrap())
                .collect::<Vec<_>>()
        };
        let mut reads: Vec<_> = catchup
            .chunks(16)
            .map(|chunk| Ok((decode(chunk), false)))
            .collect();
        reads.push(Ok((decode(&[line(121), line(122)]), true)));
        let replay = super::replay::run(
            (f.id, json!("replay")),
            CorrId::new().with_run(RUN),
            20,
            f.session.transport.clone(),
            events,
            false,
        );
        let mut run = Box::pin(super::replay_reader::with_scripted(
            decode(&initial[20..]),
            reads,
            replay,
        ));
        let (wire, _) = tokio::select! {
            wire = f.accept() => wire,
            _ = run.as_mut() => panic!("replay completed before opening its subscription"),
        };
        pending(run.as_mut()).await;
        // Queue the boundary while acknowledgement backpressure prevents disk work.
        send(&wire, &[line(121)]).await;
        until(|| wire.capacity() == wire.max_capacity()).await;
        assert!(matches!(
            f.events.recv().await,
            Some(SessionEvent::SubscriptionCompleted { id: 999 })
        ));
        let task = tokio::spawn(run);
        f.frames(&[json!(true)]).await;
        let mut expected = initial[20..].to_vec();
        expected.extend(catchup);
        assert_eq!(f.batch().await, expected);
        assert_eq!(f.batch().await, vec![line(121)]);
        f.quiet().await;
        send(&wire, &[terminal(), json!({"type":"watch_ended"})]).await;
        f.frames(&[terminal(), json!("completed")]).await;
        task.await.unwrap();
        f.session.close().await;
        f.cleanup.remove();
    }
);
