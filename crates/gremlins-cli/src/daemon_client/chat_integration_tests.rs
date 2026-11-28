//! Chat policy exercised through the real session and an in-memory transport.
use super::{
    stream::Opened,
    transport::{BoxFuture, ReplyEnvelope, SessionTransport, TransportState},
    DaemonSession, Execution, SessionEvent, SessionRequest,
};
use gremlins_magic_bus::EventKind;
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    future::Future,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};

type Request = (Value, oneshot::Sender<Result<ReplyEnvelope, String>>);
enum Operation {
    Request {
        control: bool,
        request: Value,
        reply: oneshot::Sender<Result<Value, String>>,
    },
    Input {
        execution: Execution,
        command: Value,
        reply: oneshot::Sender<Result<Value, String>>,
    },
}
struct FakeTransport {
    state: Mutex<TransportState>,
    requests: mpsc::UnboundedSender<Request>,
    opens: mpsc::UnboundedSender<Opening>,
    operations: mpsc::UnboundedSender<Operation>,
    closed: AtomicBool,
    before_write: Mutex<Option<oneshot::Receiver<()>>>,
    write_entered: tokio::sync::Notify,
}
impl SessionTransport for FakeTransport {
    fn state(&self) -> BoxFuture<'_, TransportState> {
        Box::pin(async { self.state.lock().unwrap().clone() })
    }
    fn send(
        &self,
        mut request: Value,
        _epoch: u64,
    ) -> BoxFuture<'_, Result<ReplyEnvelope, String>> {
        Box::pin(async move {
            let held = self.before_write.lock().unwrap().take();
            self.write_entered.notify_one();
            if let Some(held) = held {
                let _ = held.await;
            }
            let rx = {
                let state = self.state.lock().unwrap();
                // Epoch retirement belongs to DaemonSession, not this fake.
                if state.retired || self.closed.load(Ordering::SeqCst) {
                    return Err("retired session epoch".into());
                }
                request["session_id"] = state.session_id.clone().into();
                let (tx, rx) = oneshot::channel();
                self.requests
                    .send((request, tx))
                    .map_err(|_| "requests closed")?;
                rx
            };
            rx.await.map_err(|_| "connection lost".to_owned())?
        })
    }
    fn open_subscription(
        &self,
        session: String,
        request: Value,
    ) -> BoxFuture<'_, Result<Opened, String>> {
        Box::pin(async move {
            let (reply, rx) = oneshot::channel();
            self.opens
                .send(Opening {
                    session,
                    request,
                    reply,
                })
                .map_err(|_| "opens closed")?;
            rx.await.map_err(|_| "opening lost".to_owned())?
        })
    }
    fn request(&self, control: bool, request: Value) -> BoxFuture<'_, Result<Value, String>> {
        Box::pin(async move {
            let (reply, rx) = oneshot::channel();
            self.operations
                .send(Operation::Request {
                    control,
                    request,
                    reply,
                })
                .map_err(|_| "operations closed")?;
            rx.await.map_err(|_| "request lost".to_owned())?
        })
    }
    fn input(&self, execution: Execution, command: Value) -> BoxFuture<'_, Result<Value, String>> {
        Box::pin(async move {
            let (reply, rx) = oneshot::channel();
            self.operations
                .send(Operation::Input {
                    execution,
                    command,
                    reply,
                })
                .map_err(|_| "operations closed")?;
            rx.await.map_err(|_| "input lost".to_owned())?
        })
    }
    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {
            self.closed.store(true, Ordering::SeqCst);
        })
    }
}
struct Opening {
    session: String,
    request: Value,
    reply: oneshot::Sender<Result<Opened, String>>,
}
struct Reader {
    tx: mpsc::Sender<Value>,
    alive: Arc<AtomicBool>,
}
struct Alive(Arc<AtomicBool>);
impl Drop for Alive {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}
impl Opening {
    fn accept(self, run: &str, replay: bool) -> Reader {
        assert_eq!(self.session, "owner");
        assert_eq!(
            self.request,
            json!({"op":"watch", "scope":"run", "id":run, "replay":replay})
        );
        let (tx, rx) = mpsc::channel(16);
        let alive = Arc::new(AtomicBool::new(true));
        let guard = Alive(alive.clone());
        let task = tokio::spawn(async move {
            let _guard = guard;
            std::future::pending::<()>().await;
        });
        self.reply.send(Ok((rx, task))).unwrap();
        Reader { tx, alive }
    }
}
struct Fixture {
    transport: Arc<FakeTransport>,
    session: Arc<DaemonSession>,
    requests: mpsc::UnboundedReceiver<Request>,
    opens: mpsc::UnboundedReceiver<Opening>,
    operations: mpsc::UnboundedReceiver<Operation>,
    events: mpsc::Receiver<SessionEvent>,
    pending: VecDeque<SessionEvent>,
}
impl Fixture {
    fn new() -> Self {
        let (requests_tx, requests) = mpsc::unbounded_channel();
        let (opens_tx, opens) = mpsc::unbounded_channel();
        let (operations_tx, operations) = mpsc::unbounded_channel();
        let transport = Arc::new(FakeTransport {
            state: Mutex::new(TransportState {
                session_id: "owner".into(),
                retired: false,
            }),
            requests: requests_tx,
            opens: opens_tx,
            operations: operations_tx,
            closed: AtomicBool::new(false),
            before_write: Mutex::new(None),
            write_entered: tokio::sync::Notify::new(),
        });
        let mut session = DaemonSession::from_transport(transport.clone(), "reserved".into());
        let events = session.take_events();
        Self {
            transport,
            session: Arc::new(session),
            requests,
            opens,
            operations,
            events,
            pending: VecDeque::new(),
        }
    }
    fn submit(&self, turn: &str) -> impl Future<Output = Result<Value, String>> + Send + 'static {
        let request = json!({"op":"chat", "message":"hello", "turn":turn});
        self.session.submit_chat_request(async move { request })
    }
    async fn request(&mut self, turn: &str) -> oneshot::Sender<Result<ReplyEnvelope, String>> {
        let (request, reply) = bounded(self.requests.recv()).await.unwrap();
        assert_eq!(
            request,
            json!({"op":"chat", "message":"hello", "turn":turn, "session_id":"owner"})
        );
        reply
    }
    async fn event(&mut self, matches: impl Fn(&SessionEvent) -> bool) -> SessionEvent {
        if let Some(index) = self.pending.iter().position(&matches) {
            return self.pending.remove(index).unwrap();
        }
        loop {
            let event = bounded(self.events.recv()).await.unwrap();
            if matches(&event) {
                return event;
            }
            self.pending.push_back(event);
        }
    }
    async fn raw(&mut self) -> Value {
        let SessionEvent::Raw(frame) = self.event(|e| matches!(e, SessionEvent::Raw(_))).await
        else {
            unreachable!()
        };
        frame
    }
    fn no_events(&mut self) {
        assert!(self.pending.is_empty());
        assert!(self.events.try_recv().is_err());
    }
    async fn chunk(&mut self, reader: &Reader, run: &str, turn: &str) {
        reader
            .tx
            .send(json!({"type":"stream_chunk", "text":"early", "run_id":run,
            "stage_type":"agent", "stage_run_id":"execution", "correlation_turn":turn,
            "turn":"lower-priority", "chat_turn":"lowest-priority"}))
            .await
            .unwrap();
        let SessionEvent::Chat((event, actual_turn, execution)) =
            self.event(|e| matches!(e, SessionEvent::Chat(_))).await
        else {
            unreachable!()
        };
        assert!(matches!(event, EventKind::StreamChunk { text } if text == "early"));
        assert_eq!(actual_turn.as_deref(), Some(turn));
        let Some(super::ChatRoute::Execution(execution)) = execution else {
            panic!("expected execution route")
        };
        assert_eq!(execution.run_id, run);
        assert_eq!(execution.stage_run_id, "execution");
    }
    async fn clear(&mut self) {
        let session = self.session.clone();
        let clear = tokio::spawn(async move { session.clear().await });
        let Operation::Request {
            control,
            request,
            reply,
        } = bounded(self.operations.recv()).await.unwrap()
        else {
            panic!("expected replace_chat")
        };
        assert!(!control);
        assert_eq!(request, json!({"op":"replace_chat"}));
        reply
            .send(Ok(json!({"type":"ok", "chat_run_id":"next"})))
            .unwrap();
        bounded(clear).await.unwrap().unwrap();
    }
}
async fn bounded<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(3), future)
        .await
        .expect("test timed out")
}
fn ack(reply: oneshot::Sender<Result<ReplyEnvelope, String>>, run: &str) {
    reply.send(Ok(ReplyEnvelope {
        value: json!({"type":"ok", "enqueued":true, "session_id":"owner", "chat_run_id":run, "__client_reply_order":99}),
        order: 1,
    })).unwrap();
}

#[tokio::test]
async fn prompts_reuse_watch_and_deliver_output_before_ack() {
    let mut f = Fixture::new();
    let first = tokio::spawn(f.submit("one"));
    let reader = bounded(f.opens.recv())
        .await
        .unwrap()
        .accept("reserved", false);
    let reply = f.request("one").await;
    f.chunk(&reader, "reserved", "one").await;
    assert!(!first.is_finished());
    ack(reply, "reserved");
    let response = bounded(first).await.unwrap().unwrap();
    assert!(response.get("__client_reply_order").is_none());
    let identity = f.raw().await;
    assert_eq!(identity["epoch"], 0);
    assert_eq!(identity["id"], "reserved");
    let second = tokio::spawn(f.submit("two"));
    let reply = f.request("two").await;
    f.chunk(&reader, "reserved", "two").await;
    ack(reply, "reserved");
    bounded(second).await.unwrap().unwrap();
    assert!(f.opens.try_recv().is_err());
    f.session.close().await;
    assert!(!reader.alive.load(Ordering::SeqCst));
    assert!(f.transport.closed.load(Ordering::SeqCst));
}

#[tokio::test]
async fn changed_identity_cancels_old_output_before_waiting_for_queue_capacity() {
    let mut f = Fixture::new();
    let prompt = tokio::spawn(f.submit("one"));
    let old = bounded(f.opens.recv())
        .await
        .unwrap()
        .accept("reserved", false);
    let reply = f.request("one").await;
    for _ in 0..f.events.max_capacity() {
        f.session
            .sender
            .try_send(SessionEvent::Raw(json!({"type":"filler"})))
            .unwrap();
    }
    old.tx
        .send(json!({"type":"stream_chunk", "text":"obsolete", "run_id":"reserved"}))
        .await
        .unwrap();
    ack(reply, "confirmed");
    // Even a full event queue must not keep the retired reader alive.
    bounded(async {
        while old.alive.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await;
    loop {
        let event = bounded(f.events.recv()).await.unwrap();
        if matches!(event, SessionEvent::Raw(ref frame) if frame["type"] == "session_chat_run_identity")
        {
            break;
        }
    }
    let fresh = bounded(f.opens.recv())
        .await
        .unwrap()
        .accept("confirmed", true);
    bounded(prompt).await.unwrap().unwrap();
    f.chunk(&fresh, "confirmed", "one").await;
    f.no_events();
    f.session.close().await;
}

#[tokio::test]
async fn changed_run_retires_reader_before_opening_replay() {
    let mut f = Fixture::new();
    let prompt = tokio::spawn(f.submit("one"));
    let old = bounded(f.opens.recv())
        .await
        .unwrap()
        .accept("reserved", false);
    ack(f.request("one").await, "confirmed");
    let opening = bounded(f.opens.recv()).await.unwrap();
    assert!(!old.alive.load(Ordering::SeqCst));
    let reader = opening.accept("confirmed", true);
    bounded(prompt).await.unwrap().unwrap();
    assert_eq!(f.session.chat_run_id().await, "confirmed");
    let identity = f.raw().await;
    assert_eq!(identity["id"], "confirmed");
    assert_eq!(identity["epoch"], 0);
    f.chunk(&reader, "confirmed", "one").await;
    assert!(f.requests.try_recv().is_err());
    f.session.close().await;
}

#[tokio::test]
async fn lost_watch_connection_replays_without_resubmitting_prompt() {
    let mut f = Fixture::new();
    let prompt = tokio::spawn(f.submit("one"));
    let reader = bounded(f.opens.recv())
        .await
        .unwrap()
        .accept("reserved", false);
    ack(f.request("one").await, "reserved");
    bounded(prompt).await.unwrap().unwrap();
    f.chunk(&reader, "reserved", "one").await;
    drop(reader.tx);
    let opening = bounded(f.opens.recv()).await.unwrap();
    assert!(!reader.alive.load(Ordering::SeqCst));
    let recovered = opening.accept("reserved", true);
    f.chunk(&recovered, "reserved", "one").await;
    assert!(f.requests.try_recv().is_err());
    f.session.close().await;
}

#[tokio::test]
async fn retirement_cancels_reader_and_rejects_late_ack() {
    let mut f = Fixture::new();
    let prompt = tokio::spawn(f.submit("one"));
    let reader = bounded(f.opens.recv())
        .await
        .unwrap()
        .accept("reserved", false);
    let reply = f.request("one").await;
    let session = f.session.clone();
    let clearing = tokio::spawn(async move { session.clear().await });
    while !f.session.retired.load(Ordering::SeqCst) {
        tokio::task::yield_now().await;
    }
    ack(reply, "obsolete");
    let Operation::Request { request, reply, .. } = bounded(f.operations.recv()).await.unwrap()
    else {
        panic!("expected replacement")
    };
    assert_eq!(request["op"], "replace_chat");
    reply
        .send(Ok(json!({"type":"ok", "chat_run_id":"next"})))
        .unwrap();
    bounded(clearing).await.unwrap().unwrap();
    assert!(!reader.alive.load(Ordering::SeqCst));
    assert!(bounded(prompt).await.unwrap().is_err());
    assert_eq!(f.session.chat_run_id().await, "next");
    f.no_events();
    assert!(f.opens.try_recv().is_err());
    f.session.close().await;
}

#[tokio::test]
async fn held_submit_captures_epoch_before_clear_and_before_first_poll() {
    let mut f = Fixture::new();
    let held = f.submit("held");
    f.clear().await;
    assert!(bounded(held).await.is_err());
    assert!(f.requests.try_recv().is_err());
    assert!(f.opens.try_recv().is_err());
    f.no_events();
    let fresh = tokio::spawn(f.submit("fresh"));
    let reader = bounded(f.opens.recv()).await.unwrap().accept("next", false);
    ack(f.request("fresh").await, "next");
    bounded(fresh).await.unwrap().unwrap();
    assert_eq!(f.raw().await["epoch"], 1);
    f.session.close().await;
    assert!(!reader.alive.load(Ordering::SeqCst));
}

#[tokio::test]
async fn clear_interrupts_pending_chat_open_and_failed_replacement_can_retry() {
    let mut f = Fixture::new();
    let prompt = tokio::spawn(f.submit("pending"));
    let opening = bounded(f.opens.recv()).await.unwrap();
    let session = f.session.clone();
    let clearing = tokio::spawn(async move { session.clear().await });
    let Operation::Request { request, reply, .. } = bounded(f.operations.recv()).await.unwrap()
    else {
        panic!("expected replacement")
    };
    assert_eq!(request["op"], "replace_chat");
    assert!(opening.reply.is_closed());
    reply.send(Err("replacement failed".into())).unwrap();
    assert_eq!(
        bounded(clearing).await.unwrap().unwrap_err(),
        "replacement failed"
    );
    assert!(bounded(prompt).await.unwrap().is_err());
    assert!(f.session.retired.load(Ordering::SeqCst));
    assert!(bounded(f.submit("retired")).await.is_err());
    f.clear().await;
    assert!(!f.session.retired.load(Ordering::SeqCst));
    assert_eq!(f.session.chat_run_id().await, "next");
    assert!(f.requests.try_recv().is_err());
    f.no_events();
    f.session.close().await;
}

#[tokio::test]
async fn async_subscription_cancel_interrupts_pending_handshake() {
    let mut f = Fixture::new();
    let id = f
        .session
        .open_log_async(json!("log"), "run".into(), "stdout".into());
    let opening = bounded(f.opens.recv()).await.unwrap();
    bounded(f.session.close_subscription(id)).await;
    assert!(opening.reply.is_closed());
    assert!(!f.session.subscriptions.lock().unwrap().contains_key(&id));
    f.no_events();
    f.session.close().await;
}

#[tokio::test]
async fn async_subscription_reports_open_before_frames_and_reports_errors() {
    let mut f = Fixture::new();
    let id = f
        .session
        .open_log_async(json!("log"), "run".into(), "stdout".into());
    let opening = bounded(f.opens.recv()).await.unwrap();
    let (tx, rx) = mpsc::channel(2);
    tx.send(json!({"type":"log", "id":"run", "stream":"stdout", "offset":0, "line":"hello"}))
        .await
        .unwrap();
    opening
        .reply
        .send(Ok((rx, tokio::spawn(std::future::pending()))))
        .unwrap();
    assert!(matches!(bounded(f.events.recv()).await.unwrap(),
        SessionEvent::SubscriptionOpened { id: actual, tag, result: Ok(()) } if actual == id && tag == json!("log")));
    assert!(matches!(bounded(f.events.recv()).await.unwrap(),
        SessionEvent::Subscription { id: actual, .. } if actual == id));
    bounded(f.session.close_subscription(id)).await;
    let failed = f
        .session
        .open_watch_async(json!("bad"), "run".into(), None, None);
    bounded(f.opens.recv())
        .await
        .unwrap()
        .reply
        .send(Err("denied".into()))
        .unwrap();
    assert!(matches!(bounded(f.events.recv()).await.unwrap(),
        SessionEvent::SubscriptionOpened { id, tag, result: Err(error) } if id == failed && tag == json!("bad") && error == "denied"));
    f.session.close().await;
    f.no_events();
}

#[tokio::test]
async fn typed_input_preserves_exact_execution_and_reports_errors() {
    let mut f = Fixture::new();
    let execution = Execution {
        run_id: "run".into(),
        stage_run_id: "stage".into(),
        nonce: 42,
    };
    let command = json!({"type":"text", "text":"hello"});
    f.session.request_async(
        json!("input"),
        SessionRequest::Input {
            execution: execution.clone(),
            command: command.clone(),
        },
    );
    let Operation::Input {
        execution: actual,
        command: actual_command,
        reply,
    } = bounded(f.operations.recv()).await.unwrap()
    else {
        panic!("expected input")
    };
    assert_eq!(actual, execution);
    assert_eq!(actual_command, command);
    reply.send(Err("stale execution".into())).unwrap();
    let SessionEvent::Request { tag, result } =
        f.event(|e| matches!(e, SessionEvent::Request { .. })).await
    else {
        unreachable!()
    };
    assert_eq!(tag, json!("input"));
    assert_eq!(result, Err("stale execution".into()));
    f.session.close().await;
}

#[tokio::test]
async fn missing_turn_is_generated_at_the_session_boundary() {
    let mut f = Fixture::new();
    let submit = f
        .session
        .submit_chat_request(async { json!({"message":"hello"}) });
    let prompt = tokio::spawn(submit);
    let _reader = bounded(f.opens.recv())
        .await
        .unwrap()
        .accept("reserved", false);
    let (request, reply) = bounded(f.requests.recv()).await.unwrap();
    assert_eq!(request["op"], "chat");
    assert_eq!(request["session_id"], "owner");
    assert!(!request["turn"].as_str().unwrap().is_empty());
    ack(reply, "reserved");
    bounded(prompt).await.unwrap().unwrap();
    f.session.close().await;
}

#[tokio::test]
async fn bounded_events_preserve_request_results_across_a_full_queue() {
    let mut f = Fixture::new();
    let capacity = f.events.max_capacity();
    assert!(
        capacity > 0 && capacity <= 4096,
        "unexpected event capacity: {capacity}"
    );
    let count = capacity + 1;
    // Leave the consumer idle while completing more requests than the queue holds.
    for tag in 0..count {
        f.session.request_async(json!(tag), SessionRequest::Model);
        let Operation::Request { reply, .. } = bounded(f.operations.recv()).await.unwrap() else {
            panic!("expected request")
        };
        reply.send(Ok(json!({"type":"ok"}))).unwrap();
    }
    let mut seen = vec![false; count];
    for _ in 0..count {
        let SessionEvent::Request { tag, result } = bounded(f.events.recv()).await.unwrap() else {
            panic!("expected request result")
        };
        assert_eq!(result.unwrap(), json!({"type":"ok"}));
        let tag = tag.as_u64().unwrap() as usize;
        assert!(!seen[tag], "duplicate result");
        seen[tag] = true;
    }
    assert!(seen.into_iter().all(|seen| seen));
    f.session.close().await;
}

#[tokio::test]
async fn typed_requests_route_to_transport_and_preserve_result_tags() {
    let mut f = Fixture::new();
    for (control, operation, expected) in [
        (true, SessionRequest::List, json!({"op":"ls"})),
        (false, SessionRequest::Model, json!({"op":"chat_model"})),
        (
            true,
            SessionRequest::Definition { id: "run".into() },
            json!({"op":"definition","id":"run"}),
        ),
        (
            false,
            SessionRequest::CancelChat {
                turn: Some("turn".into()),
                mode: "interrupt".into(),
            },
            json!({"op":"cancel_chat","turn":"turn","mode":"interrupt"}),
        ),
        (
            true,
            SessionRequest::SetModel {
                model: "test".into(),
            },
            json!({"op":"model","model":"test"}),
        ),
    ] {
        let tag = json!({"control":control});
        f.session.request_async(tag.clone(), operation);
        let Operation::Request {
            control: actual,
            request,
            reply,
        } = bounded(f.operations.recv()).await.unwrap()
        else {
            panic!("expected request")
        };
        assert_eq!(actual, control);
        assert_eq!(request, expected);
        reply.send(Ok(json!({"type":"ok"}))).unwrap();
        let SessionEvent::Request {
            tag: actual,
            result,
        } = f.event(|e| matches!(e, SessionEvent::Request { .. })).await
        else {
            unreachable!()
        };
        assert_eq!(actual, tag);
        assert_eq!(result.unwrap(), json!({"type":"ok"}));
    }
    f.session.close().await;
}

#[tokio::test]
async fn retirement_waits_for_a_held_wire_write_before_replacing_chat() {
    let mut f = Fixture::new();
    let (release, held) = oneshot::channel();
    *f.transport.before_write.lock().unwrap() = Some(held);
    let prompt = tokio::spawn(f.submit("held-write"));
    let _reader = bounded(f.opens.recv())
        .await
        .unwrap()
        .accept("reserved", false);
    bounded(f.transport.write_entered.notified()).await;
    let session = f.session.clone();
    let clearing = tokio::spawn(async move { session.clear().await });
    bounded(async {
        while !f.session.retired.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(
        f.operations.try_recv().is_err(),
        "replacement overtook a pending write"
    );
    assert!(f.requests.try_recv().is_err());
    release.send(()).unwrap();
    let reply = f.request("held-write").await;
    assert!(
        f.operations.try_recv().is_err(),
        "replacement overtook the old request"
    );
    ack(reply, "reserved");
    assert!(bounded(prompt).await.unwrap().is_err());
    let Operation::Request { request, reply, .. } = bounded(f.operations.recv()).await.unwrap()
    else {
        panic!("expected replacement")
    };
    assert_eq!(request["op"], "replace_chat");
    reply
        .send(Ok(json!({"type":"ok", "chat_run_id":"next"})))
        .unwrap();
    bounded(clearing).await.unwrap().unwrap();
    assert!(
        f.requests.try_recv().is_err(),
        "stale prompt reached replacement chat"
    );
    f.session.close().await;
}

#[tokio::test]
async fn idle_session_log_consumer_stays_bounded_and_receives_lag() {
    let mut f = Fixture::new();
    let session = f.session.clone();
    let subscribing =
        tokio::spawn(async move { session.open_log("run".into(), "stdout".into()).await });
    let opening = bounded(f.opens.recv()).await.unwrap();
    assert_eq!(
        opening.request,
        json!({"op":"log", "id":"run", "stream":"stdout", "follow":true, "replay":true})
    );
    let (tx, rx) = mpsc::channel(16);
    let reader = tokio::spawn(std::future::pending());
    opening.reply.send(Ok((rx, reader))).unwrap();
    let id = bounded(subscribing).await.unwrap().unwrap();
    let count = 8192;
    bounded(async {
        for offset in 0..count {
            tx.send(json!({"type":"log", "id":"run", "stream":"stdout", "offset":offset, "line":format!("line-{offset}")})).await.unwrap();
        }
        tx.send(json!({"type":"log_completed", "id":"run", "stream":"stdout"})).await.unwrap();
    }).await;
    // The producer finishes despite an idle consumer, with every boundary bounded.
    assert_eq!(f.events.len(), f.events.max_capacity());
    let mut lines = 0;
    let mut lagged = false;
    bounded(async {
        loop {
            let SessionEvent::Subscription { id: actual, frame } = f.events.recv().await.unwrap()
            else {
                panic!("expected subscription output")
            };
            assert_eq!(actual, id);
            match frame["type"].as_str().unwrap() {
                "log" => lines += 1,
                "lagged" => lagged = true,
                "log_completed" => break,
                other => panic!("unexpected frame {other}"),
            }
        }
    })
    .await;
    assert!(lagged, "consumer loss must be explicit");
    assert!(
        lines < count / 2,
        "an unbounded relay retained {lines} lines"
    );
    assert!(f.opens.try_recv().is_err(), "completion reopened log");
    f.session.close().await;
}
