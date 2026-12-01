//! Chat policy exercised through the real session and an in-memory transport.
use super::{
    stream::Opened,
    transport::{BoxFuture, ReplyEnvelope, SessionTransport, TransportState},
    DaemonSession, Execution, SessionEvent, SessionRequest,
};
use gremlins_magic_bus::EventKind;
use serde_json::{json, Value};
use std::{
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
    Release(Execution),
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
    requests: mpsc::UnboundedSender<Request>,
    opens: mpsc::UnboundedSender<Opening>,
    operations: mpsc::UnboundedSender<Operation>,
    closed: AtomicBool,
    before_write: Mutex<Option<oneshot::Receiver<()>>>,
    write_entered: tokio::sync::Notify,
}
impl SessionTransport for FakeTransport {
    fn state(&self) -> BoxFuture<'_, TransportState> {
        Box::pin(async {
            TransportState {
                session_id: "owner".into(),
                retired: false,
            }
        })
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
            // Epoch retirement belongs to DaemonSession, not this fake.
            request["session_id"] = json!("owner");
            let (tx, rx) = oneshot::channel();
            self.requests
                .send((request, tx))
                .map_err(|_| "requests closed")?;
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
    fn enqueue_input(
        self: Arc<Self>,
        execution: Execution,
        command: Value,
    ) -> BoxFuture<'static, Result<BoxFuture<'static, Result<Value, String>>, String>> {
        Box::pin(async move {
            let (reply, rx) = oneshot::channel();
            self.operations
                .send(Operation::Input {
                    execution,
                    command,
                    reply,
                })
                .map_err(|_| "operations closed")?;
            Ok(
                Box::pin(async move { rx.await.map_err(|_| "input lost".to_owned())? })
                    as BoxFuture<'static, _>,
            )
        })
    }
    fn release_input(&self, execution: Execution) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.operations.send(Operation::Release(execution)).unwrap();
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
    sender: mpsc::Sender<Value>,
    task: tokio::task::AbortHandle,
}
impl std::ops::Deref for Reader {
    type Target = mpsc::Sender<Value>;

    fn deref(&self) -> &Self::Target {
        &self.sender
    }
}
impl Reader {
    async fn completed(&self) {
        bounded(async {
            while !self.task.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await;
    }
}
impl Opening {
    fn accept(self, run: &str, replay: bool) -> Reader {
        self.accept_buffered(run, replay, Vec::new())
    }
    fn accept_buffered(self, run: &str, replay: bool, frames: Vec<Value>) -> Reader {
        assert_eq!(self.session, "owner");
        assert_eq!(
            self.request,
            json!({"op":"watch", "scope":"run", "id":run, "replay":replay})
        );
        let (tx, rx) = mpsc::channel(16);
        for frame in frames {
            tx.try_send(frame).unwrap();
        }
        let task = tokio::spawn(std::future::pending());
        let reader = Reader {
            sender: tx,
            task: task.abort_handle(),
        };
        self.reply.send(Ok((rx, task))).unwrap();
        reader
    }
}
struct Fixture {
    transport: Arc<FakeTransport>,
    session: Arc<DaemonSession>,
    requests: mpsc::UnboundedReceiver<Request>,
    opens: mpsc::UnboundedReceiver<Opening>,
    operations: mpsc::UnboundedReceiver<Operation>,
    events: mpsc::Receiver<SessionEvent>,
}
impl Fixture {
    fn new() -> Self {
        let (requests_tx, requests) = mpsc::unbounded_channel();
        let (opens_tx, opens) = mpsc::unbounded_channel();
        let (operations_tx, operations) = mpsc::unbounded_channel();
        let transport = Arc::new(FakeTransport {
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
    async fn event(&mut self) -> SessionEvent {
        bounded(self.events.recv()).await.unwrap()
    }
    async fn raw(&mut self) -> Value {
        let SessionEvent::Raw(frame) = self.event().await else {
            unreachable!()
        };
        frame
    }
    fn no_events(&mut self) {
        assert!(self.events.try_recv().is_err());
    }
    async fn chunk(&mut self, reader: &mpsc::Sender<Value>, run: &str, turn: &str) {
        reader
            .send(json!({"type":"stream_chunk", "text":"early", "run_id":run,
            "stage_type":"agent", "stage_run_id":"execution", "correlation_turn":turn,
            "turn":"lower-priority", "chat_turn":"lowest-priority"}))
            .await
            .unwrap();
        let SessionEvent::Chat((event, actual_turn, execution)) = self.event().await else {
            unreachable!()
        };
        assert!(matches!(event, EventKind::StreamChunk { text } if text == "early"));
        assert_eq!(actual_turn.as_deref(), Some(turn));
        let Some(super::ChatRoute::Execution(execution)) = execution else {
            panic!("expected execution route")
        };
        assert_eq!(execution.run_id, run);
        assert_eq!(execution.stage_run_id, "execution");
        assert_eq!(execution.nonce, 0);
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
    for kind in ["lagged", "history_gap"] {
        reader
            .send(json!({"type":kind, "run_id":"other", "turn":"stale"}))
            .await
            .unwrap();
        assert!(matches!(f.event().await,
            SessionEvent::Chat((EventKind::SystemWarning { .. }, None,
                Some(super::ChatRoute::Discontinuity { run_id }))) if run_id == "reserved"));
    }
    reader
        .send(json!({"type":"done", "run_id":"other", "text":"foreign"}))
        .await
        .unwrap();
    reader
        .send(
            json!({"type":"stream_chunk", "text":"fallback", "run_id":"reserved",
        "turn":"one"}),
        )
        .await
        .unwrap();
    assert!(matches!(f.event().await,
        SessionEvent::Chat((EventKind::StreamChunk { text }, Some(turn), _))
        if text == "fallback" && turn == "one"));
    assert!(!first.is_finished());
    ack(reply, "reserved");
    let response = bounded(first).await.unwrap().unwrap();
    assert!(response.get("__client_reply_order").is_none());
    let identity = f.raw().await;
    assert_eq!(identity["epoch"], 0);
    assert_eq!(identity["id"], "reserved");
    let second = tokio::spawn(
        f.session
            .submit_chat_request(async { json!({"message":"hello"}) }),
    );
    let (request, reply) = bounded(f.requests.recv()).await.unwrap();
    assert_eq!(request["op"], "chat");
    assert_eq!(request["session_id"], "owner");
    let turn = request["turn"].as_str().unwrap();
    assert!(!turn.is_empty());
    f.chunk(&reader, "reserved", turn).await;
    ack(reply, "reserved");
    bounded(second).await.unwrap().unwrap();
    assert!(f.opens.try_recv().is_err());
    f.session.close().await;
    assert!(reader.is_closed());
    reader.completed().await;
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
    old.send(json!({"type":"stream_chunk", "text":"obsolete", "run_id":"reserved"}))
        .await
        .unwrap();
    ack(reply, "confirmed");
    // Even a full event queue must not keep the retired reader alive.
    bounded(old.closed()).await;
    old.completed().await;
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
    fresh.completed().await;
}

#[tokio::test]
async fn clear_retires_pending_and_unpolled_submits_and_failed_replacement_can_retry() {
    let mut f = Fixture::new();
    let held = f.submit("held");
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
    assert!(bounded(held).await.is_err());
    assert!(f.requests.try_recv().is_err());
    assert!(f.opens.try_recv().is_err());
    f.no_events();
    let fresh = tokio::spawn(f.submit("fresh"));
    let reader = bounded(f.opens.recv()).await.unwrap().accept("next", false);
    ack(f.request("fresh").await, "next");
    bounded(fresh).await.unwrap().unwrap();
    // The failed replacement and successful retry each retire an epoch.
    assert_eq!(f.raw().await["epoch"], 2);
    f.session.close().await;
    assert!(reader.is_closed());
}

#[tokio::test]
async fn pending_watch_subscription_can_be_cancelled() {
    for close_session in [false, true] {
        let mut f = Fixture::new();
        let id = f
            .session
            .open_watch_async(json!("pending"), "run".into(), None, None);
        let opening = bounded(f.opens.recv()).await.unwrap();
        assert!(!opening.reply.is_closed());
        if close_session {
            bounded(f.session.close()).await;
            assert!(f.transport.closed.load(Ordering::SeqCst));
        } else {
            bounded(f.session.close_subscription(id)).await;
        }
        assert!(opening.reply.is_closed());
        f.no_events();
        bounded(f.session.close()).await;
    }
}

#[tokio::test]
async fn watch_open_notification_precedes_buffered_frame() {
    let mut f = Fixture::new();
    let id = f
        .session
        .open_watch_async(json!("watch"), "run".into(), None, None);
    let opening = bounded(f.opens.recv()).await.unwrap();
    // Keep notification delivery blocked while the handshake returns buffered data.
    for _ in 0..f.events.max_capacity() {
        f.session
            .sender
            .try_send(SessionEvent::Raw(json!({"type":"filler"})))
            .unwrap();
    }
    let frame = json!({"type":"stream_chunk", "run_id":"run", "text":"buffered"});
    let reader = opening.accept_buffered("run", true, vec![frame.clone()]);
    for _ in 0..f.events.max_capacity() {
        assert_eq!(f.raw().await, json!({"type":"filler"}));
    }
    assert!(matches!(f.event().await,
        SessionEvent::SubscriptionOpened { id: actual, tag, result: Ok(()) }
        if actual == id && tag == json!("watch")));
    assert!(matches!(f.event().await,
        SessionEvent::Subscription { id: actual, frame: actual_frame }
        if actual == id && actual_frame == frame));
    bounded(f.session.close_subscription(id)).await;
    bounded(reader.closed()).await;
    reader.completed().await;
    bounded(f.session.close()).await;
}

#[tokio::test]
async fn subscription_handshake_errors() {
    let mut f = Fixture::new();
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
async fn release_input_follows_enqueue_without_waiting_for_final_receipt() {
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
    f.session.release_input(execution.clone());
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
    let Some(Operation::Release(released)) = bounded(f.operations.recv()).await else {
        panic!("expected release")
    };
    assert_eq!(released, execution);
    reply.send(Err("stale execution".into())).unwrap();
    let SessionEvent::Request { tag, result } = f.event().await else {
        unreachable!()
    };
    assert_eq!(tag, json!("input"));
    assert_eq!(result, Err("stale execution".into()));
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
        let (operation, control, expected) = match tag {
            0 => (
                SessionRequest::Definition { id: "agent".into() },
                true,
                json!({"op":"definition", "id":"agent"}),
            ),
            1 => (
                SessionRequest::CancelChat {
                    turn: Some("turn".into()),
                    mode: "interrupt".into(),
                },
                false,
                json!({"op":"cancel_chat", "turn":"turn", "mode":"interrupt"}),
            ),
            2 => (
                SessionRequest::SetModel {
                    model: "model".into(),
                },
                true,
                json!({"op":"model", "model":"model"}),
            ),
            3 => (SessionRequest::List, true, json!({"op":"ls"})),
            _ => (SessionRequest::Model, false, json!({"op":"chat_model"})),
        };
        f.session.request_async(json!(tag), operation);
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
async fn retirement_waits_for_a_held_wire_write_before_replacing_chat() {
    let mut f = Fixture::new();
    let (release, held) = oneshot::channel();
    *f.transport.before_write.lock().unwrap() = Some(held);
    let prompt = tokio::spawn(f.submit("held-write"));
    let reader = bounded(f.opens.recv())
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
    ack(reply, "obsolete");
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
    assert!(reader.is_closed());
    assert_eq!(f.session.chat_run_id().await, "next");
    f.no_events();
    assert!(f.opens.try_recv().is_err());
    assert!(
        f.requests.try_recv().is_err(),
        "stale prompt reached replacement chat"
    );
    f.session.close().await;
}
