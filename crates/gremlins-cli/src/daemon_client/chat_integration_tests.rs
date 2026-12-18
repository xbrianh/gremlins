//! Chat policy exercised through the real session and an in-memory transport.
use super::{
    test_transport::{bounded, FakeTransport, Opening, Operation, Request},
    transport::ReplyEnvelope,
    DaemonSession, Execution, SessionEvent, SessionRequest,
};
use gremlins::events::{CorrId, EventKind};
use serde_json::{json, Value};
use std::{
    future::Future,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
};
use tokio::sync::{mpsc, oneshot};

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
    fn accept(self, run: &str) -> Reader {
        assert_eq!(self.session, "owner");
        assert_eq!(
            self.request,
            json!({"op":"watch", "corr":gremlins::events::CorrId::new().with_run(run).to_string()})
        );
        let (tx, rx) = mpsc::channel(16);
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
            session_id: "owner",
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
            .send(
                json!({"ts":1, "seq":1, "corr_id":format!("r:{run}:x:execution:q:{turn}:y:agent"),
                "event":{"type":"stream_chunk", "text":"early"}}),
            )
            .await
            .unwrap();
        let SessionEvent::Chat((event, actual_turn, execution, context)) = self.event().await
        else {
            unreachable!()
        };
        assert!(matches!(event, EventKind::StreamChunk { text } if text == "early"));
        assert_eq!(actual_turn.as_deref(), Some(turn));
        let context = context.unwrap();
        assert_eq!(
            context.corr_id.to_string(),
            format!("r:{run}:x:execution:q:{turn}:y:agent")
        );
        assert_eq!(context.context, gremlins::events::EventContext::default());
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
fn ack(reply: oneshot::Sender<Result<ReplyEnvelope, String>>, run: &str) {
    reply.send(Ok(ReplyEnvelope {
        value: json!({"type":"ok", "enqueued":true, "session_id":"owner", "chat_run_id":run, "__client_reply_order":99}),
        order: 1,
    })).unwrap();
}

#[tokio::test]
async fn empty_wake_skips_enqueue_confirmation_only_for_wake_requests() {
    let mut f = Fixture::new();
    let wake = tokio::spawn(
        f.session
            .submit_chat_request(async { json!({"wake":true, "turn":"wake-one"}) }),
    );
    let _reader = bounded(f.opens.recv()).await.unwrap().accept("reserved");
    let (request, reply) = bounded(f.requests.recv()).await.unwrap();
    assert_eq!(request["wake"], true);
    let empty = || ReplyEnvelope {
        value: json!({"type":"ok", "started":false, "__client_reply_order":99}),
        order: 1,
    };
    reply.send(Ok(empty())).unwrap();
    assert_eq!(
        bounded(wake).await.unwrap().unwrap(),
        json!({"type":"ok", "started":false})
    );
    f.no_events();

    let prompt = tokio::spawn(f.submit("ordinary"));
    f.request("ordinary").await.send(Ok(empty())).unwrap();
    assert_eq!(
        bounded(prompt).await.unwrap().unwrap_err(),
        "unexpected session_chat enqueue acknowledgment"
    );
    f.session.close().await;
}

#[tokio::test]
async fn prompts_reuse_watch_and_deliver_output_before_ack() {
    let mut f = Fixture::new();
    let first = tokio::spawn(f.submit("one"));
    let reader = bounded(f.opens.recv()).await.unwrap().accept("reserved");
    let reply = f.request("one").await;
    f.chunk(&reader, "reserved", "one").await;
    for kind in ["lagged", "reconnected"] {
        reader
            .send(json!({"type":kind, "message":"live events were not shown", "run_id":"other", "turn":"stale"}))
            .await
            .unwrap();
        assert!(matches!(f.event().await,
            SessionEvent::Chat((EventKind::SystemWarning { .. }, None,
                Some(super::ChatRoute::Discontinuity { run_id }), None)) if run_id == "reserved"));
    }
    reader
        .send(json!({"ts":1, "seq":1, "corr_id":"r:other", "event":{"type":"stream_chunk", "text":"foreign"}}))
        .await
        .unwrap();
    reader
        .send(json!({"ts":1, "seq":1, "corr_id":"r:reserved:q:one",
                "event":{"type":"stream_chunk", "text":"fallback"}}))
        .await
        .unwrap();
    assert!(matches!(f.event().await,
        SessionEvent::Chat((EventKind::StreamChunk { text }, Some(turn), _, Some(_)))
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
async fn turnless_background_events_follow_current_run_across_retirement() {
    let mut f = Fixture::new();
    let prompt = tokio::spawn(f.submit("one"));
    let old = bounded(f.opens.recv()).await.unwrap().accept("reserved");
    let reply = f.request("one").await;
    let started = json!({"type":"background_started", "id":"bg-1",
        "command":"sleep 30", "pgid":123});
    let exited = json!({"type":"background_exited", "id":"bg-1",
        "command":"sleep 30", "state":"stopped", "duration_secs":2.5});
    // Both kinds are delivered before a prompt acknowledgment, with no turn.
    for payload in [&started, &exited] {
        old.send(json!({"ts":1, "seq":1, "corr_id":"r:reserved", "event":payload}))
            .await
            .unwrap();
        let SessionEvent::Chat((event, turn, route, context)) = f.event().await else {
            panic!("expected background chat event")
        };
        assert_eq!(serde_json::to_value(event).unwrap(), *payload);
        assert!(turn.is_none());
        assert!(route.is_none());
        assert_eq!(context.unwrap().corr_id.to_string(), "r:reserved");
    }
    ack(reply, "confirmed");
    assert_eq!(f.raw().await["id"], "confirmed");
    let fresh = bounded(f.opens.recv()).await.unwrap().accept("confirmed");
    bounded(prompt).await.unwrap().unwrap();
    for payload in [&started, &exited] {
        // A stale record on the new reader must also be discarded. The following
        // current record is an ordered barrier, so no timing-based assertion.
        fresh
            .send(json!({"ts":1, "seq":3, "corr_id":"r:reserved", "event":payload}))
            .await
            .unwrap();
        fresh
            .send(json!({"ts":1, "seq":4, "corr_id":"r:confirmed", "event":payload}))
            .await
            .unwrap();
        let SessionEvent::Chat((event, turn, route, context)) = f.event().await else {
            panic!("expected current background chat event")
        };
        assert_eq!(serde_json::to_value(event).unwrap(), *payload);
        assert!(turn.is_none());
        assert!(route.is_none());
        assert_eq!(context.unwrap().corr_id.to_string(), "r:confirmed");
    }
    f.no_events();
    f.session.close().await;
    fresh.completed().await;
}

#[tokio::test]
async fn changed_identity_cancels_old_output_before_waiting_for_queue_capacity() {
    let mut f = Fixture::new();
    let prompt = tokio::spawn(f.submit("one"));
    let old = bounded(f.opens.recv()).await.unwrap().accept("reserved");
    let reply = f.request("one").await;
    for _ in 0..f.events.max_capacity() {
        f.session
            .sender
            .try_send(SessionEvent::Raw(json!({"type":"filler"})))
            .unwrap();
    }
    old.send(json!({"ts":1, "seq":1, "corr_id":"r:reserved", "event":{"type":"stream_chunk", "text":"obsolete"}}))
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
    let fresh = bounded(f.opens.recv()).await.unwrap().accept("confirmed");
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
    let reader = bounded(f.opens.recv()).await.unwrap().accept("next");
    ack(f.request("fresh").await, "next");
    bounded(fresh).await.unwrap().unwrap();
    // The failed replacement and successful retry each retire an epoch.
    assert_eq!(f.raw().await["epoch"], 2);
    f.session.close().await;
    assert!(reader.is_closed());
}

#[tokio::test]
async fn subscription_handshake_cancellation_ordering_and_errors() {
    let mut f = Fixture::new();
    let id = f
        .session
        .open_watch_async(json!("watch"), CorrId::new().with_run("run"));
    let opening = bounded(f.opens.recv()).await.unwrap();
    bounded(f.session.close_subscription(id)).await;
    assert!(opening.reply.is_closed());
    assert!(!f.session.subscriptions.lock().unwrap().contains_key(&id));
    f.no_events();

    let id = f
        .session
        .open_watch_async(json!("watch"), CorrId::new().with_run("run"));
    let opening = bounded(f.opens.recv()).await.unwrap();
    let (tx, rx) = mpsc::channel(2);
    tx.send(json!({"ts":1, "seq":1, "corr_id":"r:run", "event":{"type":"stream_chunk", "text":"hello"}}))
        .await
        .unwrap();
    opening
        .reply
        .send(Ok((rx, tokio::spawn(std::future::pending()))))
        .unwrap();
    assert!(matches!(bounded(f.events.recv()).await.unwrap(),
        SessionEvent::SubscriptionOpened { id: actual, tag, result: Ok(()) } if actual == id && tag == json!("watch")));
    assert!(matches!(bounded(f.events.recv()).await.unwrap(),
        SessionEvent::Subscription { id: actual, .. } if actual == id));
    bounded(f.session.close_subscription(id)).await;
    let failed = f
        .session
        .open_watch_async(json!("bad"), CorrId::new().with_run("run"));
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
async fn log_level_control_requests_preserve_json_and_report_errors() {
    let mut f = Fixture::new();
    for (level, response, expected) in [
        (
            None,
            Ok(json!({"type":"ok", "level":"info"})),
            json!({"op":"log_level"}),
        ),
        (
            Some("debug"),
            Ok(json!({"type":"ok", "level":"debug"})),
            json!({"op":"log_level", "level":"debug"}),
        ),
        (
            Some("invalid"),
            Ok(json!({"type":"error", "message":"invalid log level"})),
            json!({"op":"log_level", "level":"invalid"}),
        ),
    ] {
        let session = f.session.clone();
        let task = tokio::spawn(async move {
            session
                .execute(SessionRequest::LogLevel {
                    id: None,
                    level: level.map(str::to_owned),
                })
                .await
        });
        let Operation::Request {
            control,
            request,
            reply,
        } = bounded(f.operations.recv()).await.unwrap()
        else {
            panic!("expected control request")
        };
        assert!(control);
        assert_eq!(request, expected);
        let result = match &response {
            Ok(value) if value["type"] == "error" => {
                Err(value["message"].as_str().unwrap().to_owned())
            }
            _ => response.clone(),
        };
        reply.send(response).unwrap();
        assert_eq!(bounded(task).await.unwrap(), result);
    }
    f.session.close().await;
}

#[tokio::test]
async fn per_run_log_level_control_requests_preserve_json_and_report_errors() {
    let mut f = Fixture::new();
    for (id, level, response, expected) in [
        (
            Some("run-123"),
            None,
            Ok(json!({"type":"ok", "id":"run-123", "level":"info"})),
            json!({"op":"log_level", "id":"run-123"}),
        ),
        (
            Some("run-123"),
            Some("debug"),
            Ok(json!({"type":"ok", "id":"run-123", "level":"debug", "previous":"info"})),
            json!({"op":"log_level", "id":"run-123", "level":"debug"}),
        ),
        (
            Some("run-123"),
            Some("invalid"),
            Ok(json!({"type":"error", "message":"invalid log level"})),
            json!({"op":"log_level", "id":"run-123", "level":"invalid"}),
        ),
    ] {
        let session = f.session.clone();
        let task = tokio::spawn(async move {
            session
                .execute(SessionRequest::LogLevel {
                    id: id.map(str::to_owned),
                    level: level.map(str::to_owned),
                })
                .await
        });
        let Operation::Request {
            control,
            request,
            reply,
        } = bounded(f.operations.recv()).await.unwrap()
        else {
            panic!("expected control request")
        };
        assert!(control);
        assert_eq!(request, expected);
        let result = match &response {
            Ok(value) if value["type"] == "error" => {
                Err(value["message"].as_str().unwrap().to_owned())
            }
            _ => response.clone(),
        };
        reply.send(response).unwrap();
        assert_eq!(bounded(task).await.unwrap(), result);
    }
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
                SessionRequest::Snapshot { id: "agent".into() },
                true,
                json!({"op":"snapshot", "id":"agent"}),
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
            3 => (SessionRequest::Config, true, json!({"op":"config"})),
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
    let reader = bounded(f.opens.recv()).await.unwrap().accept("reserved");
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
