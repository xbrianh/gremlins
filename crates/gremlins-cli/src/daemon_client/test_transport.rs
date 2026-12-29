//! In-memory wire transport shared by chat policy and session tests.
use super::{
    stream::OpenResult,
    transport::{BoxFuture, ReplyEnvelope, SessionTransport},
    Execution,
};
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

impl super::DaemonSession {
    /// A session exposing outbound chat requests to interface tests.
    pub(crate) fn with_captured_chat_requests() -> (Self, mpsc::UnboundedReceiver<Value>) {
        let (requests, mut received) = mpsc::unbounded_channel::<Request>();
        let (captured, receiver) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Some((request, reply)) = received.recv().await {
                let _ = captured.send(request);
                let _ = reply.send(Err("test request completed".into()));
            }
        });
        let (opens, _) = mpsc::unbounded_channel();
        let (operations, _) = mpsc::unbounded_channel();
        let transport = Arc::new(FakeTransport {
            session_id: "captured-session",
            requests,
            opens,
            operations,
            closed: AtomicBool::new(false),
            before_write: Mutex::new(None),
            write_entered: tokio::sync::Notify::new(),
        });
        (
            Self::from_transport(transport, "captured-session".into(), "home-chat".into()),
            receiver,
        )
    }

    /// A session whose first outbound chat write remains blocked until released.
    pub(crate) fn with_withheld_chat_events() -> (Self, oneshot::Sender<()>) {
        let (requests, _) = mpsc::unbounded_channel();
        let (opens, _) = mpsc::unbounded_channel();
        let (operations, _) = mpsc::unbounded_channel();
        let (release, before_write) = oneshot::channel();
        let transport = Arc::new(FakeTransport {
            session_id: "withheld-session",
            requests,
            opens,
            operations,
            closed: AtomicBool::new(false),
            before_write: Mutex::new(Some(before_write)),
            write_entered: tokio::sync::Notify::new(),
        });
        (
            Self::from_transport(transport, "withheld-session".into(), "home-chat".into()),
            release,
        )
    }
}

pub(super) type Request = (Value, oneshot::Sender<Result<ReplyEnvelope, String>>);
pub(super) enum Operation {
    Release(Execution),
    Send {
        request: Value,
        reply: oneshot::Sender<Result<Value, String>>,
    },
    Request {
        request: Value,
        reply: oneshot::Sender<Result<Value, String>>,
    },
    Input {
        execution: Execution,
        command: Value,
        reply: oneshot::Sender<Result<Value, String>>,
    },
}
pub(super) struct FakeTransport {
    pub(super) session_id: &'static str,
    pub(super) requests: mpsc::UnboundedSender<Request>,
    pub(super) opens: mpsc::UnboundedSender<Opening>,
    pub(super) operations: mpsc::UnboundedSender<Operation>,
    pub(super) closed: AtomicBool,
    pub(super) before_write: Mutex<Option<oneshot::Receiver<()>>>,
    pub(super) write_entered: tokio::sync::Notify,
}
impl SessionTransport for FakeTransport {
    fn send(&self, mut request: Value) -> BoxFuture<'_, Result<ReplyEnvelope, String>> {
        Box::pin(async move {
            if request["op"] != "chat" {
                let (reply, rx) = oneshot::channel();
                self.operations
                    .send(Operation::Send { request, reply })
                    .map_err(|_| "operations closed")?;
                let value = rx.await.map_err(|_| "request lost".to_owned())??;
                return Ok(ReplyEnvelope { value, order: 0 });
            }
            let held = self.before_write.lock().unwrap().take();
            self.write_entered.notify_one();
            if let Some(held) = held {
                let _ = held.await;
            }
            request["session_id"] = json!(self.session_id);
            let (tx, rx) = oneshot::channel();
            self.requests
                .send((request, tx))
                .map_err(|_| "requests closed")?;
            rx.await.map_err(|_| "connection lost".to_owned())?
        })
    }
    fn open_subscription(&self, request: Value) -> BoxFuture<'_, OpenResult> {
        Box::pin(async move {
            let (reply, rx) = oneshot::channel();
            self.opens
                .send(Opening {
                    session: self.session_id.into(),
                    request,
                    reply,
                })
                .map_err(|_| "opens closed")?;
            rx.await.map_err(|_| "opening lost".to_owned())?
        })
    }
    fn request(&self, request: Value) -> BoxFuture<'_, Result<Value, String>> {
        Box::pin(async move {
            let (reply, rx) = oneshot::channel();
            self.operations
                .send(Operation::Request { request, reply })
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
pub(super) struct Opening {
    pub(super) session: String,
    pub(super) request: Value,
    pub(super) reply: oneshot::Sender<OpenResult>,
}

pub(super) async fn bounded<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(3), future)
        .await
        .expect("test timed out")
}
