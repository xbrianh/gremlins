//! Raw socket transport; session and chat policy live above this boundary.
#[path = "bootstrap.rs"]
mod bootstrap;

use super::{
    pending::{PendingReplies, ReplyMode},
    stream::Opened,
    Execution, SessionEvent,
};
use gremlins::executor::socket;
use gremlins_magic_bus::EventKind;
use serde_json::{json, Value};
use std::{
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};
use tokio::{
    io::{AsyncWriteExt, BufReader},
    net::{unix::OwnedWriteHalf, UnixStream},
    sync::{mpsc, Mutex as AsyncMutex},
    task::JoinHandle,
};

pub(crate) type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
#[derive(Debug, PartialEq)]
pub(crate) struct ReplyEnvelope {
    pub(crate) value: Value,
    pub(crate) order: u64,
}
#[derive(Clone, Debug)]
pub(crate) struct TransportState {
    pub(crate) session_id: String,
    pub(crate) retired: bool,
}
pub(crate) trait SessionTransport: Send + Sync {
    fn state(&self) -> BoxFuture<'_, TransportState>;
    fn send(&self, request: Value, epoch: u64) -> BoxFuture<'_, Result<ReplyEnvelope, String>>;
    fn request(&self, control: bool, request: Value) -> BoxFuture<'_, Result<Value, String>>;
    fn open_subscription(
        &self,
        session: String,
        request: Value,
    ) -> BoxFuture<'_, Result<Opened, String>>;
    fn input(&self, execution: Execution, command: Value) -> BoxFuture<'_, Result<Value, String>>;
    fn enqueue_input(
        self: Arc<Self>,
        execution: Execution,
        command: Value,
    ) -> BoxFuture<'static, Result<BoxFuture<'static, Result<Value, String>>, String>>
    where
        Self: 'static,
    {
        Box::pin(async move {
            Ok(
                Box::pin(async move { self.input(execution, command).await })
                    as BoxFuture<'static, Result<Value, String>>,
            )
        })
    }
    fn close(&self) -> BoxFuture<'_, ()>;
}
const CAPACITY: usize = 256;
static NEXT_REQUEST: AtomicU64 = AtomicU64::new(1);
static REPLY_ORDER: AtomicU64 = AtomicU64::new(1);

// Aborting the reader must also release all pending callers.
struct ReaderReplies(Arc<Mutex<PendingReplies>>);
impl Drop for ReaderReplies {
    fn drop(&mut self) {
        self.0.lock().unwrap().disconnect("connection closed");
    }
}
pub(crate) struct SocketConnection {
    writer: Arc<AsyncMutex<OwnedWriteHalf>>,
    pending: Arc<Mutex<PendingReplies>>,
    reader: Mutex<Option<JoinHandle<()>>>,
    session: Option<String>,
}
impl SocketConnection {
    fn new(
        stream: UnixStream,
        session: Option<String>,
        events: mpsc::Sender<SessionEvent>,
    ) -> Self {
        let (read, write) = stream.into_split();
        let pending = Arc::new(Mutex::new(PendingReplies::new(CAPACITY)));
        let replies = ReaderReplies(pending.clone());
        let reader = tokio::spawn(async move {
            let replies = replies;
            let mut reader = BufReader::new(read);
            let mut skipped = 0u64;
            let mut events_open = true;
            loop {
                // read_json_line uses read_line and is not cancellation-safe.
                // Keep this future alive when a lag notification wins the select.
                let frame = socket::read_json_line(&mut reader);
                tokio::pin!(frame);
                let frame = loop {
                    tokio::select! {
                        biased;
                        permit = events.reserve(), if skipped != 0 => {
                            match permit {
                                Ok(permit) => {
                                    permit.send(SessionEvent::Raw(json!({
                                        "type": "event_lagged", "skipped": skipped,
                                    })));
                                }
                                Err(_) => events_open = false,
                            }
                            skipped = 0;
                        }
                        frame = &mut frame => break frame,
                    }
                };
                let frame = match frame {
                    Ok(Some(frame)) => frame,
                    Ok(None) => break,
                    Err(error) => {
                        replies.0.lock().unwrap().disconnect(error);
                        break;
                    }
                };
                let mut response = frame.clone();
                if let Some(object) = response.as_object_mut() {
                    object.insert(
                        "__client_reply_order".into(),
                        json!(REPLY_ORDER.fetch_add(1, Ordering::Relaxed)),
                    );
                }
                if replies.0.lock().unwrap().resolve(response) {
                    continue;
                }
                let event = match serde_json::from_value::<EventKind>(frame.clone()) {
                    // Chat display is sourced exclusively from its passive watch.
                    Ok(event) if event.is_chat_event() => continue,
                    Ok(event) => SessionEvent::Bus(event),
                    Err(_) => SessionEvent::Raw(frame),
                };
                if !events_open {
                    continue;
                }
                // New events must not overtake an outstanding loss notification.
                // Coalesce the whole burst in constant space without delaying replies.
                if skipped != 0 {
                    skipped = skipped.saturating_add(1);
                } else {
                    match events.try_send(event) {
                        Ok(()) => {}
                        Err(mpsc::error::TrySendError::Full(_)) => skipped = 1,
                        Err(mpsc::error::TrySendError::Closed(_)) => events_open = false,
                    }
                }
            }
            // EOF must fail callers before waiting for event capacity. The final
            // flush stays in this owned reader: close/drop aborts it, and receiver
            // closure releases it. No detached notification task is needed.
            drop(replies);
            if skipped != 0 {
                let _ = events
                    .send(SessionEvent::Raw(json!({
                        "type": "event_lagged", "skipped": skipped,
                    })))
                    .await;
            }
        });
        Self {
            writer: Arc::new(AsyncMutex::new(write)),
            pending,
            reader: Mutex::new(Some(reader)),
            session,
        }
    }
    pub(crate) async fn connect_control(
        events: mpsc::Sender<SessionEvent>,
        ensure: bool,
    ) -> Result<(Self, String, String), String> {
        let mut stream = bootstrap::connect(ensure).await?;
        bootstrap::check_version(&mut stream).await?;
        let connection = Self::new(stream, None, events);
        let response = connection.request(json!({"op":"create_session"})).await?;
        if response["type"] == "error" {
            return Err(response["message"]
                .as_str()
                .unwrap_or("create_session failed")
                .to_owned());
        }
        let required = |key: &str| {
            response[key]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .ok_or_else(|| format!("create_session response missing '{key}'"))
        };
        let session = required("session_id")?;
        let run = required("chat_run_id")?;
        Ok((connection, session, run))
    }
    pub(crate) async fn connect_session(
        id: String,
        events: mpsc::Sender<SessionEvent>,
    ) -> Result<Self, String> {
        let stream = socket::connect_session_socket(&gremlins::config::state_root(), &id).await?;
        Ok(Self::new(stream, Some(id), events))
    }
    /// Register before writing. Cancellation retains capacity until the reply.
    /// Writes complete independently of caller cancellation and are never retried.
    pub(crate) async fn request(&self, mut request: Value) -> Result<Value, String> {
        let object = request
            .as_object_mut()
            .ok_or("request must be a JSON object")?;
        let id = format!("client-{}", NEXT_REQUEST.fetch_add(1, Ordering::Relaxed));
        object.insert("req_id".into(), json!(id));
        if let Some(session) = &self.session {
            object.insert("session_id".into(), json!(session));
        }
        let reply = self
            .pending
            .lock()
            .unwrap()
            .register(id, ReplyMode::Response)?;
        let writer = self.writer.clone();
        let pending = self.pending.clone();
        tokio::spawn(async move {
            {
                let mut writer = writer.lock().await;
                if let Err(error) = socket::write_json_line(&mut *writer, &request).await {
                    pending.lock().unwrap().disconnect(error);
                }
            }
            reply.await.map_err(|_| "connection closed".to_owned())?
        })
        .await
        .map_err(|_| "request task closed".to_owned())?
    }
    pub(crate) async fn close(&self) {
        self.pending.lock().unwrap().disconnect("connection closed");
        let reader = self.reader.lock().unwrap().take();
        if let Some(reader) = reader {
            reader.abort();
            let _ = reader.await;
        }
        let _ = self.writer.lock().await.shutdown().await;
    }
}
impl Drop for SocketConnection {
    fn drop(&mut self) {
        self.pending.lock().unwrap().disconnect("connection closed");
        if let Some(reader) = self.reader.lock().unwrap().take() {
            reader.abort();
        }
    }
}

/// The first returned frame is the acknowledgment, for caller-side validation.
/// One buffered reader survives the handshake, preserving coalesced live frames.
pub(crate) async fn open_stream(session: String, mut request: Value) -> Result<Opened, String> {
    request
        .as_object_mut()
        .ok_or("request must be a JSON object")?
        .insert("session_id".into(), json!(session));
    let mut stream =
        socket::connect_session_socket(&gremlins::config::state_root(), &session).await?;
    socket::write_json_line(&mut stream, &request).await?;
    let mut reader = BufReader::new(stream);
    let first = socket::read_json_line(&mut reader)
        .await?
        .ok_or("executor closed connection before stream acknowledgment")?;
    if first["type"] == "error" {
        return Err(first["message"]
            .as_str()
            .unwrap_or("stream request failed")
            .to_owned());
    }
    let (tx, rx) = mpsc::channel(CAPACITY);
    let task = tokio::spawn(async move {
        if tx.send(first).await.is_err() {
            return;
        }
        loop {
            tokio::select! {
                _ = tx.closed() => break,
                frame = socket::read_json_line(&mut reader) => match frame {
                    Ok(Some(frame)) => if tx.send(frame).await.is_err() { break; },
                    _ => break,
                }
            }
        }
    });
    Ok((rx, task))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    async fn bounded<T>(future: impl Future<Output = T>) -> T {
        tokio::time::timeout(Duration::from_secs(2), future)
            .await
            .expect("socket operation timed out")
    }

    fn connection() -> (SocketConnection, UnixStream, mpsc::Receiver<SessionEvent>) {
        let (client, server) = UnixStream::pair().unwrap();
        let (tx, rx) = mpsc::channel(1);
        (SocketConnection::new(client, None, tx), server, rx)
    }

    // The reply is a barrier: all preceding events have been processed while
    // the event receiver remains completely idle.
    async fn overflow(connection: &SocketConnection, server: &mut UnixStream) {
        let (reply, ()) = bounded(async {
            tokio::join!(connection.request(json!({"op":"test"})), async {
                let mut reader = BufReader::new(server);
                let request = socket::read_json_line(&mut reader).await.unwrap().unwrap();
                for index in 0..4 {
                    socket::write_json_line(
                        reader.get_mut(),
                        &json!({"type":"test_event", "index":index}),
                    )
                    .await
                    .unwrap();
                }
                socket::write_json_line(
                    reader.get_mut(),
                    &json!({"type":"test_reply", "req_id":request["req_id"]}),
                )
                .await
                .unwrap();
            })
        })
        .await;
        assert_eq!(reply.unwrap()["type"], "test_reply");
    }

    fn raw(event: SessionEvent) -> Value {
        match event {
            SessionEvent::Raw(frame) => frame,
            other => panic!("expected raw event, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn overflow_coalesces_and_flushes_without_another_frame_or_blocking_replies() {
        let (connection, mut server, mut events) = connection();
        overflow(&connection, &mut server).await;
        assert_eq!(raw(bounded(events.recv()).await.unwrap())["index"], 0);
        assert_eq!(
            raw(bounded(events.recv()).await.unwrap()),
            json!({"type":"event_lagged", "skipped":3})
        );
        assert!(events.try_recv().is_err());
        connection.close().await;
    }

    #[tokio::test]
    async fn eof_releases_pending_replies_before_flushing_lag() {
        let (connection, mut server, mut events) = connection();
        overflow(&connection, &mut server).await;
        let reply = connection
            .pending
            .lock()
            .unwrap()
            .register("unanswered".into(), ReplyMode::Response)
            .unwrap();
        drop(server);
        assert!(bounded(reply).await.unwrap().is_err());
        assert_eq!(raw(bounded(events.recv()).await.unwrap())["index"], 0);
        assert_eq!(
            raw(bounded(events.recv()).await.unwrap()),
            json!({"type":"event_lagged", "skipped":3})
        );
        assert!(bounded(events.recv()).await.is_none());
        connection.close().await;
    }

    #[tokio::test]
    async fn lag_flush_preserves_a_partially_read_reply() {
        let (connection, mut server, mut events) = connection();
        overflow(&connection, &mut server).await;
        let reply = connection
            .pending
            .lock()
            .unwrap()
            .register("partial".into(), ReplyMode::Response)
            .unwrap();
        server
            .write_all(b"{\"type\":\"test_reply\",")
            .await
            .unwrap();
        // Give the reader an opportunity to consume the incomplete JSON line
        // before making notification capacity available.
        tokio::task::yield_now().await;
        assert_eq!(raw(bounded(events.recv()).await.unwrap())["index"], 0);
        assert_eq!(
            raw(bounded(events.recv()).await.unwrap())["type"],
            "event_lagged"
        );
        server
            .write_all(b"\"req_id\":\"partial\"}\n")
            .await
            .unwrap();
        assert_eq!(bounded(reply).await.unwrap().unwrap()["type"], "test_reply");
        connection.close().await;
    }

    #[tokio::test]
    async fn closing_aborts_an_eof_lag_flush() {
        let (connection, mut server, mut events) = connection();
        overflow(&connection, &mut server).await;
        drop(server);
        bounded(connection.close()).await;
        assert_eq!(raw(bounded(events.recv()).await.unwrap())["index"], 0);
        assert!(bounded(events.recv()).await.is_none());
    }
}
