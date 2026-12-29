//! Raw socket transport; session and chat policy live above this boundary.
#[path = "bootstrap.rs"]
mod bootstrap;

use super::{
    pending::{PendingReplies, ReplyMode},
    stream::{OpenResult, Opened},
    Execution, SessionEvent,
};
use gremlins::executor::socket;
use gremlins::log_record::LogRecord;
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
    io::{AsyncBufRead, AsyncWriteExt, BufReader},
    net::{unix::OwnedWriteHalf, UnixStream},
    sync::{mpsc, Mutex as AsyncMutex},
    task::JoinHandle,
};

/// A single-request connection, without a session or reconnection policy.
pub(super) struct DedicatedReader {
    reader: BufReader<UnixStream>,
}

impl DedicatedReader {
    pub(super) async fn next_frame(&mut self) -> Result<Option<Value>, String> {
        read_frame(&mut self.reader).await
    }
}

pub(super) async fn open_dedicated(request: Value) -> Result<DedicatedReader, String> {
    let mut stream = bootstrap::connect(true).await?;
    bootstrap::check_version(&mut stream).await?;
    socket::write_json_line(&mut stream, &request).await?;
    Ok(DedicatedReader {
        reader: BufReader::new(stream),
    })
}

pub(crate) type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
#[derive(Debug, PartialEq)]
pub(crate) struct ReplyEnvelope {
    pub(crate) value: Value,
    pub(crate) order: u64,
}
pub(crate) trait SessionTransport: Send + Sync {
    fn send(&self, request: Value) -> BoxFuture<'_, Result<ReplyEnvelope, String>>;
    fn request(&self, request: Value) -> BoxFuture<'_, Result<Value, String>>;
    fn open_subscription(&self, request: Value) -> BoxFuture<'_, OpenResult>;
    fn enqueue_input(
        self: Arc<Self>,
        execution: Execution,
        command: Value,
    ) -> BoxFuture<'static, Result<BoxFuture<'static, Result<Value, String>>, String>>;
    fn release_input(&self, execution: Execution) -> BoxFuture<'_, ()>;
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
                let frame = read_frame(&mut reader);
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
                let event = match LogRecord::from_value(&frame) {
                    // Chat display is sourced exclusively from its passive watch.
                    Ok(record) if record.event.is_chat_event() => continue,
                    Ok(record) => SessionEvent::Bus(record),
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
    let object = request
        .as_object_mut()
        .ok_or("request must be a JSON object")?;
    object.insert("session_id".into(), json!(session));
    if object.get("op").and_then(Value::as_str) == Some("watch") {
        object.insert(
            "req_id".into(),
            json!(format!(
                "client-{}",
                NEXT_REQUEST.fetch_add(1, Ordering::Relaxed)
            )),
        );
    }
    let mut stream =
        socket::connect_session_socket(&gremlins::config::state_root(), &session).await?;
    socket::write_json_line(&mut stream, &request).await?;
    let mut reader = BufReader::new(stream);
    let first = read_frame(&mut reader)
        .await?
        .ok_or("executor closed connection before stream acknowledgment")?;
    Ok(read_stream(reader, first))
}

fn read_stream(mut reader: BufReader<UnixStream>, first: Value) -> Opened {
    let (tx, rx) = mpsc::channel(CAPACITY);
    let task = tokio::spawn(async move {
        let first = validate_frame(first);
        let invalid = first.is_err();
        if tx.send(first).await.is_err() || invalid {
            return;
        }
        loop {
            tokio::select! {
                _ = tx.closed() => break,
                frame = read_frame(&mut reader) => match frame {
                    Ok(Some(frame)) => if tx.send(Ok(frame)).await.is_err() { break; },
                    Ok(None) => break,
                    Err(error) => {
                        let _ = tx.send(Err(error)).await;
                        break;
                    }
                }
            }
        }
    });
    (rx, task)
}

async fn read_frame(reader: &mut (impl AsyncBufRead + Unpin)) -> Result<Option<Value>, String> {
    socket::read_json_line(reader)
        .await?
        .map(validate_frame)
        .transpose()
}

fn validate_frame(frame: Value) -> Result<Value, String> {
    if frame
        .get("ts")
        .and_then(Value::as_u64)
        .is_some_and(|ts| super::types::record_timestamp(ts).is_none())
        && LogRecord::from_value(&frame).is_ok()
    {
        return Err(
            "invalid frame: record timestamp is outside the supported datetime range".into(),
        );
    }
    Ok(frame)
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

    #[tokio::test]
    async fn stream_read_failure_reaches_session_reconnect_notice() {
        let (client, server) = UnixStream::pair().unwrap();
        let (reopened_client, mut reopened_server) = UnixStream::pair().unwrap();
        let first = json!({"type":"watched", "corr":"r:run"});
        let (mut initial_frames, initial_reader) =
            read_stream(BufReader::new(client), first.clone());
        assert_eq!(
            bounded(initial_frames.recv()).await.unwrap().unwrap(),
            first
        );
        let (mut reopened_frames, reopened_reader) =
            read_stream(BufReader::new(reopened_client), first.clone());
        assert_eq!(
            bounded(reopened_frames.recv()).await.unwrap().unwrap(),
            first
        );
        let mut reopened = Some((reopened_frames, reopened_reader));
        let (mut watch, mut frames) = super::super::stream::spawn(
            "run".into(),
            (initial_frames, initial_reader),
            move || {
                let opened = reopened.take();
                async move { opened.ok_or_else(|| "offline".into()) }
            },
        );
        drop(server);
        assert_eq!(
            bounded(frames.recv()).await.unwrap()["type"],
            "reconnecting"
        );
        assert_eq!(bounded(frames.recv()).await.unwrap()["type"], "reconnected");
        reopened_server.write_all(b"invalid json\n").await.unwrap();
        let notice = bounded(frames.recv()).await.unwrap();
        assert_eq!(notice["type"], "reconnecting");
        let message = notice["message"].as_str().unwrap();
        assert!(message.contains("invalid JSON"), "{message}");
        watch.cancel().await;
    }

    #[tokio::test]
    async fn out_of_range_record_timestamp_is_an_invalid_frame() {
        let (client, mut server) = UnixStream::pair().unwrap();
        let first = json!({"type":"watched", "corr":"r:run"});
        let (mut frames, reader) = read_stream(BufReader::new(client), first.clone());
        assert_eq!(bounded(frames.recv()).await.unwrap().unwrap(), first);
        let invalid = json!({"ts":u64::MAX, "seq":1, "corr_id":"r:run",
            "event":{"type":"stream_chunk", "text":"invalid time"}});
        socket::write_json_line(&mut server, &invalid)
            .await
            .unwrap();
        let error = bounded(frames.recv()).await.unwrap().unwrap_err();
        assert!(error.starts_with("invalid frame:"), "{error}");
        assert!(bounded(frames.recv()).await.is_none());
        bounded(reader).await.unwrap();
    }

    #[tokio::test]
    async fn event_records_retain_identity_and_chat_events_are_dropped() {
        let (connection, mut server, mut events) = connection();
        server.write_all(b"{\"ts\":1,\"seq\":2,\"corr_id\":\"r:A:q:t1\",\"event\":{\"type\":\"stream_chunk\",\"text\":\"hidden\"}}\n").await.unwrap();
        server.write_all(b"{\"ts\":3,\"seq\":4,\"corr_id\":\"r:A\",\"event\":{\"type\":\"run_started\",\"definition\":\"test\",\"stage\":\"impl\"}}\n").await.unwrap();
        let SessionEvent::Bus(record) = bounded(events.recv()).await.unwrap() else {
            panic!("expected a decoded event record");
        };
        assert_eq!(record.corr_id.run(), Some("A"));
        assert_eq!(record.seq, 4);
        assert!(matches!(
            record.event,
            gremlins::events::EventKind::RunStarted { .. }
        ));
        assert!(events.try_recv().is_err());
        connection.close().await;
    }

    #[tokio::test]
    async fn peer_close_disconnects() {
        let (connection, server, mut events) = connection();
        drop(server);
        assert!(bounded(events.recv()).await.is_none());
        connection.close().await;
    }

    #[tokio::test]
    async fn split_frame_is_read() {
        use tokio::io::AsyncBufReadExt;

        let (client, mut server) = UnixStream::pair().unwrap();
        let mut reader = BufReader::new(client);
        server.write_all(b"{\"type\":").await.unwrap();
        assert_eq!(bounded(reader.fill_buf()).await.unwrap(), b"{\"type\":");
        let mut frame = Box::pin(socket::read_json_line(&mut reader));
        std::future::poll_fn(|cx| {
            assert!(frame.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        server.write_all(b"\"test_event\"}\n").await.unwrap();
        assert_eq!(
            bounded(frame).await.unwrap().unwrap(),
            json!({"type":"test_event"})
        );
    }
}
