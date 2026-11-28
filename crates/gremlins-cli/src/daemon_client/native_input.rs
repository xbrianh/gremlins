//! Exact native input socket boundary. No retries; only delivery succeeds.
use super::pending::{PendingReplies, ReplyMode, ReplyReceiver};
use gremlins::executor::socket;
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, BufReader},
    net::{unix::OwnedWriteHalf, UnixStream},
    sync::{oneshot, Mutex as AsyncMutex},
    task::JoinHandle,
};

const CAPACITY: usize = 256;
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

struct ReaderReplies(Arc<Mutex<PendingReplies>>);
impl Drop for ReaderReplies {
    fn drop(&mut self) {
        self.0.lock().unwrap().disconnect("input connection closed");
    }
}

pub(crate) struct InputConnection {
    pending: Arc<Mutex<PendingReplies>>,
    writer: Arc<AsyncMutex<OwnedWriteHalf>>,
    reader: Mutex<Option<JoinHandle<()>>>,
    writes: Mutex<Option<oneshot::Receiver<()>>>,
}
impl InputConnection {
    pub(crate) async fn bind(session: &str, execution: &super::Execution) -> Result<Self, String> {
        if [session, &execution.run_id, &execution.stage_run_id]
            .iter()
            .any(|s| s.trim().is_empty())
        {
            return Err("input binding requires session, run and stage-run identity".into());
        }
        let request = execution.input_request(
            session,
            &format!("input-bind-{}", NEXT_ID.fetch_add(1, Ordering::Relaxed)),
        );
        let stream =
            socket::connect_session_socket(&gremlins::config::state_root(), session).await?;
        Self::bind_socket(stream, request).await
    }

    async fn bind_socket(mut stream: UnixStream, request: Value) -> Result<Self, String> {
        socket::write_json_line(&mut stream, &request).await?;
        let mut reader = BufReader::new(stream);
        let ack = socket::read_json_line(&mut reader)
            .await?
            .ok_or("input closed before binding acknowledgment")?;
        if ack["type"] == "error" {
            return Err(ack["message"]
                .as_str()
                .unwrap_or("input binding rejected")
                .into());
        }
        if ack["type"] != "input_bound"
            || ["id", "stage_run_id", "req_id"]
                .iter()
                .any(|key| ack.get(*key) != request.get(*key))
        {
            return Err(format!("input binding acknowledgment mismatch: {ack}"));
        }
        // Splitting must not lose receipts coalesced with the acknowledgment.
        let buffered = reader.buffer().to_vec();
        let (read, write) = reader.into_inner().into_split();
        let pending = Arc::new(Mutex::new(PendingReplies::new(CAPACITY)));
        let replies = ReaderReplies(pending.clone());
        let task = tokio::spawn(async move {
            let replies = replies;
            let mut reader = BufReader::new(std::io::Cursor::new(buffered).chain(read));
            loop {
                match socket::read_json_line(&mut reader).await {
                    Ok(Some(frame)) if frame["type"] == "ended" => break,
                    Ok(Some(frame)) => {
                        replies.0.lock().unwrap().resolve(frame);
                    }
                    Ok(None) => break,
                    Err(error) => {
                        replies.0.lock().unwrap().disconnect(error);
                        break;
                    }
                }
            }
        });
        Ok(Self {
            pending,
            writer: Arc::new(AsyncMutex::new(write)),
            reader: Mutex::new(Some(task)),
            writes: Mutex::new(None),
        })
    }

    pub(crate) fn is_failed(&self) -> bool {
        self.pending.lock().unwrap().is_failed()
    }

    /// Enqueue synchronously in call order, independently of receipt polling.
    /// Accepted commands survive caller cancellation and are never retried.
    pub(crate) fn enqueue(&self, mut command: Value) -> Result<ReplyReceiver, String> {
        validate_command(&command)?;
        let mut writes = self.writes.lock().unwrap();
        // Connection-owned IDs cannot be reused by callers or late receipts.
        let id = format!("input-{}", NEXT_ID.fetch_add(1, Ordering::Relaxed));
        command["req_id"] = json!(id);
        let receiver = self
            .pending
            .lock()
            .unwrap()
            .register(id, ReplyMode::Receipt)?;
        let writer = self.writer.clone();
        let pending = self.pending.clone();
        let previous = writes.take();
        let (done, next) = oneshot::channel();
        *writes = Some(next);
        tokio::spawn(async move {
            if let Some(previous) = previous {
                let _ = previous.await;
            }
            let mut writer = writer.lock().await;
            if !pending.lock().unwrap().is_failed() {
                if let Err(error) = socket::write_json_line(&mut *writer, &command).await {
                    pending.lock().unwrap().disconnect(error);
                    let _ = writer.shutdown().await;
                }
            }
            let _ = done.send(());
        });
        Ok(receiver)
    }

    #[cfg(test)]
    pub(crate) async fn send(&self, command: Value) -> Result<Value, String> {
        self.enqueue(command)?
            .await
            .map_err(|_| "input connection closed".to_owned())?
    }

    pub(crate) async fn close(&self) {
        self.pending
            .lock()
            .unwrap()
            .disconnect("input connection closed");
        let reader = self.reader.lock().unwrap().take();
        if let Some(reader) = reader {
            reader.abort();
            let _ = reader.await;
        }
        let _ = self.writer.lock().await.shutdown().await;
    }
}
impl Drop for InputConnection {
    fn drop(&mut self) {
        self.pending
            .lock()
            .unwrap()
            .disconnect("input connection closed");
        if let Some(reader) = self.reader.lock().unwrap().take() {
            reader.abort();
        }
    }
}

fn validate_command(command: &Value) -> Result<(), String> {
    let object = command
        .as_object()
        .ok_or("input command must be an object")?;
    let operation = command["cmd"].as_str().ok_or("input requires cmd")?;
    for key in object.keys() {
        if !(key == "cmd"
            || key == "req_id"
            || operation == "message" && key == "text"
            || operation == "bail" && key == "reason")
        {
            return Err(format!("'{key}' is not allowed on a bound input command"));
        }
    }
    let nonempty = |key: &str| command[key].as_str().is_some_and(|s| !s.trim().is_empty());
    match operation {
        "message" if nonempty("text") => Ok(()),
        "bail" if command.get("reason").is_none() || nonempty("reason") => Ok(()),
        "pause" | "step" | "resume" => Ok(()),
        _ => Err("invalid input command payload".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn bounded<T>(future: impl std::future::Future<Output = T>) -> T {
        tokio::time::timeout(std::time::Duration::from_secs(3), future)
            .await
            .expect("socket operation timed out")
    }

    async fn connection() -> (InputConnection, BufReader<UnixStream>) {
        let (client, server) = UnixStream::pair().unwrap();
        let request = json!({"op":"input", "id":"run", "stage_run_id":"stage", "req_id":"bind"});
        let bind = InputConnection::bind_socket(client, request.clone());
        let peer = async move {
            let mut peer = BufReader::new(server);
            assert_eq!(
                socket::read_json_line(&mut peer).await.unwrap().unwrap(),
                request
            );
            socket::write_json_line(
                peer.get_mut(),
                &json!({
                    "type":"input_bound", "id":"run", "stage_run_id":"stage", "req_id":"bind"
                }),
            )
            .await
            .unwrap();
            peer
        };
        let (connection, peer) = bounded(async { tokio::join!(bind, peer) }).await;
        (connection.unwrap(), peer)
    }

    async fn read(peer: &mut BufReader<UnixStream>) -> Value {
        bounded(socket::read_json_line(peer))
            .await
            .unwrap()
            .unwrap()
    }

    async fn write(peer: &mut BufReader<UnixStream>, frame: Value) {
        bounded(socket::write_json_line(peer.get_mut(), &frame))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn caller_ids_are_replaced_and_out_of_order_receipts_match() {
        let (connection, mut peer) = connection().await;
        let mut first = Box::pin(connection.send(json!({"cmd":"pause", "req_id":"caller"})));
        let a = tokio::select! {
            result = &mut first => panic!("completed before receipt: {result:?}"),
            frame = read(&mut peer) => frame,
        };
        let mut second = Box::pin(connection.send(json!({"cmd":"resume", "req_id":"caller"})));
        let b = tokio::select! {
            result = &mut second => panic!("completed before receipt: {result:?}"),
            frame = read(&mut peer) => frame,
        };
        assert_eq!(a["cmd"], "pause");
        assert_eq!(b["cmd"], "resume");
        assert!(a["req_id"].is_string());
        assert_ne!(a["req_id"], "caller");
        assert_ne!(b["req_id"], "caller");
        assert_ne!(a["req_id"], b["req_id"]);
        write(&mut peer, json!({"type":"queued", "req_id":a["req_id"]})).await;
        write(&mut peer, json!({"type":"delivered", "req_id":"caller"})).await;
        let delivered = json!({"type":"delivered", "req_id":b["req_id"], "extra":42});
        write(&mut peer, delivered.clone()).await;
        assert_eq!(bounded(second).await.unwrap(), delivered);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), &mut first)
                .await
                .is_err()
        );
        write(&mut peer, json!({"type":"delivered", "req_id":a["req_id"]})).await;
        assert_eq!(bounded(first).await.unwrap()["req_id"], a["req_id"]);
        connection.close().await;
    }

    #[tokio::test]
    async fn terminal_receipts_fail_and_connection_can_deliver_next_command() {
        let (connection, mut peer) = connection().await;
        assert!(!connection.is_failed());
        for (kind, message, expected) in [
            ("dropped", Value::Null, "input dropped"),
            (
                "error",
                json!("stage rejected command"),
                "stage rejected command",
            ),
            ("delivered", Value::Null, ""),
        ] {
            let send = connection.send(json!({"cmd":"pause", "req_id":7}));
            let respond = async {
                let command = read(&mut peer).await;
                assert!(command["req_id"].is_string());
                write(
                    &mut peer,
                    json!({"type":"queued", "req_id":command["req_id"]}),
                )
                .await;
                write(
                    &mut peer,
                    json!({"type":kind, "req_id":command["req_id"], "message":message}),
                )
                .await;
            };
            let (result, ()) = bounded(async { tokio::join!(send, respond) }).await;
            if kind == "delivered" {
                assert_eq!(result.unwrap()["type"], "delivered");
            } else {
                assert_eq!(result.unwrap_err(), expected);
            }
            assert!(!connection.is_failed());
        }
        connection.close().await;
    }

    #[tokio::test]
    async fn ended_and_eof_fail_queued_input_without_retry() {
        for ended in [true, false] {
            let (connection, mut peer) = connection().await;
            let send = connection.send(json!({"cmd":"pause"}));
            let respond = async move {
                let command = read(&mut peer).await;
                write(
                    &mut peer,
                    json!({"type":"queued", "req_id":command["req_id"]}),
                )
                .await;
                if ended {
                    write(&mut peer, json!({"type":"ended"})).await;
                }
            };
            let (result, ()) = bounded(async { tokio::join!(send, respond) }).await;
            assert_eq!(result.unwrap_err(), "input connection closed");
            assert!(connection.is_failed());
            assert!(connection.send(json!({"cmd":"resume"})).await.is_err());
            connection.close().await;
        }
    }

    #[tokio::test]
    async fn enqueue_preserves_order_without_polling_receipts() {
        let (connection, mut peer) = connection().await;
        let first = connection.enqueue(json!({"cmd":"pause"})).unwrap();
        let second = connection.enqueue(json!({"cmd":"step"})).unwrap();
        let third = connection.enqueue(json!({"cmd":"resume"})).unwrap();
        drop(first);
        for expected in ["pause", "step", "resume"] {
            let command = read(&mut peer).await;
            assert_eq!(command["cmd"], expected);
            write(
                &mut peer,
                json!({"type":"delivered", "req_id":command["req_id"]}),
            )
            .await;
        }
        assert_eq!(bounded(third).await.unwrap().unwrap()["type"], "delivered");
        assert_eq!(bounded(second).await.unwrap().unwrap()["type"], "delivered");
        assert!(!connection.is_failed());
        connection.close().await;
        assert!(connection.is_failed());
        assert!(connection.enqueue(json!({"cmd":"pause"})).is_err());
    }

    #[tokio::test]
    async fn enqueue_rejection_does_not_write_or_poison_binding() {
        let (connection, mut peer) = connection().await;
        assert!(connection
            .enqueue(json!({"cmd":"pause", "id":"redirect"}))
            .is_err());
        let reply = connection.enqueue(json!({"cmd":"resume"})).unwrap();
        let command = read(&mut peer).await;
        assert_eq!(command["cmd"], "resume");
        write(
            &mut peer,
            json!({"type":"delivered", "req_id":command["req_id"]}),
        )
        .await;
        assert!(bounded(reply).await.unwrap().is_ok());
        assert!(!connection.is_failed());
        connection.close().await;
    }

    #[test]
    fn payload_cannot_redirect_binding() {
        for key in ["op", "id", "session_id", "stage", "stage_run_id", "nonce"] {
            let mut command = json!({"cmd":"pause"});
            command[key] = json!("other");
            assert!(validate_command(&command).is_err());
        }
        assert!(validate_command(&json!({"cmd":"message", "text":"hello"})).is_ok());
        assert!(validate_command(&json!({"cmd":"pause", "req_id":"caller"})).is_ok());
        assert!(validate_command(&json!({"cmd":"pause", "text":"hello"})).is_err());
    }
}
