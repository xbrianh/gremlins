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
    detached: oneshot::Receiver<()>,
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
            || ["target", "req_id"]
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
        let (ack_detach, detached) = oneshot::channel();
        let task = tokio::spawn(async move {
            let replies = replies;
            let mut ack_detach = Some(ack_detach);
            let mut reader = BufReader::new(std::io::Cursor::new(buffered).chain(read));
            loop {
                match socket::read_json_line(&mut reader).await {
                    Ok(Some(frame)) if frame["type"] == "ended" => break,
                    Ok(Some(frame)) if frame["type"] == "detached" => {
                        if let Some(ack) = ack_detach.take() {
                            let _ = ack.send(());
                        }
                    }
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
            detached,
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

    pub(crate) async fn release(mut self) {
        if let Some(previous) = self.writes.get_mut().unwrap().take() {
            let _ = previous.await;
        }
        if socket::write_json_line(&mut *self.writer.lock().await, &json!({"cmd":"detach"}))
            .await
            .is_ok()
            && (&mut self.detached).await.is_ok()
        {
            // Keep both halves alive until the daemon settles accepted commands.
            let reader = self.reader.get_mut().unwrap().take().unwrap();
            tokio::spawn(async move {
                let _ = reader.await;
                drop(self);
            });
        }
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

    #[tokio::test]
    async fn released_socket_reads_final_receipt_after_detach_ack() {
        let (client, server) = UnixStream::pair().unwrap();
        let (read, mut write) = server.into_split();
        let mut read = BufReader::new(read);
        let request =
            json!({"op":"input","session_id":"owner","target":"r:run:x:stage","req_id":"bind"});
        let binding = tokio::spawn(InputConnection::bind_socket(client, request));
        socket::read_json_line(&mut read).await.unwrap().unwrap();
        socket::write_json_line(
            &mut write,
            &json!({"type":"input_bound","target":"r:run:x:stage","req_id":"bind"}),
        )
        .await
        .unwrap();
        let connection = binding.await.unwrap().unwrap();
        let receipt = connection.enqueue(json!({"cmd":"pause"})).unwrap();
        let releasing = tokio::spawn(connection.release());
        let command = socket::read_json_line(&mut read).await.unwrap().unwrap();
        assert_eq!(command["cmd"], "pause");
        assert_eq!(
            socket::read_json_line(&mut read).await.unwrap().unwrap(),
            json!({"cmd":"detach"})
        );
        socket::write_json_line(&mut write, &json!({"type":"detached"}))
            .await
            .unwrap();
        releasing.await.unwrap();
        let delivered = json!({"type":"delivered","req_id":command["req_id"]});
        socket::write_json_line(&mut write, &delivered)
            .await
            .unwrap();
        assert_eq!(receipt.await.unwrap().unwrap(), delivered);
    }

    #[tokio::test]
    async fn binding_rejects_mismatched_or_missing_identity() {
        let request = json!({"op":"input", "session_id":"owner",
            "target":"r:run:x:stage", "req_id":"bind"});
        for ack in [
            json!({"type":"input_bound","target":"r:other:x:stage","req_id":"bind"}),
            json!({"type":"input_bound","target":"r:run:x:other","req_id":"bind"}),
            json!({"type":"input_bound","target":"r:run:x:stage","req_id":"other"}),
            json!({"type":"input_bound","id":"run","stage_run_id":"stage","req_id":"bind"}),
            json!({"type":"input_bound","target":"r:run:x:stage"}),
        ] {
            let (client, mut server) = UnixStream::pair().unwrap();
            let binding = tokio::spawn(InputConnection::bind_socket(client, request.clone()));
            let mut reader = BufReader::new(&mut server);
            assert_eq!(
                socket::read_json_line(&mut reader).await.unwrap(),
                Some(request.clone())
            );
            socket::write_json_line(reader.into_inner(), &ack)
                .await
                .unwrap();
            let error = binding
                .await
                .unwrap()
                .err()
                .expect("must reject identity mismatch");
            assert!(error.contains("acknowledgment mismatch"), "{error}");
        }
    }

    #[test]
    fn payload_cannot_redirect_binding() {
        for key in [
            "op",
            "target",
            "id",
            "session_id",
            "stage",
            "stage_run_id",
            "stage_id",
            "execution_id",
            "nonce",
        ] {
            let mut command = json!({"cmd":"pause"});
            command[key] = json!("other");
            assert!(validate_command(&command).is_err());
        }
        assert!(validate_command(&json!({"cmd":"message", "text":"hello"})).is_ok());
        assert!(validate_command(&json!({"cmd":"pause", "req_id":"caller"})).is_ok());
        assert!(validate_command(&json!({"cmd":"pause", "text":"hello"})).is_err());
    }
}
