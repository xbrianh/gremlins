//! Persistent socket client for the TUI.
//!
//! The client holds two long-lived connections to the executor daemon:
//!
//! * the shared **control socket** (`executor.sock`) for `create_session`
//!   and the pipeline ops (`ls`, `launch`, `stop`, `resume`, `info`,
//!   `status`, `artifact`)
//! * one **session socket** (`sess-<id>.sock`) for chat and other
//!   session-scoped ops
//!
//! Daemon broadcasts use the control socket. SessionChat requests are ack-only;
//! a dedicated passive bus watch supplies display events. Each request socket
//! owns its own response FIFO and background reader.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use crate::daemon_client::watch::follow_watch;
use crate::daemon_client::{ChatEvent, Execution};
use gremlins::executor::socket;
use gremlins_magic_bus::EventKind;
use serde_json::{json, Value};

use tokio::io::BufReader;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::{mpsc, oneshot, Mutex};

/// Outbound side of a single daemon socket connection.
struct OutState {
    /// Daemon lifecycle events forwarded to the TUI event loop.
    event_tx: mpsc::UnboundedSender<EventKind>,
    /// Chat stream events tagged with the client turn id for staleness filtering.
    chat_tx: mpsc::UnboundedSender<ChatEvent>,
    /// Raw JSON lines that are neither responses nor EventKinds.
    raw_tx: mpsc::UnboundedSender<Value>,
}

/// One persistent socket connection and its background reader.
struct Connection {
    /// Outbound socket plus, for session connections, the session id that
    /// belongs to that socket. Guarded by one lock so a send can never write
    /// a request stamped with the previous session id to the new socket.
    write: Arc<Mutex<WriteState>>,
    /// Pending response waiters in request order. The daemon processes
    /// requests sequentially on a connection and writes each response in
    /// order, so FIFO delivery is correct.
    responses: Arc<Mutex<VecDeque<oneshot::Sender<ReplyEnvelope>>>>,
    /// Handle for the background read-loop task. Aborted on shutdown to
    /// close the socket read half.
    read_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Classified-output senders shared by the connection's read loop.
    out: Arc<OutState>,
}

#[cfg(test)]
pub(crate) struct FakeRequest {
    pub(crate) request: Value,
    pub(crate) reply: FakeReply,
}

// Allocate at delivery, not when a request's continuation happens to resume.
static REPLY_ORDER: AtomicU64 = AtomicU64::new(1);
use crate::daemon_client::transport::ReplyEnvelope;

pub(crate) fn stamp_reply(value: Value) -> ReplyEnvelope {
    ReplyEnvelope {
        value,
        order: REPLY_ORDER.fetch_add(1, Ordering::Relaxed),
    }
}

#[cfg(test)]
pub(crate) struct FakeReply(pub(crate) oneshot::Sender<Result<ReplyEnvelope, String>>);

#[cfg(test)]
impl FakeReply {
    pub(crate) fn send(self, value: Result<Value, String>) -> Result<(), Result<Value, String>> {
        self.0
            .send(value.map(stamp_reply))
            .map_err(|reply| reply.map(|reply| reply.value))
    }
}

enum RequestWriter {
    Socket(OwnedWriteHalf),
    #[cfg(test)]
    Fake(mpsc::UnboundedSender<FakeRequest>),
}

struct WriteState {
    write_half: RequestWriter,
    /// `Some` for the session connection; `None` for the control socket.
    session_id: Option<String>,
    /// Monotonic generation of the installed session. Incremented each time
    /// [`Connection::restart`] swaps in a replacement session socket.
    generation: u64,
    retired: bool,
}

impl Connection {
    #[cfg(test)]
    fn fake(
        requests: mpsc::UnboundedSender<FakeRequest>,
        session_id: Option<String>,
        out: Arc<OutState>,
    ) -> Self {
        Self {
            write: Arc::new(Mutex::new(WriteState {
                write_half: RequestWriter::Fake(requests),
                session_id,
                generation: 0,
                retired: false,
            })),
            responses: Arc::new(Mutex::new(VecDeque::new())),
            read_handle: Mutex::new(None),
            out,
        }
    }

    fn new(
        reader: BufReader<OwnedReadHalf>,
        write_half: OwnedWriteHalf,
        session_id: Option<String>,
        out: Arc<OutState>,
        #[cfg(test)] retain_write_until_reader_stops: bool,
    ) -> Self {
        let responses: Arc<Mutex<VecDeque<oneshot::Sender<ReplyEnvelope>>>> =
            Arc::new(Mutex::new(VecDeque::new()));
        let write = Arc::new(Mutex::new(WriteState {
            write_half: RequestWriter::Socket(write_half),
            session_id,
            generation: 0,
            retired: false,
        }));
        let read_out = Arc::clone(&out);
        let read_responses = Arc::clone(&responses);
        // Only the shutdown regression fake retains the writer: its peer's EOF
        // must prove the reader stopped, rather than merely that the client dropped.
        #[cfg(test)]
        let retained_write = retain_write_until_reader_stops.then(|| Arc::clone(&write));
        let read_handle = tokio::spawn(async move {
            #[cfg(test)]
            let _retained_write = retained_write;
            read_loop(reader, read_out, read_responses).await;
        });

        Self {
            write,
            responses,
            read_handle: Mutex::new(Some(read_handle)),
            out,
        }
    }

    /// Send a JSON request and wait for the response.
    ///
    /// Serialises waiter registration and the socket write under the same
    /// lock so that request order on the wire matches response order.
    async fn send(&self, request: Value) -> Result<Value, String> {
        self.send_with(request, false, None, false)
            .await
            .map(|reply| reply.value)
    }

    /// Send a request on the session connection, stamping the session id
    /// that is atomically paired with the current session write half.
    async fn send_on_session(&self, request: Value) -> Result<Value, String> {
        self.send_with(request, true, None, false)
            .await
            .map(|reply| reply.value)
    }

    /// Send a session request only if the connection still belongs to the
    /// session generation observed at submission time.
    async fn send_on_session_for_generation(
        &self,
        request: Value,
        expected_generation: u64,
    ) -> Result<Value, String> {
        self.send_with(request, true, Some(expected_generation), false)
            .await
            .map(|reply| reply.value)
    }

    async fn send_with(
        &self,
        mut request: Value,
        session_scoped: bool,
        expected_generation: Option<u64>,
        lifecycle: bool,
    ) -> Result<ReplyEnvelope, String> {
        let (tx, rx) = oneshot::channel();

        // Hold the write lock across stamping, enqueue, and write so
        // concurrent callers cannot interleave and a session restart cannot
        // publish a new write half while a request is being stamped.
        let mut write = self.write.lock().await;
        if session_scoped && write.retired && !lifecycle {
            return Err("session is retired".into());
        }
        if let Some(expected) = expected_generation {
            if write.generation != expected {
                return Err(format!(
                    "session was recreated (expected generation {expected}, current {})",
                    write.generation
                ));
            }
        }
        if session_scoped {
            let session_id = write
                .session_id
                .clone()
                .ok_or_else(|| "session connection not initialized".to_string())?;
            if let Some(obj) = request.as_object_mut() {
                obj.insert("session_id".to_string(), Value::String(session_id));
            } else {
                return Err("request body must be a JSON object".to_string());
            }
        }

        #[cfg(test)]
        if let RequestWriter::Fake(requests) = &write.write_half {
            let (reply, response) = oneshot::channel();
            requests
                .send(FakeRequest {
                    request,
                    reply: FakeReply(reply),
                })
                .map_err(|_| "fake request receiver closed".to_string())?;
            drop(write);
            return response
                .await
                .map_err(|_| "connection closed".to_string())?;
        }

        {
            let mut guard = self.responses.lock().await;
            guard.push_back(tx);
        }

        #[cfg(not(test))]
        let RequestWriter::Socket(write_half) = &mut write.write_half;
        #[cfg(test)]
        let write_half = match &mut write.write_half {
            RequestWriter::Socket(write_half) => write_half,
            #[cfg(test)]
            RequestWriter::Fake(_) => unreachable!("fake requests return above"),
        };
        if let Err(e) = socket::write_json_line(write_half, &request).await {
            // Write failed — remove our waiter so the queue stays aligned.
            let mut guard = self.responses.lock().await;
            guard.pop_back();
            return Err(e);
        }
        drop(write);

        rx.await.map_err(|_| "connection closed".to_string())
    }

    /// Abort, await, and replace the current read loop plus its write half
    /// (used after `/clear` recreates the session socket).
    async fn restart(
        &self,
        reader: BufReader<OwnedReadHalf>,
        write_half: OwnedWriteHalf,
        new_session_id: String,
    ) {
        // Abort and await the old reader first. Awaiting guarantees its
        // terminal queue clear can no longer race the new connection's
        // waiters.
        self.shutdown().await;

        // Hold the write lock across queue draining, write-half replacement,
        // session-id publication, and read-loop installation so a concurrent
        // send can neither enqueue against the old connection nor have its
        // waiter dropped after the fact.
        let mut write = self.write.lock().await;
        write.write_half = RequestWriter::Socket(write_half);
        write.session_id = Some(new_session_id);
        write.generation += 1;
        write.retired = false;
        self.responses.lock().await.clear();

        let read_out = Arc::clone(&self.out);
        let read_responses = Arc::clone(&self.responses);
        let read_handle = tokio::spawn(async move {
            read_loop(reader, read_out, read_responses).await;
        });
        *self.read_handle.lock().await = Some(read_handle);
        drop(write);
    }

    /// The session id paired with the current session write half.
    async fn current_session_id(&self) -> String {
        self.write
            .lock()
            .await
            .session_id
            .clone()
            .unwrap_or_default()
    }

    /// The generation of the session installed in the current write half.
    async fn current_generation(&self) -> u64 {
        self.write.lock().await.generation
    }

    /// Abort the background read loop, closing the socket read half.
    async fn shutdown(&self) {
        if let Some(handle) = self.read_handle.lock().await.take() {
            handle.abort();
            let _ = handle.await;
        }
    }
}

struct SelectedInput {
    input: Arc<crate::input::InputClient>,
    epoch: u64,
}

type SelectedInputs = HashMap<(String, String, u64), SelectedInput>;

/// A persistent client for the executor daemon.
///
/// `control` is the shared executor socket; `session` is the current
/// interactive session socket. The two are independent: chat turns stream
/// over the session socket while daemon broadcasts and pipeline ops still
/// use the control socket.
pub struct DaemonClient {
    control: Connection,
    session: Connection,
    out: Arc<OutState>,
    /// Serializes recreation and shutdown, not ordinary request replies.
    session_recreate: Mutex<()>,
    selected_inputs: StdMutex<SelectedInputs>,
    input_epoch: AtomicU64,
    #[cfg(test)]
    aux_streams: Arc<Mutex<Option<VecDeque<tokio::net::UnixStream>>>>,
}

impl DaemonClient {
    fn new(
        control: Connection,
        session: Connection,
        out: Arc<OutState>,
        #[cfg(test)] aux_streams: Option<VecDeque<tokio::net::UnixStream>>,
    ) -> Self {
        Self {
            control,
            session,
            out,
            session_recreate: Mutex::new(()),
            selected_inputs: StdMutex::new(HashMap::new()),
            input_epoch: AtomicU64::new(0),
            #[cfg(test)]
            aux_streams: Arc::new(Mutex::new(aux_streams)),
        }
    }

    /// Socketless requests with independently controlled replies, including recreation.
    #[cfg(test)]
    pub(crate) fn fake_with_requests(
        response: Value,
    ) -> (
        Self,
        mpsc::UnboundedReceiver<FakeRequest>,
        mpsc::UnboundedReceiver<EventKind>,
        mpsc::UnboundedReceiver<ChatEvent>,
        mpsc::UnboundedReceiver<Value>,
    ) {
        let (session_id, _) = parse_session_setup(&response).unwrap();
        let (requests, request_rx) = mpsc::unbounded_channel();
        let (event_tx, event_rx) = mpsc::unbounded_channel();
        let (chat_tx, chat_rx) = mpsc::unbounded_channel();
        let (raw_tx, raw_rx) = mpsc::unbounded_channel();
        let out = Arc::new(OutState {
            event_tx,
            chat_tx,
            raw_tx,
        });
        (
            Self::new(
                Connection::fake(requests.clone(), None, Arc::clone(&out)),
                Connection::fake(requests, Some(session_id), Arc::clone(&out)),
                out,
                // Reject auxiliary socket attempts instead of reaching the real daemon.
                Some(VecDeque::new()),
            ),
            request_rx,
            event_rx,
            chat_rx,
            raw_rx,
        )
    }

    /// Build a fake from the same authoritative setup response as a real connection.
    #[cfg(test)]
    pub(super) fn fake_with_identity(response: Value) -> (Self, [tokio::net::UnixStream; 2]) {
        Self::fake_with_aux_streams(response, Vec::new())
    }

    #[cfg(test)]
    pub(super) fn fake_with_aux_streams(
        response: Value,
        streams: Vec<tokio::net::UnixStream>,
    ) -> (Self, [tokio::net::UnixStream; 2]) {
        let (client, peers, _, _, _) = Self::fake_with_aux_streams_and_channels(response, streams);
        (client, peers)
    }

    #[cfg(test)]
    pub(crate) fn fake_with_aux_streams_and_channels(
        response: Value,
        streams: Vec<tokio::net::UnixStream>,
    ) -> (
        Self,
        [tokio::net::UnixStream; 2],
        mpsc::UnboundedReceiver<EventKind>,
        mpsc::UnboundedReceiver<ChatEvent>,
        mpsc::UnboundedReceiver<Value>,
    ) {
        Self::fake_with_reader_lifetime(response, streams, false)
    }

    #[cfg(test)]
    pub(super) fn fake_with_reader_lifetime(
        response: Value,
        streams: Vec<tokio::net::UnixStream>,
        retain_write_until_reader_stops: bool,
    ) -> (
        Self,
        [tokio::net::UnixStream; 2],
        mpsc::UnboundedReceiver<EventKind>,
        mpsc::UnboundedReceiver<ChatEvent>,
        mpsc::UnboundedReceiver<Value>,
    ) {
        let (session_id, _) = parse_session_setup(&response).unwrap();
        let (control, control_peer) = tokio::net::UnixStream::pair().unwrap();
        let (session, session_peer) = tokio::net::UnixStream::pair().unwrap();
        let (event_tx, event_rx) = mpsc::unbounded_channel();
        let (chat_tx, chat_rx) = mpsc::unbounded_channel();
        let (raw_tx, raw_rx) = mpsc::unbounded_channel();
        let out = Arc::new(OutState {
            event_tx,
            chat_tx,
            raw_tx,
        });
        let (control_read, control_write) = control.into_split();
        let (session_read, session_write) = session.into_split();
        (
            Self::new(
                Connection::new(
                    BufReader::new(control_read),
                    control_write,
                    None,
                    Arc::clone(&out),
                    retain_write_until_reader_stops,
                ),
                Connection::new(
                    BufReader::new(session_read),
                    session_write,
                    Some(session_id),
                    Arc::clone(&out),
                    retain_write_until_reader_stops,
                ),
                out,
                Some(streams.into()),
            ),
            [control_peer, session_peer],
            event_rx,
            chat_rx,
            raw_rx,
        )
    }

    /// The current session id, atomically paired with the session socket in
    /// [`Connection::write`].
    pub async fn session_id(&self) -> String {
        self.session.current_session_id().await
    }

    /// The generation of the current session socket. Callers capture this
    /// at submission time and pass it to
    /// [`send_session_request_for_generation`](Self::send_session_request_for_generation)
    /// so a request that lost a `/clear` race can never execute in the
    /// replacement session.
    pub async fn session_generation(&self) -> u64 {
        self.session.current_generation().await
    }

    /// Send a request on the control socket.
    pub async fn send_control_request(&self, request: Value) -> Result<Value, String> {
        self.control.send(request).await
    }

    /// Send a request on the session socket. The current session id is
    /// stamped into the request under the same lock that publishes the
    /// session write half, so a `/clear` restart can never write a request
    /// bearing the old id to the new socket.
    pub async fn send_session_request(&self, request: Value) -> Result<Value, String> {
        self.session.send_on_session(request).await
    }

    /// Send a session request only if the connection still belongs to
    /// `expected_generation`.
    ///
    /// The generation check and session-id stamp happen atomically under the
    /// connection's write lock, so a request submitted before a `/clear`
    /// cannot be stamped with the replacement session's id even when its
    /// send is delayed (for example by repository-context collection).
    pub async fn send_session_request_for_generation(
        &self,
        request: Value,
        expected_generation: u64,
    ) -> Result<Value, String> {
        self.session
            .send_on_session_for_generation(request, expected_generation)
            .await
    }

    /// Open an auxiliary connection on the session socket.
    ///
    /// `log`/`debug` streaming ops monopolise their connection, so the TUI
    /// opens a dedicated session connection for them. The daemon tracks
    /// these connections as session-owned and closes them when the session
    /// dies.
    pub async fn open_aux_stream(&self) -> Result<tokio::net::UnixStream, String> {
        self.open_session_stream(&self.session_id().await).await
    }

    async fn open_session_stream(
        &self,
        session_id: &str,
    ) -> Result<tokio::net::UnixStream, String> {
        #[cfg(test)]
        if let Some(streams) = self.aux_streams.lock().await.as_mut() {
            return streams
                .pop_front()
                .ok_or_else(|| "no fake auxiliary stream available".to_owned());
        }
        let state_root = gremlins::config::state_root();
        socket::connect_session_socket(&state_root, session_id).await
    }

    /// Send exactly one correction on a socket pinned to the operator's execution.
    /// This connection never forwards display frames to either TUI event stream.
    pub async fn deliver_correction(
        &self,
        execution: &Execution,
        id: u64,
        text: &str,
    ) -> Result<(), String> {
        self.selected_input(
            execution,
            json!({"cmd":"message", "req_id":id.to_string(), "text":text}),
        )
        .await
    }

    /// Send native input to exactly this execution. Queued is not delivery.
    /// Cloning the handle before waiting lets controls unblock a pending message.
    pub async fn selected_input(
        &self,
        execution: &Execution,
        command: Value,
    ) -> Result<(), String> {
        self.selected_input_at(self.input_epoch(), execution, command)
            .await
    }

    pub fn input_epoch(&self) -> u64 {
        self.input_epoch.load(Ordering::SeqCst)
    }

    pub async fn selected_input_at(
        &self,
        epoch: u64,
        execution: &Execution,
        command: Value,
    ) -> Result<(), String> {
        let key = (
            execution.run_id.clone(),
            execution.stage_run_id.clone(),
            execution.nonce,
        );
        let input = {
            let _session_guard = self.session_recreate.lock().await;
            let cached = {
                let mut inputs = self.selected_inputs.lock().unwrap();
                if self.input_epoch.load(Ordering::SeqCst) != epoch {
                    return Err("input selection invalidated".into());
                }
                if inputs
                    .get(&key)
                    .is_some_and(|selected| selected.input.is_failed())
                {
                    inputs.remove(&key);
                }
                inputs.get_mut(&key).map(|selected| {
                    selected.epoch = epoch;
                    Arc::clone(&selected.input)
                })
            };
            if let Some(input) = cached {
                input
            } else {
                let req_id = command["req_id"]
                    .as_str()
                    .filter(|id| !id.is_empty())
                    .ok_or("input requires nonempty string 'req_id'")?;
                let session = self.session_id().await;
                let stream = self.open_aux_stream().await?;
                let input = Arc::new(
                    crate::input::InputClient::bind(
                        stream,
                        execution.input_request(&session, req_id),
                    )
                    .await?,
                );
                let mut inputs = self.selected_inputs.lock().unwrap();
                if self.input_epoch.load(Ordering::SeqCst) != epoch {
                    return Err("input selection invalidated".into());
                }
                inputs.insert(
                    key.clone(),
                    SelectedInput {
                        input: Arc::clone(&input),
                        epoch,
                    },
                );
                input
            }
        };
        let receipt = {
            let _inputs = self.selected_inputs.lock().unwrap();
            if self.input_epoch.load(Ordering::SeqCst) != epoch {
                return Err("input selection invalidated".into());
            }
            // Registration and selection release are serialized; waiting is not.
            input.send(command)
        };
        let result = receipt.await;
        let mut inputs = self.selected_inputs.lock().unwrap();
        if inputs.get(&key).is_some_and(|selected| {
            selected.epoch != self.input_epoch.load(Ordering::SeqCst)
                && Arc::ptr_eq(&selected.input, &input)
                && !input.has_pending()
        }) {
            inputs.remove(&key);
        }
        result
    }

    /// Release idle handles, retaining bindings needed to unblock queued input.
    pub fn release_inputs(&self) {
        let mut inputs = self.selected_inputs.lock().unwrap();
        self.input_epoch.fetch_add(1, Ordering::SeqCst);
        inputs.retain(|_, selected| selected.input.has_pending());
    }

    fn invalidate_inputs(&self) {
        let mut inputs = self.selected_inputs.lock().unwrap();
        self.input_epoch.fetch_add(1, Ordering::SeqCst);
        for selected in inputs.values() {
            selected.input.close();
        }
        inputs.clear();
    }

    /// Open a dedicated session connection for a streaming log follow.
    pub async fn follow_log(
        &self,
        id: &str,
    ) -> Result<(mpsc::UnboundedReceiver<Value>, tokio::task::JoinHandle<()>), String> {
        let session_id = self.session_id().await;
        let mut stream = self.open_aux_stream().await?;

        let request =
            serde_json::json!({"op": "log", "id": id, "follow": true, "session_id": session_id});
        socket::write_json_line(&mut stream, &request).await?;

        let (tx, rx) = mpsc::unbounded_channel();
        let handle = tokio::spawn(async move {
            let mut reader = BufReader::new(stream);
            while let Some(line) = socket::read_json_line(&mut reader).await.ok().flatten() {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });

        Ok((rx, handle))
    }

    /// Passively observe a run on a dedicated session connection.
    pub async fn follow_run(
        &self,
        id: &str,
    ) -> Result<(mpsc::Receiver<Value>, tokio::task::JoinHandle<()>), String> {
        self.follow_watch(id, None, None).await
    }

    /// Observe a run or an exact stage invocation without acquiring conversation control.
    pub async fn follow_watch(
        &self,
        run_id: &str,
        stage: Option<&str>,
        stage_run_id: Option<&str>,
    ) -> Result<(mpsc::Receiver<Value>, tokio::task::JoinHandle<()>), String> {
        let session_id = self.session_id().await;
        let stream = self.open_aux_stream().await?;
        follow_watch(stream, &session_id, run_id, stage, stage_run_id, true).await
    }

    /// Read persisted history together with its native handoff watermark.
    pub async fn read_blob_checkpoint(
        &self,
        id: &str,
        blob: &str,
        tail: usize,
    ) -> Result<(Vec<String>, Option<u64>, Option<Vec<u64>>), String> {
        let request = serde_json::json!({
            "op": "read_blob",
            "id": id,
            "blob": blob,
            "tail": tail,
        });
        let resp = self.send_session_request(request).await?;
        check_response(&resp)?;
        let lines: Vec<String> = resp
            .get("lines")
            .and_then(|v| v.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default();
        let covered_sequences = resp["covered_sequences"]
            .as_array()
            .map(|sequences| sequences.iter().filter_map(Value::as_u64).collect());
        Ok((lines, resp["through_sequence"].as_u64(), covered_sequences))
    }

    /// Read the gremlin's hermetic definition tree.
    pub async fn read_definition(&self, id: &str) -> Result<serde_json::Value, String> {
        let request = serde_json::json!({
            "op": "read_definition",
            "id": id,
        });
        let resp = self.send_session_request(request).await?;
        check_response(&resp)?;
        Ok(resp)
    }

    /// Close the current session and create a fresh one.
    ///
    /// Used by `/clear` (releases the old chat gremlin and starts a fresh
    /// conversation) rather than the old `stop` + client-side `chat_id`
    /// dance. The old session socket is closed by the daemon after its
    /// `close_session` ack.
    pub async fn recreate_session(&self) -> Result<String, String> {
        let _recreate_guard = self.session_recreate.lock().await;

        self.session.write.lock().await.retired = true;
        self.invalidate_inputs();
        let close_request = serde_json::json!({"op": "close_session"});
        let _ = self
            .session
            .send_with(close_request, true, None, true)
            .await?;

        let create_request = serde_json::json!({"op": "create_session"});
        let resp = self.control.send(create_request).await?;
        let (new_session_id, initial_run) = parse_session_setup(&resp)?;

        #[cfg(test)]
        {
            let mut write = self.session.write.lock().await;
            if matches!(&write.write_half, RequestWriter::Fake(_)) {
                write.session_id = Some(new_session_id);
                write.generation += 1;
                write.retired = false;
                drop(write);
                return Ok(initial_run);
            }
        }

        let state_root = gremlins::config::state_root();
        let stream = socket::connect_session_socket(&state_root, &new_session_id).await?;
        let (read_half, write_half) = stream.into_split();
        let reader = BufReader::new(read_half);
        self.session
            .restart(reader, write_half, new_session_id)
            .await;
        Ok(initial_run)
    }

    /// Retire the session transport and abort its background readers.
    pub async fn shutdown(&self) {
        let _recreate_guard = self.session_recreate.lock().await;
        self.session.write.lock().await.retired = true;
        self.session.write.lock().await.generation += 1;
        self.invalidate_inputs();
        self.control.shutdown().await;
        self.session.shutdown().await;
    }

    /// A sender for daemon events, so a caller can inject a locally-detected
    /// error (e.g. a failed chat request) into the same stream the TUI's
    /// event loop consumes.
    pub fn chat_sender(&self) -> mpsc::UnboundedSender<ChatEvent> {
        self.out.chat_tx.clone()
    }
}

#[cfg(test)]
async fn follow_run(
    stream: tokio::net::UnixStream,
    session_id: &str,
    id: &str,
) -> Result<(mpsc::Receiver<Value>, tokio::task::JoinHandle<()>), String> {
    follow_watch(stream, session_id, id, None, None, true).await
}

impl crate::daemon_client::transport::ChatTransport for DaemonClient {
    fn state(
        &self,
    ) -> crate::daemon_client::transport::BoxFuture<
        '_,
        crate::daemon_client::transport::TransportState,
    > {
        Box::pin(async move {
            let write = self.session.write.lock().await;
            crate::daemon_client::transport::TransportState {
                generation: write.generation,
                session_id: write.session_id.clone().unwrap_or_default(),
                retired: write.retired,
            }
        })
    }
    fn send(
        &self,
        request: Value,
        generation: u64,
    ) -> crate::daemon_client::transport::BoxFuture<'_, Result<ReplyEnvelope, String>> {
        Box::pin(
            self.session
                .send_with(request, true, Some(generation), false),
        )
    }
    fn open_watch(
        &self,
        session: String,
        run: String,
        replay: bool,
    ) -> crate::daemon_client::transport::BoxFuture<
        '_,
        Result<(mpsc::Receiver<Value>, tokio::task::JoinHandle<()>), String>,
    > {
        Box::pin(async move {
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                let stream = self.open_session_stream(&session).await?;
                follow_watch(stream, &session, &run, None, None, replay).await
            })
            .await
            .map_err(|_| "session chat watch timed out".to_owned())?
        })
    }
    fn chat_sender(&self) -> mpsc::UnboundedSender<ChatEvent> {
        self.out.chat_tx.clone()
    }
    fn publish_raw(&self, frame: Value) {
        let _ = self.out.raw_tx.send(frame);
    }
}

fn check_response(response: &Value) -> Result<(), String> {
    if response["type"] == "error" {
        return Err(response["message"]
            .as_str()
            .unwrap_or("unknown error")
            .to_owned());
    }
    Ok(())
}

fn parse_session_setup(response: &Value) -> Result<(String, String), String> {
    check_response(response)?;
    let required = |field: &str| {
        response
            .get(field)
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| format!("create_session response missing '{field}'"))
    };
    Ok((required("session_id")?, required("chat_run_id")?))
}

/// Connect to the executor daemon, create a session, and return the client
/// handle plus receivers for unsolicited [`EventKind`] values (lifecycle events),
/// chat events tagged with the client turn id, and raw JSON lines.
pub async fn connect() -> Result<
    (
        DaemonClient,
        mpsc::UnboundedReceiver<EventKind>,
        mpsc::UnboundedReceiver<ChatEvent>,
        mpsc::UnboundedReceiver<Value>,
        String,
    ),
    String,
> {
    let (event_tx, event_rx) = mpsc::unbounded_channel();
    let (chat_tx, chat_rx) = mpsc::unbounded_channel();
    let (raw_tx, raw_rx) = mpsc::unbounded_channel();
    let out = Arc::new(OutState {
        event_tx,
        chat_tx,
        raw_tx,
    });

    // 0. Version-check before sending anything else.
    let mut control_stream = crate::spawn::ensure_executor().await?;
    crate::spawn::check_version(&mut control_stream).await?;

    // 1. Connect the control socket and hand it to a permanent reader
    //    before sending `create_session`, so the create response and any
    //    events that follow it are never dropped from a transient
    //    `BufReader`.
    let (control_read_half, mut control_write_half) = control_stream.into_split();
    let mut control_reader = BufReader::new(control_read_half);

    let create_request = serde_json::json!({"op": "create_session"});
    socket::write_json_line(&mut control_write_half, &create_request).await?;
    let create_resp = match socket::read_json_line(&mut control_reader).await? {
        Some(v) => v,
        None => return Err("executor closed connection during create_session".to_string()),
    };
    let (session_id, initial_run) = parse_session_setup(&create_resp)?;

    let control = Connection::new(
        control_reader,
        control_write_half,
        None,
        Arc::clone(&out),
        #[cfg(test)]
        false,
    );

    // 2. Connect the fresh session socket and hand it a permanent reader.
    let state_root = gremlins::config::state_root();
    let session_stream = socket::connect_session_socket(&state_root, &session_id).await?;
    let (session_read_half, session_write_half) = session_stream.into_split();
    let session_reader = BufReader::new(session_read_half);
    let session = Connection::new(
        session_reader,
        session_write_half,
        Some(session_id),
        Arc::clone(&out),
        #[cfg(test)]
        false,
    );

    Ok((
        DaemonClient::new(
            control,
            session,
            out,
            #[cfg(test)]
            None,
        ),
        event_rx,
        chat_rx,
        raw_rx,
        initial_run,
    ))
}

/// Background reader: deserialise every incoming line from one connection.
///
/// Unsolicited [`EventKind`] values are classified first and forwarded
/// to the TUI event loop. Everything else is treated as a response to the
/// oldest pending request (FIFO). If no request is waiting, the line is
/// forwarded as a raw JSON value.
async fn read_loop(
    mut reader: BufReader<OwnedReadHalf>,
    out: Arc<OutState>,
    responses: Arc<Mutex<VecDeque<oneshot::Sender<ReplyEnvelope>>>>,
) {
    loop {
        let value = match socket::read_json_line(&mut reader).await {
            Ok(Some(v)) => v,
            Ok(None) | Err(_) => break,
        };

        // Classify event_lagged notifications first — they don't
        // deserialize as EventKind and would otherwise be misrouted
        // to a pending response waiter, corrupting FIFO alignment.
        if value.get("type").and_then(|v| v.as_str()) == Some("event_lagged") {
            let _ = out.raw_tx.send(value);
            continue;
        }

        // Classify as an EventKind next — unsolicited events can arrive
        // at any time, even when a request is pending.
        if let Ok(event) = serde_json::from_value::<EventKind>(value.clone()) {
            if !event.is_chat_event() {
                let _ = out.event_tx.send(event);
                continue;
            }
            // Display comes exclusively from the passive bus watch. Retire legacy
            // chat frames, but let bare errors/warnings reach the response FIFO.
            let bare_response = matches!(
                event,
                EventKind::Error { .. } | EventKind::SystemWarning { .. }
            ) && value.get("chat_turn").and_then(Value::as_str).is_none();
            if !bare_response {
                continue;
            }
        }

        // Not an event — deliver as a response to the oldest pending request.
        let response_tx = {
            let mut guard = responses.lock().await;
            guard.pop_front()
        };

        if let Some(tx) = response_tx {
            let _ = tx.send(stamp_reply(value));
            continue;
        }

        // Forward as a raw line (log_line, status, etc.).
        let _ = out.raw_tx.send(value);
    }

    // Drop all pending response senders so waiters see "connection
    // closed" instead of hanging forever.
    responses.lock().await.clear();
}

#[cfg(test)]
mod run_follow_tests {
    use super::*;
    use tokio::io::AsyncWriteExt;
    use tokio::net::UnixStream;
    use tokio::time::{timeout, Duration};

    fn ack() -> Value {
        json!({"type":"watched", "scope":"run", "id":"run", "replay":true, "stage":null, "stage_run_id":null})
    }

    #[tokio::test]
    async fn waits_for_ack_and_sends_only_passive_watch() {
        let (client, peer) = UnixStream::pair().unwrap();
        let mut peer = BufReader::new(peer);
        let mut pending = tokio::spawn(follow_run(client, "owner", "run"));
        assert_eq!(
            socket::read_json_line(&mut peer).await.unwrap().unwrap(),
            json!({"op":"watch", "scope":"run", "id":"run", "session_id":"owner", "replay":true})
        );
        assert!(timeout(Duration::from_millis(20), &mut pending)
            .await
            .is_err());
        let frame = json!({"type":"stream_chunk", "text":"answer"});
        let payload = format!("{}\n{frame}\n", ack());
        peer.get_mut().write_all(payload.as_bytes()).await.unwrap();
        let (mut rx, handle) = timeout(Duration::from_secs(1), pending)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            timeout(Duration::from_secs(1), rx.recv()).await.unwrap(),
            Some(frame)
        );
        assert!(
            timeout(Duration::from_millis(20), socket::read_json_line(&mut peer))
                .await
                .is_err(),
            "passive attachment must not send commands"
        );
        drop(peer);
        timeout(Duration::from_secs(1), handle)
            .await
            .unwrap()
            .unwrap();
        assert!(rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn rejects_errors_eof_malformed_and_wrong_acknowledgments() {
        let mut cases = vec![
            (
                Some(json!({"type":"error", "message":"gremlin run is not running"}).to_string()),
                "gremlin run is not running",
            ),
            (None, "closed connection"),
            (Some("not json".to_owned()), ""),
            (Some(json!({"type":"ready"}).to_string()), "unexpected"),
        ];
        for field in ["type", "scope", "id"] {
            let mut wrong = ack();
            wrong[field] = json!("wrong");
            cases.push((Some(wrong.to_string()), "unexpected"));
        }
        for (response, expected) in cases {
            let (client, peer) = UnixStream::pair().unwrap();
            let mut peer = BufReader::new(peer);
            let pending = tokio::spawn(follow_run(client, "owner", "run"));
            timeout(Duration::from_secs(1), socket::read_json_line(&mut peer))
                .await
                .expect("passive attach request was not sent")
                .unwrap()
                .unwrap();
            if let Some(response) = response {
                peer.get_mut()
                    .write_all(format!("{response}\n").as_bytes())
                    .await
                    .unwrap();
                // A rejected response must fail without waiting for EOF.
                let error = timeout(Duration::from_secs(1), pending)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap_err();
                assert!(error.contains(expected), "{error}");
                drop(peer);
            } else {
                // Only the EOF case closes the peer before awaiting the result.
                drop(peer);
                let error = timeout(Duration::from_secs(1), pending)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap_err();
                assert!(error.contains(expected), "{error}");
            }
        }
    }

    #[tokio::test]
    async fn rejects_missing_or_mismatched_selector_fields_without_waiting_for_frames() {
        for (field, value) in [
            ("replay", None),
            ("replay", Some(json!(false))),
            ("replay", Some(json!("true"))),
            ("stage", None),
            ("stage", Some(json!("build"))),
            ("stage_run_id", None),
            ("stage_run_id", Some(json!("invocation"))),
            ("type", Some(json!("attached"))),
            ("scope", Some(json!("conversation"))),
        ] {
            let (client, peer) = UnixStream::pair().unwrap();
            let mut peer = BufReader::new(peer);
            let pending = tokio::spawn(follow_run(client, "owner", "run"));
            socket::read_json_line(&mut peer).await.unwrap().unwrap();
            let mut response = ack();
            response.as_object_mut().unwrap().remove(field);
            if let Some(value) = value {
                response[field] = value;
            }
            socket::write_json_line(peer.get_mut(), &response)
                .await
                .unwrap();
            // Keep the socket open and send no checkpoint: negotiation must fail immediately.
            let error = timeout(Duration::from_secs(1), pending)
                .await
                .unwrap()
                .unwrap()
                .unwrap_err();
            assert!(error.contains("unexpected watch acknowledgment"), "{error}");
            assert!(socket::read_json_line(&mut peer).await.unwrap().is_none());
        }
    }

    #[tokio::test]
    async fn exact_watch_uses_only_auxiliary_current_session_and_rejects_wrong_identity() {
        for wrong_field in [None, Some("stage"), Some("stage_run_id")] {
            let (stream, peer) = UnixStream::pair().unwrap();
            let (client, [control, session]) = DaemonClient::fake_with_aux_streams(
                json!({"session_id":"current-owner", "chat_run_id":"session_chat"}),
                vec![stream],
            );
            let client = Arc::new(client);
            let watcher = Arc::clone(&client);
            let pending = tokio::spawn(async move {
                watcher
                    .follow_watch("run", Some("build"), Some("invocation"))
                    .await
            });
            let mut peer = BufReader::new(peer);
            assert_eq!(
                socket::read_json_line(&mut peer).await.unwrap().unwrap(),
                json!({"op":"watch", "scope":"run", "id":"run",
                    "session_id":"current-owner", "replay":true,
                    "stage":"build", "stage_run_id":"invocation"})
            );
            let mut response = ack();
            response["stage"] = json!("build");
            response["stage_run_id"] = json!("invocation");
            if let Some(field) = wrong_field {
                response[field] = json!("other");
            }
            let frame = json!({"type":"replay_checkpoint", "complete":true});
            peer.get_mut()
                .write_all(format!("{response}\n{frame}\n").as_bytes())
                .await
                .unwrap();
            let result = timeout(Duration::from_secs(1), pending)
                .await
                .unwrap()
                .unwrap();
            if wrong_field.is_some() {
                assert!(result
                    .unwrap_err()
                    .contains("unexpected watch acknowledgment"));
            } else {
                let (mut rx, handle) = result.unwrap();
                assert_eq!(
                    timeout(Duration::from_secs(1), rx.recv()).await.unwrap(),
                    Some(frame)
                );
                handle.abort();
                let _ = handle.await;
            }
            let mut control = BufReader::new(control);
            let mut session = BufReader::new(session);
            assert!(timeout(Duration::from_millis(20), async {
                tokio::select! {
                    request = socket::read_json_line(&mut control) => panic!("watch used control: {request:?}"),
                    request = socket::read_json_line(&mut session) => panic!("watch used primary session: {request:?}"),
                }
            }).await.is_err());
            client.shutdown().await;
        }
    }

    #[tokio::test]
    async fn forwards_native_frames_unchanged_including_buffered_frames_after_ack() {
        let frames = vec![
            json!({"type":"stream_chunk", "text":"answer"}),
            json!({"type":"reasoning_chunk", "text":"thinking"}),
            json!({"type":"exec_output", "id":"run", "is_stderr":false, "text":"stdout", "ts":"now"}),
            json!({"type":"exec_output", "id":"run", "is_stderr":true, "text":"stderr", "ts":"now"}),
            json!({"type":"log_line", "id":"run", "line":"log"}),
            json!({"type":"stage_boundary", "id":"run", "stage":"exec", "stage_type":"exec", "active":true}),
            json!({"type":"stage_transition", "id":"run", "stage":"review"}),
            json!({"type":"history_gap", "id":"run", "reason":"retention"}),
            json!({"type":"replay_checkpoint", "id":"run", "complete":false}),
            json!({"type":"stream_reset"}),
            json!({"type":"lagged", "skipped":2}),
            json!({"type":"run_completed", "id":"run", "exit_code":0}),
        ];
        let (client, peer) = UnixStream::pair().unwrap();
        let outgoing = frames.clone();
        let server = tokio::spawn(async move {
            let mut peer = BufReader::new(peer);
            socket::read_json_line(&mut peer).await.unwrap().unwrap();
            let payload = std::iter::once(ack())
                .chain(outgoing)
                .map(|frame| format!("{frame}\n"))
                .collect::<String>();
            peer.get_mut().write_all(payload.as_bytes()).await.unwrap();
        });
        let (mut rx, handle) = follow_run(client, "owner", "run").await.unwrap();
        assert_eq!(rx.max_capacity(), 256);
        for frame in frames {
            assert_eq!(
                timeout(Duration::from_secs(1), rx.recv()).await.unwrap(),
                Some(frame)
            );
        }
        assert!(timeout(Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .is_none());
        handle.await.unwrap();
        server.await.unwrap();
    }
}

#[cfg(test)]
mod replay_fallback_tests {
    use super::*;
    use crate::tui::watch_replay::replay_and_dedup;
    use tokio::net::UnixStream;
    use tokio::time::{timeout, Duration};

    async fn read(reader: &mut BufReader<UnixStream>) -> Value {
        timeout(Duration::from_secs(2), socket::read_json_line(reader))
            .await
            .expect("socket request timed out")
            .unwrap()
            .expect("socket closed unexpectedly")
    }

    async fn output(rx: &mut mpsc::UnboundedReceiver<Value>) -> Value {
        timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("replay output timed out")
            .expect("replay output closed")
    }

    fn unwrap_line(frame: Value) -> Value {
        assert_eq!(frame["type"], "view_log");
        assert_eq!(frame["id"], "run");
        assert_eq!(frame["generation"], 73);
        serde_json::from_str(frame["line"].as_str().unwrap()).unwrap()
    }

    async fn fallback(history_error: bool) {
        let (native, native_peer) = UnixStream::pair().unwrap();
        let (replacement, replacement_peer) = UnixStream::pair().unwrap();
        let (client, [control, session]) = DaemonClient::fake_with_aux_streams(
            json!({"session_id":"owner", "chat_run_id":"session_chat"}),
            vec![native, replacement],
        );
        let client = Arc::new(client);
        let (tx, mut rx) = mpsc::unbounded_channel();
        let replay = tokio::spawn(replay_and_dedup(
            Arc::clone(&client),
            "run".into(),
            String::new(),
            String::new(),
            73,
            tx,
        ));
        let mut native = BufReader::new(native_peer);
        assert_eq!(
            read(&mut native).await,
            json!({"op":"watch", "scope":"run", "id":"run", "session_id":"owner", "replay":true})
        );
        socket::write_json_line(
            native.get_mut(),
            &json!({"type":"error", "message":"run attachment unsupported"}),
        )
        .await
        .unwrap();
        let mut replacement = BufReader::new(replacement_peer);
        let mut session = BufReader::new(session);
        let mut control = BufReader::new(control);
        let request = timeout(Duration::from_secs(2), async {
            tokio::select! {
                request = socket::read_json_line(&mut session) => request.unwrap().unwrap(),
                request = socket::read_json_line(&mut replacement) => panic!("fallback opened a replacement follow: {request:?}"),
            }
        }).await.expect("fallback did not request bounded disk history");
        assert_eq!(
            request,
            json!({"op":"read_blob", "id":"run", "blob":"log", "tail":500, "session_id":"owner"})
        );
        // Rejection permits only a bounded persisted tail, never a replacement follow.
        if history_error {
            socket::write_json_line(
                session.get_mut(),
                &json!({"type":"error", "message":"permission denied: original diagnostic"}),
            )
            .await
            .unwrap();
        } else {
            socket::write_json_line(
                session.get_mut(),
                &json!({"type":"blob", "lines":[
                    "[history-ts] repeated", "[history-ts] repeated", "plain history"
                ]}),
            )
            .await
            .unwrap();
        }
        let frame = output(&mut rx).await;
        assert!(frame.get("native").is_none());
        let diagnostic = unwrap_line(frame);
        assert!(diagnostic["line"]
            .as_str()
            .unwrap()
            .contains("native run follow unavailable"));
        assert!(diagnostic["line"]
            .as_str()
            .unwrap()
            .contains("bounded persisted tail only (no live follow)"));
        if history_error {
            let frame = output(&mut rx).await;
            assert!(frame.get("native").is_none());
            let error = unwrap_line(frame);
            assert_eq!(error["type"], "log_line");
            assert_eq!(
                error["line"],
                "history unavailable (log): permission denied: original diagnostic"
            );
        } else {
            let warning = output(&mut rx).await;
            assert!(warning.get("native").is_none());
            assert_eq!(
                unwrap_line(warning),
                json!({"type":"log_line", "id":"run",
                "line":"history discontinuity: bounded persisted tail (up to 500 lines); persisted tail and original stream may overlap; possible overlap is preserved, not deduplicated"})
            );
            for text in ["repeated", "repeated", "plain history"] {
                assert_eq!(
                    {
                        let frame = output(&mut rx).await;
                        assert!(frame.get("native").is_none());
                        unwrap_line(frame)
                    },
                    json!({"type":"log_line", "id":"run", "line":text})
                );
            }
        }
        assert_eq!(
            output(&mut rx).await,
            json!({"type":"view_error", "id":"run",
            "generation":73, "force":true,
            "message":"native run follow unavailable; showing bounded persisted tail only, no live updates"})
        );
        timeout(Duration::from_secs(2), replay)
            .await
            .unwrap()
            .unwrap();
        assert!(rx.recv().await.is_none(), "unexpected extra replay output");
        assert!(socket::read_json_line(&mut native).await.unwrap().is_none());
        assert!(timeout(Duration::from_millis(100), async {
            tokio::select! {
                request = socket::read_json_line(&mut control) => panic!("unexpected shared control request: {request:?}"),
                request = socket::read_json_line(&mut session) => panic!("extra disk request: {request:?}"),
                request = socket::read_json_line(&mut replacement) => panic!("replacement follow: {request:?}"),
            }
        }).await.is_err());
        client.shutdown().await;
    }

    struct Disk {
        definition: Value,
        request: Value,
        response: Value,
    }

    struct NativeCase {
        stage: &'static str,
        frames: Vec<Value>,
        disk: Option<Disk>,
        before_response: Vec<Value>,
        after_response: Vec<Value>,
        expected: Vec<Value>,
        live: Vec<Value>,
    }

    async fn native_handoff(mut case: NativeCase) {
        let checkpoint = case.frames.last().unwrap().clone();
        assert_eq!(checkpoint["type"], "replay_checkpoint");
        let checkpoint_index =
            case.expected.len() - case.before_response.len() - case.after_response.len();
        case.expected.insert(checkpoint_index, checkpoint);
        let native_start = case.expected.len()
            - case.frames.len()
            - case.before_response.len()
            - case.after_response.len();
        let native_frames: Vec<_> = case
            .frames
            .iter()
            .chain(&case.before_response)
            .chain(&case.after_response)
            .cloned()
            .collect();
        let (stream, peer) = UnixStream::pair().unwrap();
        let (replacement, replacement_peer) = UnixStream::pair().unwrap();
        let (client, [control, session]) = DaemonClient::fake_with_aux_streams(
            json!({"session_id":"owner", "chat_run_id":"session_chat"}),
            vec![stream, replacement],
        );
        let client = Arc::new(client);
        let (tx, mut rx) = mpsc::unbounded_channel();
        let replay = tokio::spawn(replay_and_dedup(
            Arc::clone(&client),
            "run".into(),
            case.stage.into(),
            case.stage.into(),
            73,
            tx,
        ));
        let mut peer = BufReader::new(peer);
        let mut session = BufReader::new(session);
        let mut control = BufReader::new(control);
        let mut replacement = BufReader::new(replacement_peer);
        assert_eq!(
            read(&mut peer).await,
            json!({"op":"watch", "scope":"run", "id":"run", "session_id":"owner", "replay":true})
        );
        // One write also exercises frames buffered alongside the attach acknowledgment.
        use tokio::io::AsyncWriteExt;
        let mut wire = format!(
            "{}\n",
            json!({"type":"watched", "scope":"run", "id":"run",
            "replay":true, "stage":null, "stage_run_id":null})
        );
        for frame in &case.frames {
            wire.push_str(&format!("{frame}\n"));
        }
        peer.get_mut().write_all(wire.as_bytes()).await.unwrap();
        if let Some(disk) = case.disk {
            assert_eq!(
                read(&mut session).await,
                json!({"op":"read_definition", "id":"run", "session_id":"owner"})
            );
            socket::write_json_line(session.get_mut(), &disk.definition)
                .await
                .unwrap();
            assert_eq!(read(&mut session).await, disk.request);
            // Never send these until read_blob is pending; persistence may lead delivery.
            for frame in &case.before_response {
                socket::write_json_line(peer.get_mut(), frame)
                    .await
                    .unwrap();
            }
            tokio::task::yield_now().await;
            socket::write_json_line(session.get_mut(), &disk.response)
                .await
                .unwrap();
        } else {
            assert!(case.before_response.is_empty());
        }
        for frame in &case.after_response {
            socket::write_json_line(peer.get_mut(), frame)
                .await
                .unwrap();
        }
        let watched =
            json!({"type":"watched", "id":"run", "replay":true, "stage":null, "stage_run_id":null});
        let wrapper = output(&mut rx).await;
        assert_eq!(wrapper["native"], watched);
        assert_eq!(unwrap_line(wrapper), watched);
        for (index, expected) in case.expected.into_iter().enumerate() {
            let wrapper = output(&mut rx).await;
            if index < native_start {
                assert!(
                    wrapper.get("native").is_none(),
                    "disk history must not establish liveness"
                );
            } else {
                assert_eq!(wrapper["native"], native_frames[index - native_start]);
            }
            let actual = unwrap_line(wrapper);
            if expected["line"] == "history_gap" {
                assert_eq!(actual["type"], "log_line");
                assert_eq!(actual["id"], "run");
                assert!(actual["line"].as_str().unwrap().contains("history_gap"));
            } else {
                assert_eq!(actual, expected);
            }
        }
        // These are new original-socket emissions, even if byte-identical to replay.
        for frame in case.live {
            socket::write_json_line(peer.get_mut(), &frame)
                .await
                .unwrap();
            let wrapper = output(&mut rx).await;
            assert_eq!(wrapper["native"], frame);
            assert_eq!(unwrap_line(wrapper), frame);
        }
        assert!(timeout(Duration::from_millis(100), async {
            tokio::select! {
                request = socket::read_json_line(&mut control) => panic!("unexpected shared control request: {request:?}"),
                request = socket::read_json_line(&mut session) => panic!("unexpected disk read: {request:?}"),
                request = socket::read_json_line(&mut replacement) => panic!("replacement attach: {request:?}"),
                frame = rx.recv() => panic!("checkpoint or extra output: {frame:?}"),
            }
        }).await.is_err());
        assert!(
            !replay.is_finished(),
            "original subscription ended prematurely"
        );
        replay.abort();
        assert!(replay.await.unwrap_err().is_cancelled());
        assert_eq!(
            timeout(Duration::from_secs(2), socket::read_json_line(&mut peer))
                .await
                .expect("native reader leaked after cancellation")
                .unwrap(),
            None
        );
        client.shutdown().await;
    }

    #[tokio::test]
    async fn native_replay_handoff_cases() {
        let chunk = |text: &str| json!({"type":"stream_chunk", "text":text});
        let log = |text: &str| json!({"type":"log_line", "id":"run", "line":text});
        let exec = |sequence, stderr| {
            json!({"type":"exec_output", "id":"run",
            "is_stderr":stderr, "ts":"now", "text":"same", "sequence":sequence})
        };
        let disk_exec = json!({"type":"exec_output", "id":"run",
            "is_stderr":false, "ts":"", "text":"same"});
        let checkpoint = |complete| json!({"type":"replay_checkpoint", "complete":complete});
        let gap = json!({"type":"history_gap", "id":"run"});
        // Exact diagnostics and their position are part of the handoff contract.
        let warnings = vec![
            log("history_gap: native replay history is incomplete"),
            log("history discontinuity: bounded persisted tail (up to 500 lines); persisted tail and original stream may overlap; possible overlap is preserved, not deduplicated; stage history is not execution-scoped and may include other executions"),
        ];
        // Match the diagnostic at this position without coupling to JSON formatting.
        let gap_log = log("history_gap");
        let disk = |stage: &str, kind: &str, blob: &str, response| Disk {
            definition: json!({"stages":[{"name":"A", "type":"exec"}, {"name":stage, "type":kind}]}),
            request: json!({"op":"read_blob", "id":"run", "blob":blob, "tail":500, "session_id":"owner"}),
            response,
        };
        let boundary = json!({"type":"stage_boundary", "id":"run", "stage":"build"});
        let build_completed = json!({"type":"stage_completed", "id":"run", "stage":"build"});
        let mut cases = vec![NativeCase {
            stage: "",
            frames: vec![
                boundary.clone(),
                chunk("same"),
                chunk("same"),
                checkpoint(true),
            ],
            disk: None,
            before_response: vec![],
            after_response: vec![],
            expected: vec![boundary, chunk("same"), chunk("same")],
            live: vec![build_completed.clone()],
        }];
        let mut expected = warnings.clone();
        expected.extend([
            chunk("older"),
            chunk("hellohello world buffered"),
            gap_log.clone(),
            chunk("hello"),
            chunk("hello"),
            json!({"type":"reasoning_chunk", "text":"same"}),
            log("operational log"),
            chunk(" world"),
            chunk(" buffered"),
        ]);
        cases.push(NativeCase {
            stage: "agent",
            frames: vec![gap.clone(), chunk("hello"), chunk("hello"),
                json!({"type":"reasoning_chunk", "text":"same"}),
                log("operational log"), chunk(" world"), checkpoint(false)],
            disk: Some(disk("agent", "agent", "artifacts/stream-agent.jsonl", json!({
                "lines": (["older", "hellohello world buffered"].map(|text|
                    json!({"type":"assistant", "message":{"content":[{"type":"text", "text":text}]}}).to_string()))
            }))),
            before_response: vec![chunk(" buffered")],
            after_response: vec![],
            expected,
            live: vec![chunk("hello"), json!({"type":"reasoning_chunk", "text":"same"})],
        });
        for (disk_count, third_before_response) in [(2, false), (2, true), (3, true)] {
            let third = exec(3, false);
            let mut expected = warnings.clone();
            expected.extend(vec![disk_exec.clone(); disk_count]);
            expected.extend([
                gap_log.clone(),
                exec(2, false),
                exec(2, true),
                log("same"),
                log("same"),
                third.clone(),
                build_completed.clone(),
            ]);
            cases.push(NativeCase {
                stage: "build",
                // Repeated text across stdout, stderr, and logs must retain type and order.
                frames: vec![
                    gap.clone(),
                    exec(2, false),
                    exec(2, true),
                    log("same"),
                    log("same"),
                    checkpoint(false),
                ],
                disk: Some(disk(
                    "build",
                    "exec",
                    "command_logs/exec-build.log",
                    json!({
                        "lines":vec!["same"; disk_count], "through_sequence":disk_count,
                        "covered_sequences":(1..=disk_count).collect::<Vec<_>>()
                    }),
                )),
                before_response: if third_before_response {
                    vec![third.clone()]
                } else {
                    vec![]
                },
                after_response: if third_before_response {
                    vec![build_completed.clone()]
                } else {
                    vec![third, build_completed.clone()]
                },
                expected,
                live: vec![exec(2, false), exec(2, true), log("same")],
            });
        }
        let stage_b_completed = json!({"type":"stage_completed", "id":"run", "stage":"B"});
        let stage_a = exec(10, false);
        let stage_b = exec(20, false);
        let mut expected = warnings;
        expected.extend([
            disk_exec,
            gap_log,
            stage_a.clone(),
            stage_b.clone(),
            stage_b_completed.clone(),
        ]);
        cases.push(NativeCase {
            stage: "B",
            frames: vec![gap, stage_a, stage_b.clone(), checkpoint(false)],
            disk: Some(disk(
                "B",
                "exec",
                "command_logs/exec-B.log",
                json!({
                    "lines":["same"], "through_sequence":20, "covered_sequences":[20]
                }),
            )),
            before_response: vec![],
            after_response: vec![stage_b_completed.clone()],
            expected,
            live: vec![stage_b, exec(15, false), exec(30, false), stage_b_completed],
        });
        for case in cases {
            native_handoff(case).await;
        }
    }

    #[tokio::test]
    async fn rejected_run_reads_only_bounded_disk_history() {
        fallback(false).await;
    }

    #[tokio::test]
    async fn rejected_run_surfaces_disk_error_without_live_subscription() {
        fallback(true).await;
    }
}

#[cfg(test)]
mod socketless_request_tests {
    use super::*;

    async fn bounded<T>(future: impl std::future::Future<Output = T>) -> T {
        tokio::time::timeout(std::time::Duration::from_secs(3), future)
            .await
            .expect("test timed out")
    }

    #[tokio::test]
    async fn daemon_client_session_request_is_rejected_during_recreate_and_after_shutdown() {
        daemon_client_retirement_rejects_without_writing(false).await;
    }

    #[tokio::test]
    async fn daemon_client_generation_request_is_rejected_during_recreate_and_after_shutdown() {
        daemon_client_retirement_rejects_without_writing(true).await;
    }

    async fn daemon_client_retirement_rejects_without_writing(generation_checked: bool) {
        let (client, mut requests, _events, _chat, _raw) =
            DaemonClient::fake_with_requests(json!({"session_id":"old", "chat_run_id":"reserved"}));
        let client = Arc::new(client);
        let generation = client.session_generation().await;
        let recreating_client = client.clone();
        let recreating = tokio::spawn(async move { recreating_client.recreate_session().await });
        let close = bounded(requests.recv()).await.unwrap();
        assert_eq!(
            close.request,
            json!({"op":"close_session", "session_id":"old"})
        );

        // Withhold the close reply: these must fail before recreation can finish.
        assert_daemon_client_requests_rejected(&client, generation_checked, generation).await;
        assert!(matches!(
            requests.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        assert!(!recreating.is_finished());
        close.reply.send(Ok(json!({"type":"closed"}))).unwrap();
        let create = bounded(requests.recv()).await.unwrap();
        assert_eq!(create.request, json!({"op":"create_session"}));
        create
            .reply
            .send(Ok(json!({"session_id":"new", "chat_run_id":"fresh"})))
            .unwrap();
        assert_eq!(bounded(recreating).await.unwrap().unwrap(), "fresh");

        bounded(client.shutdown()).await;
        // Use the current generation so a stale-generation check cannot mask a
        // missing retirement check after shutdown.
        let generation = client.session_generation().await;
        assert_daemon_client_requests_rejected(&client, generation_checked, generation).await;
        assert!(matches!(
            requests.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    async fn assert_daemon_client_requests_rejected(
        client: &DaemonClient,
        generation_checked: bool,
        generation: u64,
    ) {
        for request in [
            json!({"op":"status"}),
            json!({"op":"chat", "target":"execution", "message":"hello"}),
        ] {
            let response = if generation_checked {
                bounded(client.send_session_request_for_generation(request, generation)).await
            } else {
                bounded(client.send_session_request(request)).await
            };
            assert!(response.is_err(), "retired session request was accepted");
        }
    }

    #[tokio::test]
    async fn default_chat_is_raw_transport_without_watch_or_identity_publication() {
        use crate::daemon_client::transport::ChatTransport;
        let (client, mut requests, _events, mut chat, mut raw) = DaemonClient::fake_with_requests(
            json!({"session_id":"owner", "chat_run_id":"reserved"}),
        );
        let client = Arc::new(client);
        let sender = client.clone();
        let pending = tokio::spawn(async move {
            sender
                .send_session_request(json!({"op":"chat", "text":"hello"}))
                .await
        });
        let request = requests.recv().await.unwrap();
        assert_eq!(
            request.request,
            json!({"op":"chat", "text":"hello", "session_id":"owner"})
        );
        // No chat acknowledgment validation belongs in this transport.
        request
            .reply
            .send(Ok(json!({"arbitrary":"reply"})))
            .unwrap();
        let response = pending.await.unwrap().unwrap();
        assert_eq!(response, json!({"arbitrary":"reply"}));
        assert!(chat.try_recv().is_err());
        assert!(raw.try_recv().is_err());
        let state = client.state().await;
        assert_eq!(state.session_id, "owner");
        assert_eq!(state.generation, 0);
        assert!(!state.retired);
        client.publish_raw(json!({"raw":true}));
        assert_eq!(raw.recv().await.unwrap(), json!({"raw":true}));
        client.shutdown().await;
        assert!(client.state().await.retired);
        assert!(client
            .send_session_request(json!({"op":"status"}))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn open_watch_uses_injected_stream_and_captured_session() {
        use crate::daemon_client::transport::ChatTransport;

        for replay in [false, true] {
            let (stream, peer) = tokio::net::UnixStream::pair().unwrap();
            let (client, _peers) = DaemonClient::fake_with_aux_streams(
                json!({"session_id":"current", "chat_run_id":"reserved"}),
                vec![stream],
            );
            let server = tokio::spawn(async move {
                let mut peer = BufReader::new(peer);
                let request = socket::read_json_line(&mut peer).await.unwrap().unwrap();
                assert_eq!(
                    request,
                    json!({"op":"watch", "scope":"run",
                    "session_id":"captured", "id":"run", "replay":replay})
                );
                socket::write_json_line(
                    peer.get_mut(),
                    &json!({"type":"watched",
                    "scope":"run", "id":"run", "replay":replay,
                    "stage":null, "stage_run_id":null}),
                )
                .await
                .unwrap();
                socket::write_json_line(peer.get_mut(), &json!({"text":"frame"}))
                    .await
                    .unwrap();
            });
            let (mut frames, handle) =
                bounded(client.open_watch("captured".into(), "run".into(), replay))
                    .await
                    .unwrap();
            assert_eq!(bounded(frames.recv()).await, Some(json!({"text":"frame"})));
            bounded(server).await.unwrap();
            bounded(handle).await.unwrap();
            assert!(client
                .open_watch("captured".into(), "run".into(), replay)
                .await
                .unwrap_err()
                .contains("no fake auxiliary stream available"));
            client.shutdown().await;
        }
    }

    #[test]
    fn every_reply_gets_delivery_order_without_mutating_wire_values() {
        let rejected = json!({"type":"error", "message":"no", "__client_reply_order":42});
        let first = stamp_reply(rejected.clone());
        let second = stamp_reply(Value::Null);
        assert!(first.order < second.order);
        assert_eq!(first.value, rejected);
        assert_eq!(second.value, Value::Null);
    }

    #[tokio::test]
    async fn ordinary_control_and_session_replies_are_unchanged() {
        let (client, mut requests, _events, _chat, _raw) = DaemonClient::fake_with_requests(
            json!({"session_id":"owner", "chat_run_id":"reserved"}),
        );
        let client = Arc::new(client);
        for session in [false, true] {
            for response in [
                json!({"type":"ok", "__client_reply_order":17}),
                json!({"type":"error", "message":"rejected"}),
                json!([1, 2]),
                Value::Null,
            ] {
                let sender = client.clone();
                let pending = tokio::spawn(async move {
                    if session {
                        sender.send_session_request(json!({"op":"status"})).await
                    } else {
                        sender.send_control_request(json!({"op":"status"})).await
                    }
                });
                requests
                    .recv()
                    .await
                    .unwrap()
                    .reply
                    .send(Ok(response.clone()))
                    .unwrap();
                assert_eq!(pending.await.unwrap().unwrap(), response);
            }
        }
    }

    #[tokio::test]
    async fn overlapping_requests_have_independent_replies() {
        let (client, mut requests, _events, _chat, _raw) =
            DaemonClient::fake_with_requests(json!({"session_id":"old", "chat_run_id":"chat-old"}));
        let client = Arc::new(client);
        let first_client = client.clone();
        let first = tokio::spawn(async move {
            first_client
                .session
                .send_on_session(json!({"op":"first"}))
                .await
        });
        let first_request = requests.recv().await.unwrap();
        assert_eq!(first_request.request["session_id"], "old");
        let second_client = client.clone();
        let second = tokio::spawn(async move {
            second_client
                .session
                .send_on_session(json!({"op":"second"}))
                .await
        });
        let second_request = requests.recv().await.unwrap();
        second_request
            .reply
            .send(Err("second failed".into()))
            .unwrap();
        assert_eq!(second.await.unwrap(), Err("second failed".into()));
        assert!(!first.is_finished());
        first_request.reply.send(Ok(json!({"first":true}))).unwrap();
        let response = first.await.unwrap().unwrap();
        assert_eq!(response, json!({"first":true}));
    }

    #[tokio::test]
    async fn recreation_installs_identity_and_rejects_stale_generation() {
        let (client, mut requests, _events, _chat, _raw) =
            DaemonClient::fake_with_requests(json!({"session_id":"old", "chat_run_id":"chat-old"}));
        let client = Arc::new(client);
        let epoch = client.input_epoch();
        let recreating_client = client.clone();
        let recreate = tokio::spawn(async move { recreating_client.recreate_session().await });
        let close = requests.recv().await.unwrap();
        assert_eq!(
            close.request,
            json!({"op":"close_session", "session_id":"old"})
        );
        close.reply.send(Ok(json!({"type":"closed"}))).unwrap();
        let create = requests.recv().await.unwrap();
        assert_eq!(create.request, json!({"op":"create_session"}));
        create
            .reply
            .send(Ok(json!({"session_id":"new", "chat_run_id":"chat-new"})))
            .unwrap();
        assert_eq!(recreate.await.unwrap().unwrap(), "chat-new");
        assert_eq!(client.session_id().await, "new");
        assert_eq!(client.session_generation().await, 1);
        assert!(client.input_epoch() > epoch);
        let stale = client
            .session
            .send_on_session_for_generation(json!({"op":"prompt"}), 0)
            .await;
        assert!(stale.unwrap_err().contains("session was recreated"));
        assert!(requests.try_recv().is_err());
        client.shutdown().await;
    }
}

#[cfg(test)]
mod session_identity_tests {
    use super::*;

    #[test]
    fn setup_requires_authoritative_session_chat_identity() {
        assert_eq!(
            parse_session_setup(&json!({"session_id": "s", "chat_run_id": "reserved-42"})),
            Ok(("s".into(), "reserved-42".into()))
        );
        for session_chat in [Value::Null, json!(42)] {
            assert_eq!(
                parse_session_setup(&json!({"session_id": "s", "chat_run_id": session_chat})),
                Err("create_session response missing 'chat_run_id'".into())
            );
        }
        assert!(parse_session_setup(&json!({"session_id": "s"})).is_err());
        assert!(parse_session_setup(&json!({"chat_run_id": "reserved-42"})).is_err());
        assert_eq!(
            parse_session_setup(&json!({"type": "error", "message": "reservation failed"})),
            Err("reservation failed".into())
        );
    }

    #[tokio::test]
    async fn restart_replaces_socket_session_and_generation() {
        let (client, _peers) = DaemonClient::fake_with_identity(json!({
            "session_id": "old-session", "chat_run_id": "reserved-old"
        }));
        assert_eq!(client.session_id().await, "old-session");
        let (stream, peer) = tokio::net::UnixStream::pair().unwrap();
        let (read, write) = stream.into_split();
        let (session_id, initial_run) = parse_session_setup(&json!({
            "session_id": "new-session", "chat_run_id": "registry-new"
        }))
        .unwrap();
        client
            .session
            .restart(BufReader::new(read), write, session_id)
            .await;
        assert_eq!(client.session_id().await, "new-session");
        assert_eq!(initial_run, "registry-new");
        assert_eq!(client.session_generation().await, 1);
        assert!(client
            .send_session_request_for_generation(json!({"op": "status"}), 0)
            .await
            .is_err());

        let server = async move {
            let mut peer = BufReader::new(peer);
            let request = socket::read_json_line(&mut peer).await.unwrap().unwrap();
            assert_eq!(request["session_id"], "new-session");
            socket::write_json_line(peer.get_mut(), &json!({"ok": true}))
                .await
                .unwrap();
        };
        let (response, ()) =
            tokio::join!(client.send_session_request(json!({"op": "status"})), server);
        let response = response.unwrap();
        assert_eq!(response, json!({"ok":true}));
        client.shutdown().await;
    }
}

#[cfg(test)]
mod correction_tests {
    use super::*;
    use tokio::net::UnixStream;

    #[tokio::test]
    async fn unsolicited_turn_start_is_retired_without_display() {
        let (client, mut peer) = UnixStream::pair().unwrap();
        let (reader, _writer) = client.into_split();
        let (chat_tx, mut chat_rx) = mpsc::unbounded_channel();
        let out = Arc::new(OutState {
            event_tx: mpsc::unbounded_channel().0,
            chat_tx,
            raw_tx: mpsc::unbounded_channel().0,
        });
        let reader = tokio::spawn(read_loop(BufReader::new(reader), out, Arc::default()));
        socket::write_json_line(&mut peer, &json!({"type":"turn_started", "chat_turn":"owner-turn", "id":"session_chat", "stage_run_id":"exec-session_chat", "nonce":23})).await.unwrap();
        drop(peer);
        reader.await.unwrap();
        assert!(chat_rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn stale_epoch_before_first_poll_rejects_without_auxiliary_bind() {
        use tokio::time::{timeout, Duration};

        timeout(Duration::from_secs(3), async {
            let execution = Execution {
                run_id: "pipeline".into(),
                stage_run_id: "exec-stage".into(),
                nonce: 9,
            };
            let (stream, peer) = UnixStream::pair().unwrap();
            let (client, _peers) = DaemonClient::fake_with_aux_streams(
                json!({"session_id":"owner", "chat_run_id":"session_chat"}),
                vec![stream],
            );
            let epoch = client.input_epoch();
            let pending =
                client.selected_input_at(epoch, &execution, json!({"cmd":"pause", "req_id":"17"}));
            client.release_inputs();
            assert_eq!(pending.await.unwrap_err(), "input selection invalidated");
            assert!(client.selected_inputs.lock().unwrap().is_empty());
            assert_eq!(client.aux_streams.lock().await.as_ref().unwrap().len(), 1);
            let mut peer = BufReader::new(peer);
            assert!(
                timeout(Duration::from_millis(20), socket::read_json_line(&mut peer))
                    .await
                    .is_err()
            );
            client.shutdown().await;
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn disconnected_cached_input_rebinds_only_on_next_explicit_command() {
        use tokio::time::{timeout, Duration};

        timeout(Duration::from_secs(3), async {
            let execution = Execution {
                run_id: "pipeline".into(),
                stage_run_id: "exec-stage".into(),
                nonce: 9,
            };
            let (old_stream, old_peer) = UnixStream::pair().unwrap();
            let (new_stream, new_peer) = UnixStream::pair().unwrap();
            let (client, _peers) = DaemonClient::fake_with_aux_streams(
                json!({"session_id":"owner", "chat_run_id":"session_chat"}),
                vec![old_stream, new_stream],
            );
            let client = Arc::new(client);
            let sending = Arc::clone(&client);
            let target = execution.clone();
            let first = tokio::spawn(async move {
                sending
                    .selected_input(&target, json!({"cmd":"pause", "req_id":"17"}))
                    .await
            });
            let mut old_peer = BufReader::new(old_peer);
            let bind = socket::read_json_line(&mut old_peer)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(bind, execution.input_request("owner", "17"));
            socket::write_json_line(
                old_peer.get_mut(),
                &json!({
                    "type":"input_bound", "id":bind["id"],
                    "stage_run_id":bind["stage_run_id"], "req_id":bind["req_id"]
                }),
            )
            .await
            .unwrap();
            assert_eq!(
                socket::read_json_line(&mut old_peer)
                    .await
                    .unwrap()
                    .unwrap(),
                json!({"cmd":"pause", "req_id":"17"})
            );
            let old_input = Arc::clone(
                &client
                    .selected_inputs
                    .lock()
                    .unwrap()
                    .values()
                    .next()
                    .unwrap()
                    .input,
            );
            drop(old_peer);
            assert!(first
                .await
                .unwrap()
                .unwrap_err()
                .starts_with("delivery uncertain:"));
            assert!(old_input.is_failed());
            assert_eq!(client.selected_inputs.lock().unwrap().len(), 1);
            assert_eq!(client.aux_streams.lock().await.as_ref().unwrap().len(), 1);
            let mut new_peer = BufReader::new(new_peer);
            assert!(timeout(
                Duration::from_millis(20),
                socket::read_json_line(&mut new_peer)
            )
            .await
            .is_err());

            let sending = Arc::clone(&client);
            let target = execution.clone();
            let second = tokio::spawn(async move {
                sending
                    .selected_input(&target, json!({"cmd":"resume", "req_id":"18"}))
                    .await
            });
            let bind = socket::read_json_line(&mut new_peer)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(bind, execution.input_request("owner", "18"));
            socket::write_json_line(
                new_peer.get_mut(),
                &json!({
                    "type":"input_bound", "id":bind["id"],
                    "stage_run_id":bind["stage_run_id"], "req_id":bind["req_id"]
                }),
            )
            .await
            .unwrap();
            assert_eq!(
                socket::read_json_line(&mut new_peer)
                    .await
                    .unwrap()
                    .unwrap(),
                json!({"cmd":"resume", "req_id":"18"})
            );
            {
                let inputs = client.selected_inputs.lock().unwrap();
                assert_eq!(inputs.len(), 1);
                let selected = inputs
                    .get(&(
                        execution.run_id.clone(),
                        execution.stage_run_id.clone(),
                        execution.nonce,
                    ))
                    .unwrap();
                assert!(!Arc::ptr_eq(&selected.input, &old_input));
            }
            socket::write_json_line(
                new_peer.get_mut(),
                &json!({"type":"delivered", "req_id":"18"}),
            )
            .await
            .unwrap();
            second.await.unwrap().unwrap();
            assert!(timeout(
                Duration::from_millis(20),
                socket::read_json_line(&mut new_peer)
            )
            .await
            .is_err());
            client.shutdown().await;
            assert!(socket::read_json_line(&mut new_peer)
                .await
                .unwrap()
                .is_none());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn invalidate_and_shutdown_close_queued_input_with_live_waiter() {
        use tokio::time::{timeout, Duration};

        timeout(Duration::from_secs(3), async {
            for shutdown in [false, true] {
                let execution = Execution {
                    run_id: "pipeline".into(),
                    stage_run_id: "exec-stage".into(),
                    nonce: 9,
                };
                let (stream, peer) = UnixStream::pair().unwrap();
                let (client, _peers) = DaemonClient::fake_with_aux_streams(
                    json!({"session_id":"owner", "chat_run_id":"session_chat"}),
                    vec![stream],
                );
                let client = Arc::new(client);
                let sending = Arc::clone(&client);
                let waiter = tokio::spawn(async move {
                    sending
                        .deliver_correction(&execution, 17, "queued correction")
                        .await
                });
                let mut peer = BufReader::new(peer);
                let bind = socket::read_json_line(&mut peer).await.unwrap().unwrap();
                socket::write_json_line(
                    peer.get_mut(),
                    &json!({
                        "type":"input_bound", "id":bind["id"],
                        "stage_run_id":bind["stage_run_id"], "req_id":bind["req_id"]
                    }),
                )
                .await
                .unwrap();
                assert_eq!(
                    socket::read_json_line(&mut peer).await.unwrap().unwrap(),
                    json!({"cmd":"message", "req_id":"17", "text":"queued correction"})
                );
                socket::write_json_line(peer.get_mut(), &json!({"type":"queued", "req_id":"17"}))
                    .await
                    .unwrap();
                let input = Arc::clone(
                    &client
                        .selected_inputs
                        .lock()
                        .unwrap()
                        .values()
                        .next()
                        .unwrap()
                        .input,
                );
                assert!(input.has_pending());
                assert!(Arc::strong_count(&input) >= 3);
                assert!(!waiter.is_finished());
                if shutdown {
                    client.shutdown().await;
                } else {
                    client.invalidate_inputs();
                }
                assert!(client.selected_inputs.lock().unwrap().is_empty());
                assert!(input.is_failed());
                assert!(!input.has_pending());
                assert!(socket::read_json_line(&mut peer).await.unwrap().is_none());
                assert_eq!(
                    waiter.await.unwrap().unwrap_err(),
                    "delivery uncertain: input client closed"
                );
                if !shutdown {
                    client.shutdown().await;
                }
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn invalidation_during_bind_rejects_command_without_writing() {
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            let execution = Execution {
                run_id: "pipeline".into(),
                stage_run_id: "exec-stage".into(),
                nonce: 9,
            };
            let (stream, peer) = UnixStream::pair().unwrap();
            let (client, _peers) = DaemonClient::fake_with_aux_streams(
                json!({"session_id":"owner", "chat_run_id":"session_chat"}),
                vec![stream],
            );
            let client = Arc::new(client);
            let sending = Arc::clone(&client);
            let task =
                tokio::spawn(
                    async move { sending.deliver_correction(&execution, 17, "stale").await },
                );
            let mut peer = BufReader::new(peer);
            let bind = socket::read_json_line(&mut peer).await.unwrap().unwrap();
            client.release_inputs();
            socket::write_json_line(
                peer.get_mut(),
                &json!({"type":"input_bound", "id":bind["id"],
                    "stage_run_id":bind["stage_run_id"], "req_id":bind["req_id"]}),
            )
            .await
            .unwrap();
            assert_eq!(
                task.await.unwrap().unwrap_err(),
                "input selection invalidated"
            );
            assert!(client.selected_inputs.lock().unwrap().is_empty());
            assert!(socket::read_json_line(&mut peer).await.unwrap().is_none());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn release_preserves_pending_receipt_and_new_selection() {
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            let execution = Execution {
                run_id: "pipeline".into(),
                stage_run_id: "exec-stage".into(),
                nonce: 9,
            };
            let (old_stream, old_peer) = UnixStream::pair().unwrap();
            let (new_stream, new_peer) = UnixStream::pair().unwrap();
            let (client, _peers) = DaemonClient::fake_with_aux_streams(
                json!({"session_id":"owner", "chat_run_id":"session_chat"}),
                vec![old_stream, new_stream],
            );
            let client = Arc::new(client);
            let mut peers = [BufReader::new(old_peer), BufReader::new(new_peer)];
            let mut tasks = Vec::new();
            for (index, peer) in peers.iter_mut().enumerate() {
                let sending = Arc::clone(&client);
                let mut execution = execution.clone();
                execution.stage_run_id = format!("exec-{index}");
                tasks.push(tokio::spawn(async move {
                    sending
                        .deliver_correction(&execution, index as u64, "text")
                        .await
                }));
                let bind = socket::read_json_line(peer).await.unwrap().unwrap();
                socket::write_json_line(
                    peer.get_mut(),
                    &json!({"type":"input_bound", "id":bind["id"],
                        "stage_run_id":bind["stage_run_id"], "req_id":bind["req_id"]}),
                )
                .await
                .unwrap();
                let command = socket::read_json_line(peer).await.unwrap().unwrap();
                assert_eq!(command["req_id"], index.to_string());
                if index == 0 {
                    socket::write_json_line(
                        peer.get_mut(),
                        &json!({"type":"queued", "req_id":"0"}),
                    )
                    .await
                    .unwrap();
                    client.release_inputs();
                }
            }
            socket::write_json_line(
                peers[0].get_mut(),
                &json!({"type":"delivered", "req_id":"0"}),
            )
            .await
            .unwrap();
            tasks.remove(0).await.unwrap().unwrap();
            // A settles in the background while B remains selected and pending.
            assert!(!tasks[0].is_finished());
            assert!(socket::read_json_line(&mut peers[0])
                .await
                .unwrap()
                .is_none());
            {
                let inputs = client.selected_inputs.lock().unwrap();
                assert_eq!(inputs.len(), 1);
                assert!(inputs.keys().any(|key| key.1 == "exec-1"));
            }
            socket::write_json_line(
                peers[1].get_mut(),
                &json!({"type":"delivered", "req_id":"1"}),
            )
            .await
            .unwrap();
            tasks.remove(0).await.unwrap().unwrap();
            assert_eq!(client.selected_inputs.lock().unwrap().len(), 1);
            client.release_inputs();
            assert!(client.selected_inputs.lock().unwrap().is_empty());
            assert!(socket::read_json_line(&mut peers[1])
                .await
                .unwrap()
                .is_none());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn deselected_queued_correction_resumes_on_original_binding() {
        use tokio::time::{timeout, Duration};

        timeout(Duration::from_secs(3), async {
            let execution = Execution {
                run_id: "pipeline".into(),
                stage_run_id: "exec-stage".into(),
                nonce: 9,
            };
            let (stream, peer) = UnixStream::pair().unwrap();
            let (client, peers) = DaemonClient::fake_with_aux_streams(
                json!({"session_id":"owner", "chat_run_id":"session_chat"}),
                vec![stream],
            );
            let client = Arc::new(client);
            let sending = Arc::clone(&client);
            let target = execution.clone();
            let correction =
                tokio::spawn(
                    async move { sending.deliver_correction(&target, 17, "correction").await },
                );
            let mut peer = BufReader::new(peer);
            let bind = socket::read_json_line(&mut peer).await.unwrap().unwrap();
            socket::write_json_line(
                peer.get_mut(),
                &json!({"type":"input_bound", "id":bind["id"],
                    "stage_run_id":bind["stage_run_id"], "req_id":bind["req_id"]}),
            )
            .await
            .unwrap();
            assert_eq!(
                socket::read_json_line(&mut peer).await.unwrap().unwrap(),
                json!({"cmd":"message", "req_id":"17", "text":"correction"})
            );
            socket::write_json_line(peer.get_mut(), &json!({"type":"queued", "req_id":"17"}))
                .await
                .unwrap();

            // Leaving and returning must neither control execution nor lose its binding.
            client.release_inputs();
            client.release_inputs();
            assert!(!correction.is_finished());
            assert!(
                timeout(Duration::from_millis(20), socket::read_json_line(&mut peer))
                    .await
                    .is_err()
            );
            for stream in peers {
                let mut stream = BufReader::new(stream);
                assert!(timeout(
                    Duration::from_millis(20),
                    socket::read_json_line(&mut stream)
                )
                .await
                .is_err());
            }
            let sending = Arc::clone(&client);
            let resume = tokio::spawn(async move {
                sending
                    .selected_input(&execution, json!({"cmd":"resume", "req_id":"18"}))
                    .await
            });
            assert_eq!(
                socket::read_json_line(&mut peer).await.unwrap().unwrap(),
                json!({"cmd":"resume", "req_id":"18"})
            );
            socket::write_json_line(peer.get_mut(), &json!({"type":"delivered", "req_id":"18"}))
                .await
                .unwrap();
            resume.await.unwrap().unwrap();
            assert!(!correction.is_finished());
            socket::write_json_line(peer.get_mut(), &json!({"type":"delivered", "req_id":"17"}))
                .await
                .unwrap();
            correction.await.unwrap().unwrap();
            // Reopening A claims the binding for the current selection; the old
            // message's completion must not release it.
            assert_eq!(client.selected_inputs.lock().unwrap().len(), 1);
            client.release_inputs();
            assert!(client.selected_inputs.lock().unwrap().is_empty());
            assert!(socket::read_json_line(&mut peer).await.unwrap().is_none());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn correction_and_controls_reuse_one_native_input_socket() {
        use tokio::time::{timeout, Duration};

        timeout(Duration::from_secs(3), async {
            let execution = Execution {
                run_id: "pipeline".into(),
                stage_run_id: "exec-stage".into(),
                nonce: 9,
            };
            let (stream, peer) = UnixStream::pair().unwrap();
            let (client, [_control, _session]) = DaemonClient::fake_with_aux_streams(
                json!({"session_id":"owner", "chat_run_id":"session_chat"}),
                vec![stream],
            );
            let server = tokio::spawn(async move {
                let mut peer = BufReader::new(peer);
                let mut request = socket::read_json_line(&mut peer).await.unwrap().unwrap();
                // Only the native binding fields and an optional nonce are allowed.
                if let Some(nonce) = request.as_object_mut().unwrap().remove("nonce") {
                    assert_eq!(nonce, json!(9));
                }
                assert_eq!(
                    request,
                    json!({"op":"input", "session_id":"owner", "id":"pipeline",
                        "stage_run_id":"exec-stage", "req_id":"17"})
                );
                socket::write_json_line(
                    peer.get_mut(),
                    &json!({
                        "type":"input_bound", "id":"pipeline",
                        "stage_run_id":"exec-stage", "req_id":"17"
                    }),
                )
                .await
                .unwrap();
                for (cmd, req_id) in [
                    ("message", "17"),
                    ("pause", "18"),
                    ("step", "19"),
                    ("resume", "20"),
                    ("bail", "21"),
                ] {
                    let command = socket::read_json_line(&mut peer).await.unwrap().unwrap();
                    let mut expected = json!({"cmd":cmd, "req_id":req_id});
                    if cmd == "message" {
                        expected["text"] = json!("  stop here\n");
                    }
                    assert_eq!(command, expected);
                    socket::write_json_line(
                        peer.get_mut(),
                        &json!({"type":"delivered", "req_id":req_id}),
                    )
                    .await
                    .unwrap();
                }
                assert!(socket::read_json_line(&mut peer).await.unwrap().is_none());
            });

            client
                .deliver_correction(&execution, 17, "  stop here\n")
                .await
                .unwrap();
            for (cmd, req_id) in [
                ("pause", "18"),
                ("step", "19"),
                ("resume", "20"),
                ("bail", "21"),
            ] {
                client
                    .selected_input(&execution, json!({"cmd":cmd, "req_id":req_id}))
                    .await
                    .unwrap();
            }
            client.shutdown().await;
            server.await.unwrap();
        })
        .await
        .unwrap();
    }
}
