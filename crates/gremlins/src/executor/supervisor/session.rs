//! Session management: session lifecycle, socket accept loop, and teardown.
//!
//! All session state lives in a per-session task behind [`super::session_task::SessionTaskHandle`].
//! This module is the IO layer: it owns the session sockets and translates
//! socket requests into session-task messages.

use std::sync::Arc;

use serde_json::Value;
use tokio::io::BufReader;
use tokio::net::unix::OwnedReadHalf;
use tokio::net::UnixListener;
use tokio::sync::{mpsc, watch};

use crate::executor::socket;

use gremlins_magic_bus::connection::ConnectionGuard;

use super::chat::{handle_cancel_chat, handle_chat};
use super::ops::{handle_chat_model, handle_compact, handle_session_stop};
use super::rpc::ReplyWriter as SharedWriter;
use super::run_registry::RunRegistry;
use super::session_task::SessionTaskHandle;
use super::{error_response, ok_response};

/// Validate `id` as a session identifier.
pub(crate) fn validate_session_id(id: &str) -> Result<(), String> {
    if id.is_empty() || id.contains("..") {
        return Err(format!("invalid session id {id:?}"));
    }
    if !id
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        return Err(format!("invalid session id {id:?}"));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Session connections
// ---------------------------------------------------------------------------

/// Accept loop for one session socket.
/// First connection = session main; subsequent = aux (watch, input).
pub(crate) async fn run_session_listener(
    listener: UnixListener,
    session_id: String,
    registry: Arc<RunRegistry>,
    session_task: SessionTaskHandle,
) {
    const SESSION_MAIN_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

    // Set once the main connection has shut down and the session has been
    // torn down. The accept loop watches it so it can stop accepting new aux
    // connections and drop the listener.
    let (death_tx, mut death_rx) = watch::channel(false);

    // The first connection must be the session main connection. Bound the
    // wait so a client that crashes between `create_session` and connect does
    // not leave a zombie session in the actor's session map forever.
    let first = tokio::time::timeout(SESSION_MAIN_CONNECT_TIMEOUT, listener.accept()).await;
    match first {
        Ok(Ok((stream, _addr))) => {
            let (read_half, write_half) = stream.into_split();
            let registry_for_task = Arc::clone(&registry);
            let session_id_for_task = session_id.clone();
            let session_task_for_task = session_task.clone();
            let death_tx_for_task = death_tx.clone();
            let _main_handle = tokio::spawn(async move {
                let writer = SharedWriter::new(write_half);
                handle_session_main(
                    read_half,
                    writer,
                    session_id_for_task,
                    registry_for_task,
                    session_task_for_task,
                )
                .await;
                let _ = death_tx_for_task.send(true);
            });
        }
        Ok(Err(e)) => {
            log::error!("session {session_id}: first accept error: {e}");
            session_task.teardown(false).await;
            return;
        }
        Err(_) => {
            log::warn!("session {session_id}: timed out waiting for main connection");
            session_task.teardown(false).await;
            return;
        }
    }

    // Subsequent connections are auxiliary sockets on the same session
    // socket. The main connection death signal stops the loop without teardown
    // here: the main task owns teardown.
    loop {
        tokio::select! {
            _ = death_rx.changed() => {
                if *death_rx.borrow() {
                    break;
                }
            }
            result = listener.accept() => {
                match result {
                    Ok((stream, _addr)) => {
                        let (read_half, write_half) = stream.into_split();
                        let registry_for_task = Arc::clone(&registry);
                        let session_id_for_task = session_id.clone();
                        let owner_for_task = session_task.clone();
                        let aux_task = tokio::spawn(async move {
                            handle_session_aux_owned(
                                read_half,
                                write_half,
                                session_id_for_task,
                                registry_for_task,
                                Some(owner_for_task),
                            )
                            .await;
                        });
                        // Register the aux socket with the session task so
                        // teardown can abort it. A session that already closed
                        // refuses the connection (the task aborts itself).
                        session_task.push_aux_socket(aux_task).await;
                    }
                    Err(e) => {
                        log::error!("session {session_id}: accept error: {e}");
                        session_task.teardown(false).await;
                        break;
                    }
                }
            }
        }
    }
}

/// Serve the session main connection. Reader and dispatcher run concurrently;
/// EOF on the reader marks the session closed.
pub(crate) async fn handle_session_main(
    main_read: OwnedReadHalf,
    writer: SharedWriter,
    session_id: String,
    registry: Arc<RunRegistry>,
    session_task: SessionTaskHandle,
) {
    // Hold the connection-count guard for the lifetime of the main connection.
    let _guard = {
        let registry = Arc::clone(&registry);
        ConnectionGuard::new(
            {
                let registry = Arc::clone(&registry);
                move || registry.connection_up()
            },
            move || registry.connection_down(),
        )
    };

    let (request_tx, request_rx) = mpsc::channel::<Value>(64);

    let reader_session_id = session_id.clone();
    let reader_session_task = session_task.clone();
    let reader_writer = writer.clone();
    let read_guard = writer.read_lifetime_guard();
    let mut reader_handle = tokio::spawn(async move {
        let _read_guard = read_guard;
        run_session_main_reader(
            main_read,
            request_tx,
            reader_session_id,
            reader_session_task,
            reader_writer,
        )
        .await;
    });

    let dispatcher_registry = Arc::clone(&registry);
    let dispatcher_writer = writer.clone();
    let dispatcher_session_id = session_id.clone();
    let dispatcher_session_task = session_task.clone();
    let mut dispatcher_handle = tokio::spawn(async move {
        run_session_dispatcher(
            request_rx,
            dispatcher_writer,
            dispatcher_session_id,
            dispatcher_registry,
            dispatcher_session_task,
        )
        .await;
    });

    // Wait for either the socket to die or the dispatcher to finish. When
    // the reader exits first, let the dispatcher observe the session-closed
    // flag and drain queued requests before teardown. When the dispatcher
    // exits first, stop the reader
    // immediately so the main writer and connection-count guard are released
    // without waiting for the client to close its write half.
    tokio::select! {
        result = &mut reader_handle => {
            let _ = result;
            let _ = dispatcher_handle.await;
        }
        result = &mut dispatcher_handle => {
            let _ = result;
            reader_handle.abort();
            let _ = reader_handle.await;
        }
    }
    session_task.teardown(true).await;
}

/// Read JSON-lines from main socket, forward to dispatcher. On EOF/error,
/// mark the session closed (the session task cancels the in-flight turn).
pub(crate) async fn run_session_main_reader(
    main_read: OwnedReadHalf,
    request_tx: mpsc::Sender<Value>,
    session_id: String,
    session_task: SessionTaskHandle,
    writer: SharedWriter,
) {
    let mut reader = BufReader::new(main_read);

    loop {
        match socket::read_json_line(&mut reader).await {
            Ok(Some(request)) => {
                if request_tx.send(request).await.is_err() {
                    break;
                }
            }
            Ok(None) | Err(_) => {
                log::debug!("session {session_id}: main socket EOF/error");
                writer.mark_closed();
                session_task.mark_closed().await;
                break;
            }
        }
    }
}

/// Process session-socket requests sequentially (FIFO response order).
pub(crate) async fn run_session_dispatcher(
    mut request_rx: mpsc::Receiver<Value>,
    writer: SharedWriter,
    session_id: String,
    registry: Arc<RunRegistry>,
    session_task: SessionTaskHandle,
) {
    loop {
        let request = match request_rx.recv().await {
            Some(request) => request,
            None => break,
        };

        let op = request
            .get("op")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        log::debug!("session {session_id}: received op={op:?}");

        if let Err(resp) = verify_session_id(&request, &session_id) {
            let _ = writer.for_request(&request).write_json_line(&resp).await;
            continue;
        }

        handle_session_op(
            op.as_str(),
            &request,
            &writer,
            &session_id,
            &registry,
            &session_task,
        )
        .await;

        // EOF may have been observed while this op was still running. Stop
        // processing queued requests for the now-dead session.
        if session_task.is_closed().await {
            break;
        }
    }
}

pub(crate) async fn handle_session_op(
    op: &str,
    request: &Value,
    writer: &SharedWriter,
    _session_id: &str,
    registry: &Arc<RunRegistry>,
    session_task: &SessionTaskHandle,
) {
    let writer = &writer.for_request(request);
    match op {
        "chat" => {
            handle_chat(request, writer, registry, session_task).await;
        }
        "chat_model" => {
            let resp = handle_chat_model(request, session_task).await;
            let _ = writer.write_json_line(&resp).await;
        }
        "cancel_chat" => {
            handle_cancel_chat(request, writer, session_task).await;
        }
        "compact" => {
            let resp = handle_compact(request, session_task).await;
            let _ = writer.write_json_line(&resp).await;
        }
        "stop" => {
            let resp = handle_session_stop(request, registry, session_task).await;
            let _ = writer.write_json_line(&resp).await;
        }
        "read_blob" => {
            let resp = handle_read_blob(request, registry).await;
            let _ = writer.write_json_line(&resp).await;
        }
        "read_definition" => {
            let resp = handle_read_definition(request, registry).await;
            let _ = writer.write_json_line(&resp).await;
        }
        "replace_chat" => {
            let response = match session_task.replace_chat().await {
                Ok(id) => ok_response(serde_json::json!({"chat_run_id": id})),
                Err(error) => error_response(&error),
            };
            let _ = writer.write_json_line(&response).await;
        }
        _ => {
            let resp = error_response(&format!("unknown session op: {op:?}"));
            let _ = writer.write_json_line(&resp).await;
        }
    }
}

async fn handle_session_aux_owned(
    read_half: OwnedReadHalf,
    write_half: tokio::net::unix::OwnedWriteHalf,
    session_id: String,
    registry: Arc<RunRegistry>,
    owner: Option<SessionTaskHandle>,
) {
    // Hold the connection-count guard for the lifetime of the aux connection.
    let _guard = {
        let registry = Arc::clone(&registry);
        ConnectionGuard::new(
            {
                let registry = Arc::clone(&registry);
                move || registry.connection_up()
            },
            move || registry.connection_down(),
        )
    };
    let writer = SharedWriter::new(write_half);
    let _read_guard = writer.read_lifetime_guard();
    let mut reader = BufReader::new(read_half);

    let request = match socket::read_json_line(&mut reader).await {
        Ok(Some(v)) => v,
        Ok(None) => return,
        Err(e) => {
            log::warn!("session {session_id}: aux read error: {e}");
            return;
        }
    };

    let writer = writer.for_request(&request);
    if let Err(resp) = verify_session_id(&request, &session_id) {
        let _ = writer.write_json_line(&resp).await;
        return;
    }

    let op = request.get("op").and_then(|v| v.as_str()).unwrap_or("");
    match op {
        "attach" => {
            let _ = writer
                .write_json_line(&error_response(
                    "attach is retired; use watch or exact execution input",
                ))
                .await;
        }
        "watch" => {
            super::attachment::handle_watch(&request, &registry, reader, &writer).await;
        }
        "input" => {
            super::input::handle_input(&request, &registry, owner.as_ref(), reader, &writer).await;
        }
        _ => {
            let resp = error_response(&format!("unknown session op: {op:?}"));
            let _ = writer.write_json_line(&resp).await;
        }
    }
}

async fn handle_read_blob(request: &Value, registry: &Arc<RunRegistry>) -> Value {
    let id = match super::valid_id(request) {
        Ok(id) => id.to_string(),
        Err(resp) => return resp,
    };
    let blob = request.get("blob").and_then(|v| v.as_str()).unwrap_or("");
    let tail = request.get("tail").and_then(|v| v.as_u64()).unwrap_or(500) as usize;

    let lines = match super::persisted::read_blob_tail(&id, blob, tail, registry).await {
        Ok(lines) => lines,
        Err(response) => return response,
    };
    ok_response(serde_json::json!({
        "lines": lines,
        "through_sequence": null,
        "covered_sequences": null,
    }))
}

async fn handle_read_definition(request: &Value, registry: &Arc<RunRegistry>) -> Value {
    let id = match super::valid_id(request) {
        Ok(id) => id.to_string(),
        Err(resp) => return resp,
    };

    match super::persisted::read_definition(&id, registry).await {
        Ok(definition) => ok_response(definition.to_expanded_json()),
        Err(response) => response,
    }
}

/// Verify `request` names the session this socket is bound to.
pub(crate) fn verify_session_id(request: &Value, expected: &str) -> Result<(), Value> {
    match request.get("session_id").and_then(|v| v.as_str()) {
        Some(id) if id == expected => Ok(()),
        Some(id) => {
            if validate_session_id(id).is_err() {
                return Err(error_response(&format!("invalid session id {id:?}")));
            }
            Err(error_response(&format!(
                "session id mismatch: request targets {id:?}, socket belongs to {expected:?}"
            )))
        }
        None => Err(error_response("missing 'session_id' field")),
    }
}

#[cfg(test)]
mod aux_tests {
    use super::*;

    #[tokio::test]
    async fn log_is_an_unknown_session_op() {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let (shutdown, _rx) = watch::channel(false);
            let registry = Arc::new(RunRegistry::new(shutdown));
            let (client, server) = tokio::net::UnixStream::pair().unwrap();
            let (read, write) = server.into_split();
            let connection = tokio::spawn(handle_session_aux_owned(
                read,
                write,
                "sess-log".into(),
                registry,
                None,
            ));
            let (read, mut write) = client.into_split();
            let mut read = BufReader::new(read);
            socket::write_json_line(
                &mut write,
                &serde_json::json!({
                    "op": "log", "id": "gr-log", "session_id": "sess-log"
                }),
            )
            .await
            .unwrap();
            assert_eq!(
                socket::read_json_line(&mut read).await.unwrap().unwrap(),
                error_response("unknown session op: \"log\"")
            );
            // Aux requests close after their single response, without log frames.
            assert!(socket::read_json_line(&mut read).await.unwrap().is_none());
            connection.await.unwrap();
        })
        .await
        .expect("log rejection must not start a follow stream");
    }
}

#[cfg(test)]
mod definition_tests {
    use super::*;
    use crate::executor::state::{BlobMode, FileSystemStateStore, StateStore};
    use crate::test_support::Sandbox;
    use serde_json::json;
    use std::io::Write;

    #[test]
    fn session_id_validation_rejects_invalid_missing_and_mismatched_targets() {
        for id in ["", "../sess-a", "sess/a", "sess.a", "sess a", "séss-a"] {
            assert!(validate_session_id(id).is_err(), "{id:?}");
            assert!(verify_session_id(&json!({"session_id": id}), "sess-a").is_err());
        }
        assert!(verify_session_id(&json!({}), "sess-a").is_err());
        assert!(verify_session_id(&json!({"session_id": "sess-b"}), "sess-a").is_err());
        assert!(validate_session_id("sess-A_1").is_ok());
        assert!(verify_session_id(&json!({"session_id": "sess-A_1"}), "sess-A_1").is_ok());
    }

    fn definition(name: &str) -> Vec<u8> {
        serde_json::to_vec(&json!({"default_model": "cmd/true", "stages": [
            {"name": name, "type": "exec", "options": {"cmds": ["true"]}}
        ]}))
        .unwrap()
    }

    fn fixture() -> (FileSystemStateStore, Arc<RunRegistry>) {
        let initial = json!({"id": "gr-session-definition"});
        let store = FileSystemStateStore::create(
            "gr-session-definition",
            initial.as_object().unwrap(),
            false,
        )
        .unwrap();
        let (shutdown, _) = watch::channel(false);
        (store, Arc::new(RunRegistry::new(shutdown)))
    }

    fn write_blob(store: &dyn StateStore, path: &str, bytes: &[u8]) {
        store
            .open(path, BlobMode::Write)
            .unwrap()
            .write_all(bytes)
            .unwrap();
    }

    async fn read(registry: &Arc<RunRegistry>) -> Value {
        handle_read_definition(&json!({"id": "gr-session-definition"}), registry).await
    }

    #[tokio::test]
    async fn read_blob_returns_raw_tail_without_coverage_for_existing_and_missing_blobs() {
        let _sandbox = Sandbox::new();
        let (store, registry) = fixture();
        write_blob(&store, "log", b"first\nlast\n");
        write_blob(&store, "artifacts/stream-test", b"first\nlast\n");
        for (blob, expected) in [
            ("log", json!(["last"])),
            ("artifacts/stream-test", json!(["last"])),
            ("artifacts/stream-missing", json!([])),
        ] {
            let response = handle_read_blob(
                &json!({"id": "gr-session-definition", "blob": blob, "tail": 1}),
                &registry,
            )
            .await;
            assert_eq!(response["lines"], expected);
            assert!(response["covered_sequences"].is_null());
            assert!(response["through_sequence"].is_null());
        }
    }

    #[tokio::test]
    async fn read_exec_blob_returns_raw_tail_without_coverage_ignoring_sidecars() {
        let _sandbox = Sandbox::new();
        let (store, registry) = fixture();
        let blob = "command_logs/exec-test.log";
        write_blob(&store, blob, b"legacy\n");
        let request = json!({"id": "gr-session-definition", "blob": blob, "tail": 2});
        let response = handle_read_blob(&request, &registry).await;
        assert_eq!(response["lines"], json!(["legacy"]));
        assert_eq!(response["covered_sequences"], Value::Null);
        assert_eq!(response["through_sequence"], Value::Null);

        let native = format!("{blob}.events");
        let records = [3, 7, 12]
            .map(|sequence| json!({"sequence": sequence, "event": {"text": "same"}}).to_string())
            .join("\n")
            + "\n";
        write_blob(&store, &native, records.as_bytes());
        let response = handle_read_blob(&request, &registry).await;
        assert_eq!(response["lines"], json!(["legacy"]));
        assert_eq!(response["through_sequence"], Value::Null);
        assert_eq!(response["covered_sequences"], Value::Null);

        let response = handle_read_blob(
            &json!({"id": "gr-session-definition", "blob": blob, "tail": 0}),
            &registry,
        )
        .await;
        assert_eq!(response["lines"], json!([]));
        assert_eq!(response["through_sequence"], Value::Null);
        assert_eq!(response["covered_sequences"], Value::Null);

        write_blob(&store, &native, b"invalid json\n");
        let response = handle_read_blob(&request, &registry).await;
        assert_eq!(response["lines"], json!(["legacy"]));
        assert_eq!(response["covered_sequences"], Value::Null);
        assert_eq!(response["through_sequence"], Value::Null);
    }

    #[tokio::test]
    async fn committed_revision_ignores_stale_and_missing_alias() {
        let _sandbox = Sandbox::new();
        let (store, registry) = fixture();
        store
            .initialize_definition(&definition("committed"))
            .unwrap();
        write_blob(&store, "definition.json", &definition("stale"));
        let expected = crate::definition::StaticDefinition::from_expanded_bytes(
            &definition("committed"),
            None,
            None,
        )
        .unwrap()
        .to_expanded_json();
        assert_eq!(read(&registry).await, ok_response(expected.clone()));
        std::fs::remove_file(store.root_dir().join("definition.json")).unwrap();
        assert_eq!(read(&registry).await, ok_response(expected));
    }

    #[tokio::test]
    async fn legacy_definition_alias_is_used_without_revision() {
        let _sandbox = Sandbox::new();
        let (store, registry) = fixture();
        write_blob(&store, "definition.json", &definition("legacy"));
        let expected = crate::definition::StaticDefinition::from_expanded_bytes(
            &definition("legacy"),
            None,
            None,
        )
        .unwrap()
        .to_expanded_json();
        assert_eq!(read(&registry).await, ok_response(expected));
    }

    #[tokio::test]
    async fn present_invalid_or_missing_revision_never_falls_back() {
        let _sandbox = Sandbox::new();
        let (store, registry) = fixture();
        write_blob(&store, "definition.json", &definition("valid-alias"));
        for revision in [
            Value::Null,
            json!(42),
            json!({}),
            json!(""),
            json!("../bad"),
            json!("missing"),
        ] {
            let mut state = store.state_tree();
            state.insert("definition_revision".into(), revision.clone());
            store.write_state(&state).unwrap();
            let response = read(&registry).await;
            assert_eq!(response["type"], "error", "revision {revision}: {response}");
        }
        // A readable but malformed committed snapshot must not use the valid alias either.
        write_blob(&store, "definition-revisions/malformed.json", b"not json");
        let mut state = store.state_tree();
        state.insert("definition_revision".into(), json!("malformed"));
        store.write_state(&state).unwrap();
        let response = read(&registry).await;
        assert_eq!(response["type"], "error", "{response}");
        assert!(response["message"]
            .as_str()
            .unwrap()
            .contains("parse definition"));
    }
}
