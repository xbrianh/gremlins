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

use super::connection::ConnectionGuard;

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
    let response = match op {
        "chat" => {
            handle_chat(request, writer, registry, session_task).await;
            return;
        }
        "chat_model" => handle_chat_model(request, session_task).await,
        "cancel_chat" => {
            handle_cancel_chat(request, writer, session_task, registry).await;
            return;
        }
        "compact" => handle_compact(request, session_task).await,
        "background" => handle_session_background(request, registry, session_task).await,
        "stop" => handle_session_stop(request, registry, session_task).await,
        // Keep the definition read's existing reply path explicit; unlike chat,
        // it is a single reply, not a self-writing handler.
        "read_definition" => {
            let resp = handle_read_definition(request, registry).await;
            let _ = writer.write_json_line(&resp).await;
            return;
        }
        "replace_chat" => match session_task.replace_chat().await {
            Ok(id) => ok_response(serde_json::json!({"chat_run_id": id})),
            Err(error) => error_response(&error),
        },
        _ => error_response(&format!("unknown session op: {op:?}")),
    };
    let _ = writer.write_json_line(&response).await;
}

async fn handle_session_background(
    request: &Value,
    registry: &Arc<RunRegistry>,
    session_task: &SessionTaskHandle,
) -> Value {
    // Capture identity once: replacement may retire this table while
    // output/stop is in flight. Never trust a request-supplied run ID.
    let handle = session_task.get_chat_handle().await;
    let run_id = match &handle {
        Some(handle) => Some(handle.id.clone()),
        None => session_task.get_chat_run_id().await,
    };
    let mut response = handle_session_background_action(
        request,
        registry,
        handle.as_ref().map(|handle| handle.id.as_str()),
    )
    .await;
    response["run_id"] = serde_json::json!(run_id);
    response
}

async fn handle_session_background_action(
    request: &Value,
    registry: &Arc<RunRegistry>,
    run_id: Option<&str>,
) -> Value {
    let action = request.get("action").and_then(Value::as_str).unwrap_or("");
    if !matches!(action, "list" | "output" | "stop") {
        return error_response("background action must be list, output, or stop");
    }
    let id = request.get("id").and_then(Value::as_str).unwrap_or("");
    if action != "list" && id.is_empty() {
        return error_response("background output and stop require a command ID");
    }

    // Never accept a request-supplied run id as authority over a command table.
    let commands = match run_id {
        Some(run_id) => registry.get_run_background_commands(run_id).await,
        None => None,
    };
    if action == "list" {
        return ok_response(serde_json::json!({
            "commands": commands.map(|commands| commands.list()).unwrap_or_default()
        }));
    }
    let Some(commands) = commands else {
        return error_response(&format!("unknown command: {id}"));
    };
    match action {
        "output" => match commands.output(id).await {
            Ok(output) => ok_response(serde_json::json!({"output": output})),
            Err(error) => error_response(&error),
        },
        "stop" => match commands.stop(id).await {
            Ok(message) => ok_response(serde_json::json!({"message": message})),
            Err(error) => error_response(&error),
        },
        _ => unreachable!(),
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

async fn handle_read_definition(request: &Value, registry: &Arc<RunRegistry>) -> Value {
    let id = match super::valid_id(request) {
        Ok(id) => id.to_string(),
        Err(resp) => return resp,
    };

    match super::store::read_definition(&id, registry).await {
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
#[path = "session_bash_tests.rs"]
mod background_tests;

#[cfg(test)]
mod response_boundary_tests {
    use super::*;
    use serde_json::json;
    use std::time::Duration;

    async fn single_response(request: Value) -> Value {
        tokio::time::timeout(Duration::from_secs(5), async {
            let root = tempfile::tempdir().unwrap();
            let (shutdown, _rx) = watch::channel(false);
            let registry = Arc::new(RunRegistry::new(shutdown));
            let session_task = super::super::session_task::spawn_session_task(
                root.path().to_path_buf(),
                "sess-response".into(),
                Arc::clone(&registry),
                None,
            );
            let (client, server) = tokio::net::UnixStream::pair().unwrap();
            let (_server_read, server_write) = server.into_split();
            let writer = SharedWriter::new(server_write);
            handle_session_op(
                request["op"].as_str().unwrap(),
                &request,
                &writer,
                "sess-response",
                &registry,
                &session_task,
            )
            .await;
            drop(writer);
            let mut reader = BufReader::new(client);
            let response = socket::read_json_line(&mut reader).await.unwrap().unwrap();
            assert_eq!(response["req_id"], request["req_id"]);
            assert!(socket::read_json_line(&mut reader).await.unwrap().is_none());
            session_task.teardown(true).await;
            response
        })
        .await
        .expect("session op must produce exactly one response and close")
    }

    #[tokio::test]
    async fn read_blob_uses_correlated_unknown_fallback() {
        let response = single_response(json!({"op": "read_blob", "req_id": "blob-request"})).await;
        let mut expected = error_response("unknown session op: \"read_blob\"");
        expected["req_id"] = json!("blob-request");
        assert_eq!(response, expected);
    }

    #[tokio::test]
    async fn ordinary_chat_model_writes_one_correlated_response() {
        let response = single_response(json!({"op": "chat_model", "req_id": 42})).await;
        assert_eq!(response["type"], "ok");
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
    use crate::executor::state::contracts::StateStore;
    use crate::executor::state::FileSystemStateStore;
    use crate::test_support::Sandbox;
    use serde_json::json;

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
        serde_json::to_vec(&json!({"default_model": "openai/true", "stages": [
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
        store.delete_blob(path).unwrap();
        assert!(store.publish_blob_if_absent(path, bytes).unwrap());
    }

    async fn read(registry: &Arc<RunRegistry>) -> Value {
        handle_read_definition(&json!({"id": "gr-session-definition"}), registry).await
    }

    #[tokio::test]
    async fn committed_revision_ignores_stale_and_missing_alias() {
        let _sandbox = Sandbox::new();
        let (store, registry) = fixture();
        crate::executor::gremlin::publication::initialize(&store, &definition("committed"))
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
            let predecessor = store.read_checkpoint().unwrap();
            let mut state = crate::executor::gremlin::materialize_history(&store);
            state.insert("definition_revision".into(), revision.clone());
            assert_eq!(
                store
                    .replace_checkpoint(predecessor.version(), &serde_json::to_vec(&state).unwrap())
                    .unwrap(),
                crate::executor::state::contracts::CheckpointWrite::Applied
            );
            let response = read(&registry).await;
            assert_eq!(response["type"], "error", "revision {revision}: {response}");
        }
        // A readable but malformed committed snapshot must not use the valid alias either.
        write_blob(&store, "definition-revisions/malformed.json", b"not json");
        let predecessor = store.read_checkpoint().unwrap();
        let mut state = crate::executor::gremlin::materialize_history(&store);
        state.insert("definition_revision".into(), json!("malformed"));
        assert_eq!(
            store
                .replace_checkpoint(predecessor.version(), &serde_json::to_vec(&state).unwrap())
                .unwrap(),
            crate::executor::state::contracts::CheckpointWrite::Applied
        );
        let response = read(&registry).await;
        assert_eq!(response["type"], "error", "{response}");
        assert!(response["message"]
            .as_str()
            .unwrap()
            .contains("parse definition"));
    }
}
