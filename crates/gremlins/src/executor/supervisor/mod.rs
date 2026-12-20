//! Single-instance executor supervisor.
//!
//! The supervisor owns a lock-protected run registry (run map, connection
//! counter, id locks) and a per-session task registry. The accept loop
//! dispatches socket requests to the appropriate handlers, which reach the
//! registry directly instead of through an actor mailbox.

pub(crate) mod attachment;
pub(crate) mod chat;
pub(crate) mod chat_handle;
pub(crate) mod chat_system_prompt;
mod connection;
pub(crate) mod input;
mod input_rules;
mod input_wire;
pub(crate) mod lifecycle;
pub(crate) mod ops;
pub(crate) mod pending_scope;
pub(crate) mod prompt_msg;
mod rpc;
pub(crate) mod run_registry;
pub(crate) mod session;
pub(crate) mod session_task;
mod store;

#[cfg(test)]
mod finished_marker_tests;
#[cfg(test)]
mod test_provider;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use serde_json::Value;
use tokio::io::BufReader;
use tokio::net::UnixListener;
use tokio::sync::watch;

pub(crate) use self::rpc::ReplyWriter as SharedWriter;
use crate::events::{init_bus, subscribe_all, Recv};
use crate::executor::socket;

use self::run_registry::RunRegistry;
use crate::executor::gremlin::validate_gremlin_id;

// ── Re-exports needed by external executor modules ──────────────────────
#[allow(unused_imports)]
pub(crate) use crate::clients::cancel::CancelToken;

/// Registry mapping `session_id → session_task::SessionTaskHandle`.
/// Shared between the supervisor accept loop and the control-socket dispatch
/// so `stop_session_chat_gremlin` can locate owning sessions without the actor.
pub(crate) type SessionRegistry = Arc<Mutex<HashMap<String, session_task::SessionTaskHandle>>>;

// Items consumed by mod.rs itself.
pub(crate) use self::chat::base_process_env;
pub(crate) use self::ops::{
    handle_artifact, handle_config, handle_create_session, handle_launch, handle_model,
    handle_resume, handle_rm, handle_snapshot, handle_status, handle_stop,
    stop_session_chat_gremlin,
};
pub(crate) use self::run_registry::LaunchResult;
#[allow(unused_imports)]
pub(crate) use self::session::handle_session_main;

// Items needed by tests (referenced as `super::TypeName` in tests.rs).
#[allow(unused_imports)]
pub(crate) use self::chat::{
    create_chat_gremlin, handle_chat, resolve_chat_env, reusable_chat_gremlin_id,
};
#[cfg(test)]
pub(crate) use self::ops::parallel_runtime_keys;
#[allow(unused_imports)]
pub(crate) use self::ops::resolve_filepath_source_values;
#[allow(unused_imports)]
pub(crate) use self::ops::{handle_chat_model, handle_compact};

/// The in-flight chat turn for a connection, if any.
#[allow(unused_imports)]
pub(crate) use self::chat::CurrentTurn;

// RunState lives in `run_registry`.
pub(crate) use self::run_registry::RunState;

/// Validate `"id"` field from a JSON-RPC-style request against [`validate_gremlin_id`].
pub(crate) fn valid_id(request: &Value) -> Result<&str, Value> {
    let id = request.get("id").and_then(|v| v.as_str()).unwrap_or("");
    if id.is_empty() {
        return Err(error_response("missing 'id' field"));
    }
    if validate_gremlin_id(id).is_err() {
        return Err(error_response(&format!("invalid gremlin id {id:?}")));
    }
    Ok(id)
}

/// Run the accept loop. The caller must hold the executor's daemon lock for
/// the duration of this call (and through any post-shutdown cleanup).
pub async fn run_supervisor(listener: UnixListener, state_root: PathBuf) {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown_tx));
    accept_loop(listener, state_root, registry, shutdown_rx).await;
}

async fn accept_loop(
    mut listener: UnixListener,
    state_root: PathBuf,
    registry: Arc<RunRegistry>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    init_bus();
    // Capture the base environment once at daemon startup. This is the
    // snapshot chat requests without an explicit `env` field fall back to.
    let _ = base_process_env();
    let sessions: SessionRegistry = Arc::new(Mutex::new(HashMap::new()));

    'accept: loop {
        tokio::select! {
            biased;
            _ = shutdown_rx.changed() => {
                let shutdown_requested = *shutdown_rx.borrow_and_update();
                if !shutdown_requested || !registry.is_idle().await {
                    continue;
                }

                // Close admission before draining: later clients must wait for
                // the daemon lock rather than join a backlog we're abandoning.
                socket::unlink_socket(&state_root);
                let mut waiting = Vec::new();
                if let Err(error) = drain_backlog(listener, &mut waiting) {
                    log::error!("supervisor: backlog drain error: {error}");
                }
                if waiting.is_empty() {
                    break;
                }
                for stream in waiting {
                    spawn_connection(stream, &registry, &sessions);
                }

                // Rescued connections must remain usable while admission recovers.
                listener = loop {
                    match socket::bind_socket(&state_root) {
                        Ok(listener) => break listener,
                        Err(error) => log::error!("supervisor: {error}"),
                    }
                    let retry = tokio::time::sleep(std::time::Duration::from_secs(1));
                    tokio::pin!(retry);
                    loop {
                        if registry.is_idle().await {
                            break 'accept;
                        }
                        tokio::select! {
                            _ = shutdown_rx.changed() => {
                                // Notifications are hints, not proof of idleness.
                                shutdown_rx.borrow_and_update();
                            }
                            _ = &mut retry => break,
                        }
                    }
                    if registry.is_idle().await {
                        break 'accept;
                    }
                };
            }
            result = listener.accept() => {
                match result {
                    Ok((stream, _addr)) => {
                        spawn_connection(stream, &registry, &sessions);
                    }
                    Err(e) => {
                        log::error!("supervisor: accept error: {e}");
                        break;
                    }
                }
            }
        }
    }

    log::info!("supervisor: shutting down");

    // Tear down every session before unlinking the supervisor socket so each
    // session's chat gremlins are stopped, aux sockets/listener are aborted,
    // and session socket files are unlinked.
    let handles: Vec<session_task::SessionTaskHandle> =
        sessions.lock().unwrap().values().cloned().collect();
    for handle in handles {
        handle.teardown(true).await;
    }

    socket::unlink_socket(&state_root);
}

/// Consume the unlinked listener without waiting for new connections.
fn drain_backlog(
    listener: UnixListener,
    waiting: &mut Vec<tokio::net::UnixStream>,
) -> std::io::Result<()> {
    let listener = listener.into_std()?;
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                stream.set_nonblocking(true)?;
                waiting.push(tokio::net::UnixStream::from_std(stream)?);
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => return Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
}

fn spawn_connection(
    stream: tokio::net::UnixStream,
    registry: &Arc<RunRegistry>,
    sessions: &SessionRegistry,
) {
    log::info!("supervisor: accepted connection");
    let guard = connection::ConnectionGuard::new(
        {
            let registry = Arc::clone(registry);
            move || registry.connection_up()
        },
        {
            let registry = Arc::clone(registry);
            move || registry.connection_down()
        },
    );
    let registry = Arc::clone(registry);
    let sessions = Arc::clone(sessions);
    tokio::spawn(async move {
        let _guard = guard;
        handle_connection(stream, registry, sessions).await;
    });
}

async fn handle_connection(
    stream: tokio::net::UnixStream,
    registry: Arc<RunRegistry>,
    sessions: SessionRegistry,
) {
    let (read_half, write_half) = stream.into_split();
    let writer = SharedWriter::new(write_half);
    let _read_guard = writer.read_lifetime_guard();
    let mut reader = BufReader::new(read_half);
    log::debug!("supervisor: handle_connection started, entering read loop");

    // Subscribe to the event broadcast *before* spawning so that no
    // events are lost between connection acceptance and task scheduling.
    let (event_sub, mut event_rx) = subscribe_all();

    // Gate the event-forwarding subtask so that one-shot clients always
    // receive their request response before any broadcast events.
    let (events_enabled_tx, mut events_enabled_rx) = watch::channel(false);
    let event_writer = writer.clone();
    let event_handle = tokio::spawn(async move {
        loop {
            let enabled = *events_enabled_rx.borrow_and_update();
            let event = tokio::select! {
                biased;
                changed = events_enabled_rx.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    continue;
                }
                event = event_rx.recv(), if enabled => event,
            };
            match event {
                Recv::Event(dispatch) => {
                    let kind = dispatch.kind();
                    // Stream events belong to per-run/session subscribers
                    // (chat, debug). Forwarding them through the global
                    // control socket duplicates chat output and lets
                    // unrelated runs' stream events leak into other sessions.
                    // Log content is read from the run's store via
                    // GremlinView::open_log(), not the session socket.
                    if kind.is_stream_event()
                        || matches!(kind, crate::events::EventKind::LogLine { .. })
                    {
                        continue;
                    }
                    let value =
                        serde_json::to_value(crate::log_record::LogRecordRef::from(&dispatch))
                            .unwrap_or(serde_json::Value::Null);
                    if event_writer.write_json_line(&value).await.is_err() {
                        break;
                    }
                }
                Recv::Lagged(skipped) => {
                    let payload = serde_json::json!({
                        "type": "event_lagged",
                        "skipped": skipped,
                    });
                    if event_writer.write_json_line(&payload).await.is_err() {
                        break;
                    }
                }
                Recv::Closed => break,
            }
        }
    });

    loop {
        let request = match socket::read_json_line(&mut reader).await {
            Ok(Some(v)) => v,
            Ok(None) => break,
            Err(e) => {
                log::warn!("supervisor: read error: {e}");
                break;
            }
        };

        let op = request
            .get("op")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        log::debug!("supervisor: received op={op:?}");

        if op == "attach" {
            let _ = writer
                .for_request(&request)
                .write_json_line(&error_response(
                    "attach is retired; use watch or exact execution input",
                ))
                .await;
            break;
        }

        let launch_wait =
            op == "launch" && request.get("wait").and_then(Value::as_bool) == Some(true);
        if op == "watch" || op == "input" || launch_wait {
            // Stop the global event-forwarding task before handing
            // off to the scoped attachment handler.  If a prior
            // request already opened the event gate, unrelated
            // runs' broadcasts can interleave with the per-run
            // attachment protocol.  Unsubscribe, drop the gate,
            // and await the forwarder's completion.
            drop(events_enabled_tx);
            event_handle.abort();
            drop(event_sub);
            let _ = event_handle.await;
            if launch_wait {
                serve_launch_wait(&request, &registry, reader, &writer.for_request(&request)).await;
            } else if op == "input" {
                input::handle_input(
                    &request,
                    &registry,
                    None,
                    reader,
                    &writer.for_request(&request),
                )
                .await;
            } else {
                attachment::handle_watch(
                    &request,
                    &registry,
                    reader,
                    &writer.for_request(&request),
                )
                .await;
            }
            // The loop-scope teardown was already performed above;
            // return directly: both event_sub and event_handle were consumed,
            // so this path must not reach the disconnect cleanup below.
            return;
        }

        dispatch_op(&op, &request, &registry, &writer, &sessions).await;
        // Unblock events *after* the response is written so one-shot
        // clients always read the response before any broadcast event.
        // Skip for "version" — the version handshake is a one-shot
        // probe before the caller's actual request; unblocking here
        // would let a run event arrive before the real response.
        if op != "version" {
            let _ = events_enabled_tx.send(true);
        }
    }

    // On disconnect, don't wait for a blocked write.
    drop(events_enabled_tx);
    event_handle.abort();
    drop(event_sub);
    let _ = event_handle.await;

    // After this connection drops the `ConnectionGuard` will fire a
    // `connection_down`, which triggers idle-shutdown inside the registry.
}

/// A dedicated receipt connection owns only observation, never the run lifetime.
async fn serve_launch_wait<R: tokio::io::AsyncBufRead + Unpin>(
    request: &Value,
    registry: &Arc<RunRegistry>,
    mut reader: R,
    writer: &SharedWriter,
) {
    let (ack, receipt) = ops::control::handle_launch_wait(request, registry).await;
    if writer.write_json_line(&ack).await.is_err() || ack["type"] != "ok" {
        return;
    }
    let id = ack["id"].clone();
    tokio::select! {
        outcome = receipt => {
            // A dropped sender is not confirmation of any outcome.
            if let Ok(outcome) = outcome {
                let _ = writer.write_json_line(&serde_json::json!({
                    "type": "launch_outcome", "id": id, "outcome": outcome,
                })).await;
            }
        }
        _ = async {
            while let Ok(Some(_)) = socket::read_json_line(&mut reader).await {}
        } => {}
    }
}

// ---------------------------------------------------------------------------
// Op dispatch
// ---------------------------------------------------------------------------

pub(crate) async fn dispatch_op(
    op: &str,
    request: &Value,
    registry: &Arc<RunRegistry>,
    writer: &SharedWriter,
    sessions: &SessionRegistry,
) {
    let writer = writer.for_request(request);
    let resp = match op {
        "version" => ok_response(serde_json::json!({"version": crate::VERSION})),
        "launch" => handle_launch(request, registry).await,
        "create_session" => handle_create_session(request, registry, sessions).await,
        "stop" => {
            if let Some(id) = request.get("id").and_then(|v| v.as_str()) {
                stop_session_chat_gremlin(id, registry, sessions).await;
            }
            handle_stop(request, registry).await
        }
        "resume" => handle_resume(request, registry).await,
        "rm" => handle_rm(request, registry).await,
        "status" => handle_status(request, registry).await,
        "artifact" => handle_artifact(request, registry).await,
        "snapshot" => handle_snapshot(request, registry).await,
        "model" => handle_model(request).await,
        "config" => handle_config(request).await,
        "log_level" if request.get("id").is_some() => {
            ops::handle_log_level(request, registry).await
        }
        "log_level" => crate::executor::daemon_log_level::apply(request)
            .map_or_else(|message| error_response(&message), ok_response),
        _ => error_response(&format!("unknown op: {op:?}")),
    };
    let _ = writer.write_json_line(&resp).await;
}

pub(crate) fn ok_response(data: Value) -> Value {
    let mut map = data.as_object().cloned().unwrap_or_default();
    map.insert("type".to_string(), Value::String("ok".to_string()));
    Value::Object(map)
}

pub(crate) fn error_response(message: &str) -> Value {
    serde_json::json!({"type": "error", "message": message})
}
