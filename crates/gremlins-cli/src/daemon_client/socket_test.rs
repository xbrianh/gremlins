use super::*;
use gremlins::executor::{socket, supervisor::ArtifactTestSupervisor};
use gremlins_magic_bus::{emit_corr_event, emit_event, CorrId};
use std::{future::Future, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, UnixListener, UnixStream},
};

async fn bounded<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(15), future)
        .await
        .expect("socket test timed out")
}

struct Environment(Vec<(&'static str, Option<std::ffi::OsString>)>);
impl Environment {
    fn set(&mut self, key: &'static str, value: impl AsRef<std::ffi::OsStr>) {
        self.0.push((key, std::env::var_os(key)));
        std::env::set_var(key, value);
    }
}
impl Drop for Environment {
    fn drop(&mut self) {
        for (key, value) in self.0.drain(..).rev() {
            match value {
                Some(value) => std::env::set_var(key, value),
                None => std::env::remove_var(key),
            }
        }
        gremlins::config::clear_global();
    }
}

struct SocketProxy {
    requests: Arc<std::sync::Mutex<Vec<Value>>>,
    task: tokio::task::JoinHandle<()>,
}

impl SocketProxy {
    fn start(session_id: &str) -> Self {
        let path = socket::session_socket_path(&gremlins::config::state_root(), session_id);
        let upstream = path.with_extension("upstream.sock");
        std::fs::rename(&path, &upstream).unwrap();
        let listener = UnixListener::bind(&path).unwrap();
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = requests.clone();
        let task = tokio::spawn(async move {
            let mut relays = tokio::task::JoinSet::new();
            loop {
                let (client, _) = listener.accept().await.unwrap();
                let server = UnixStream::connect(&upstream).await.unwrap();
                let recorded = recorded.clone();
                relays.spawn(async move {
                    let (client_read, mut client_write) = client.into_split();
                    let (mut server_read, mut server_write) = server.into_split();
                    let outgoing = async {
                        let mut lines = BufReader::new(client_read).lines();
                        while let Some(line) = lines.next_line().await.unwrap() {
                            let request = serde_json::from_str(&line).unwrap();
                            recorded.lock().unwrap().push(request);
                            server_write.write_all(line.as_bytes()).await.unwrap();
                            server_write.write_all(b"\n").await.unwrap();
                        }
                    };
                    let incoming = tokio::io::copy(&mut server_read, &mut client_write);
                    tokio::select! {
                        _ = outgoing => {},
                        _ = incoming => {},
                    }
                });
            }
        });
        Self { requests, task }
    }

    fn assert_single_watch_and_log(&self, run: &str) {
        let requests = self.requests.lock().unwrap();
        for op in ["watch", "log"] {
            let opens: Vec<_> = requests
                .iter()
                .filter(|request| request["op"] == op && request["id"] == run)
                .collect();
            assert_eq!(opens.len(), 1, "unexpected {op} opens: {requests:?}");
            if op == "watch" {
                assert_eq!(opens[0]["scope"], "run");
                assert!(opens[0].get("stage").is_none());
                assert!(opens[0].get("stage_run_id").is_none());
            }
        }
    }
}

impl Drop for SocketProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn answer(provider: &TcpListener, text: &str) -> Value {
    let (stream, _) = bounded(provider.accept()).await.unwrap();
    let mut reader = BufReader::new(stream);
    let mut length = None;
    loop {
        let mut header = String::new();
        assert!(reader.read_line(&mut header).await.unwrap() > 0);
        if header == "\r\n" {
            break;
        }
        if let Some((name, value)) = header.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                length = Some(value.trim().parse::<usize>().unwrap());
            }
        }
    }
    let mut bytes = vec![0; length.unwrap()];
    reader.read_exact(&mut bytes).await.unwrap();
    let request = serde_json::from_slice(&bytes).unwrap();
    let chunks = [
        json!({"choices":[{"index":0,"delta":{"content":text},"finish_reason":null}]}),
        json!({"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"done","type":"function","function":{"name":"Done","arguments":"{\"summary\":\"complete\"}"}}]},"finish_reason":null}]}),
        json!({"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":10,"completion_tokens":3,"total_tokens":13}}),
    ];
    let body = chunks
        .iter()
        .map(|chunk| format!("data: {chunk}\n\n"))
        .collect::<String>()
        + "data: [DONE]\n\n";
    reader.get_mut().write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
    reader.get_mut().shutdown().await.unwrap();
    request
}

async fn until(
    events: &mut mpsc::Receiver<SessionEvent>,
    predicate: impl Fn(&SessionEvent) -> bool,
) -> SessionEvent {
    bounded(async {
        loop {
            let event = events.recv().await.expect("session events closed");
            if predicate(&event) {
                return event;
            }
        }
    })
    .await
}

#[test]
fn clear_chat_preserves_real_socket_session_watch_and_log() {
    let _serial = crate::tui::test_support::CONFIG_ENV_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    // Intentionally synchronous: this process-wide environment lock is shared with
    // synchronous TUI tests. Hold it outside the runtime so waiting cannot block
    // an async executor; an async mutex would not serialize those other users.
    std::thread::spawn(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(socket_session_scenario());
    })
    .join()
    .unwrap();
}

async fn socket_session_scenario() {
    let root = tempfile::tempdir().unwrap();
    let mut env = Environment(Vec::new());
    env.set("GREMLINS_SANDBOX_ROOT", root.path());
    env.set("GREMLINS_PROJECT_ROOT", root.path());
    gremlins::config::clear_global();
    let provider = TcpListener::bind("127.0.0.1:0").await.unwrap();
    std::fs::create_dir_all(root.path().join("config")).unwrap();
    std::fs::write(root.path().join("config/providers.yaml"), json!({"openrouter":{"api-key":"test","base-url":format!("http://{}", provider.local_addr().unwrap())}}).to_string()).unwrap();
    std::fs::write(
        root.path().join("config/settings.yaml"),
        "default-model: openrouter/socket-test\n",
    )
    .unwrap();
    let _supervisor = ArtifactTestSupervisor::start();
    let mut session = bounded(DaemonSession::connect(true)).await.unwrap();
    let mut events = session.take_events();
    let session = std::sync::Arc::new(session);
    let session_id = session.session_id().await;
    let proxy = SocketProxy::start(&session_id);
    let old_run = session.chat_run_id().await;
    let (ack, request) = bounded(async {
        tokio::join!(
            session.submit_chat_request(std::future::ready(json!({"text":"old-private-prompt"}))),
            answer(&provider, "old-private-answer")
        )
    })
    .await;
    assert_eq!(ack.unwrap()["chat_run_id"], old_run);
    assert!(request.to_string().contains("old-private-prompt"));
    until(&mut events, |e| matches!(e, SessionEvent::Chat((EventKind::Done { text, .. }, _, Some(ChatRoute::Execution(execution)))) if text.contains("old-private-answer") && execution.run_id == old_run)).await;

    let mut background = bounded(DaemonSession::connect(true)).await.unwrap();
    let _background_events = background.take_events();
    let background = std::sync::Arc::new(background);
    let (ack, _) = bounded(async {
        tokio::join!(
            background.submit_chat_request(std::future::ready(json!({"text":"background prompt"}))),
            answer(&provider, "background answer")
        )
    })
    .await;
    assert_eq!(ack.unwrap()["type"], "ok");
    let background_run = background.chat_run_id().await;
    let run = background_run.as_str();
    let watch = bounded(session.open_watch(run.into(), None, None))
        .await
        .unwrap();
    let log = bounded(session.open_log(run.into(), "log".into()))
        .await
        .unwrap();
    let corr = CorrId::new()
        .with_run(run)
        .with_stage("work")
        .with_stage_run_id("socket-execution");
    emit_corr_event(
        &corr,
        EventKind::StreamChunk {
            text: "before-clear".into(),
        },
    );
    until(&mut events, |e| matches!(e, SessionEvent::Subscription { id, frame } if *id == watch && frame["text"] == "before-clear")).await;
    emit_event(EventKind::LogLine {
        id: run.into(),
        line: "log-before-clear".into(),
    });
    until(&mut events, |e| matches!(e, SessionEvent::Subscription { id, frame } if *id == log && frame["line"].as_str().is_some_and(|s| s.ends_with("log-before-clear")))).await;

    let unpolled =
        session.submit_chat_request(std::future::ready(json!({"text":"unpolled-stale-prompt"})));
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let held = session.submit_chat_request(async move {
        started_tx.send(()).unwrap();
        release_rx.await.unwrap();
        json!({"text":"held-enrichment-stale-prompt"})
    });
    let held = tokio::spawn(held);
    bounded(started_rx).await.unwrap();

    proxy.assert_single_watch_and_log(run);
    crate::tui::exercise_clear_command(&session);
    let reset = until(
        &mut events,
        |event| matches!(event, SessionEvent::Request { tag, .. } if tag["kind"] == "reset"),
    )
    .await;
    if let SessionEvent::Request { result, .. } = reset {
        assert_eq!(result.unwrap()["chat_run_id"], session.chat_run_id().await);
    }
    release_tx.send(()).unwrap();
    assert_eq!(
        bounded(held).await.unwrap().unwrap_err(),
        "session epoch is stale"
    );
    assert_eq!(
        bounded(unpolled).await.unwrap_err(),
        "session epoch is stale"
    );
    let new_run = session.chat_run_id().await;
    assert_ne!(new_run, old_run);
    assert_eq!(session.session_id().await, session_id);
    while events.try_recv().is_ok() {}
    // A late frame from the retired conversation must not reach chat display.
    emit_corr_event(
        &CorrId::new()
            .with_run(&old_run)
            .with_stage("chat")
            .with_stage_run_id("retired-execution"),
        EventKind::StreamChunk {
            text: "old-private-late-output".into(),
        },
    );
    // No request or subscription reopen between clear and these live frames.
    emit_corr_event(
        &corr,
        EventKind::StreamChunk {
            text: "after-clear".into(),
        },
    );
    emit_event(EventKind::LogLine {
        id: run.into(),
        line: "log-after-clear".into(),
    });
    let mut watched = false;
    let mut logged = false;
    bounded(async {
        while !watched || !logged {
            match events.recv().await.expect("events closed after clear") {
                SessionEvent::Chat(event) => panic!("old chat leaked after clear: {event:?}"),
                SessionEvent::Subscription { id, frame } => {
                    watched |= id == watch && frame["text"] == "after-clear";
                    logged |= id == log
                        && frame["line"]
                            .as_str()
                            .is_some_and(|s| s.ends_with("log-after-clear"));
                }
                _ => {}
            }
        }
    })
    .await;
    proxy.assert_single_watch_and_log(run);
    assert!(session.subscriptions.lock().unwrap().contains_key(&watch));
    assert!(session.subscriptions.lock().unwrap().contains_key(&log));
    let (ack, request) = bounded(async {
        tokio::join!(
            session.submit_chat_request(std::future::ready(
                json!({"text":"new-conversation-prompt"})
            )),
            answer(&provider, "new-conversation-answer")
        )
    })
    .await;
    assert_eq!(ack.unwrap()["chat_run_id"], new_run);
    let messages = request["messages"].to_string();
    assert!(messages.contains("new-conversation-prompt"));
    assert!(!messages.contains("old-private-prompt"));
    assert!(!messages.contains("old-private-answer"));
    assert!(!messages.contains("stale-prompt"));
    bounded(async {
        loop {
            if let SessionEvent::Chat((kind, _, execution)) = events.recv().await.unwrap() {
                assert!(!serde_json::to_string(&kind)
                    .unwrap()
                    .contains("old-private"));
                let run_id = match &execution {
                    Some(ChatRoute::Execution(execution)) => Some(&execution.run_id),
                    Some(ChatRoute::Discontinuity { run_id }) => Some(run_id),
                    None => None,
                };
                if let Some(run_id) = run_id {
                    assert_eq!(run_id, &new_run, "retired chat output leaked");
                }
                if let EventKind::Done { text, .. } = kind {
                    let Some(ChatRoute::Execution(execution)) = execution else {
                        panic!("done event must have an execution route")
                    };
                    assert_eq!(execution.run_id, new_run);
                    assert!(text.contains("new-conversation-answer"));
                    break;
                }
            }
        }
    })
    .await;
    proxy.assert_single_watch_and_log(run);
    bounded(session.close()).await;
    bounded(background.close()).await;
}
