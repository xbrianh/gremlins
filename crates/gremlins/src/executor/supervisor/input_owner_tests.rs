use super::*;
use crate::clients::execution_input::{
    ExecutionIdentity, InputCommand, InputReceiver, InputRegistry, InputRevoker,
};
use crate::executor::supervisor::{
    run_registry::LiveInput, session_task::spawn_session_task, CancelToken,
};
use crate::model_uri::ModelURI;
use serde_json::json;

struct Fixture {
    run_id: String,
    registry: Arc<RunRegistry>,
    inputs: InputRegistry,
    _gremlin: crate::executor::gremlin::Gremlin,
    sandbox: crate::test_support::Sandbox,
}
impl Fixture {
    async fn new() -> Self {
        Self::with_saved_kind("pipeline").await
    }

    async fn with_saved_kind(kind: &str) -> Self {
        let sandbox = crate::test_support::Sandbox::new();
        let run_id = format!("owner-{}", uuid::Uuid::new_v4());
        let gremlin = crate::executor::gremlin::Gremlin::init_chat(
            &run_id,
            &ModelURI::parse("openai/echo").unwrap(),
            "helpful",
            sandbox.path(),
            &Default::default(),
            std::sync::Arc::new(crate::config::Config::default()),
        )
        .unwrap();
        if kind != "chat" {
            {
                let store = gremlin.state.store_ref();
                let checkpoint = store.read_checkpoint().expect("read fixture checkpoint");
                let mut candidate = checkpoint
                    .decode_object()
                    .expect("decode fixture checkpoint");
                candidate.insert("kind".into(), json!(kind));
                let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
                assert_eq!(
                    store
                        .replace_checkpoint(checkpoint.version(), &bytes)
                        .expect("replace fixture checkpoint"),
                    crate::executor::state::contracts::CheckpointWrite::Applied
                );
            }
        }
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let gremlin = registry
            .register_chat_gremlin(run_id.clone(), gremlin, CancelToken::new())
            .await;
        let inputs = InputRegistry::default();
        let interactive = match (kind, registry.get_live_input(&run_id).await.unwrap()) {
            ("chat", LiveInput::Chat(interactive)) => interactive,
            ("pipeline", LiveInput::NonChat(interactive)) => interactive,
            _ => panic!("live input must reflect the saved kind"),
        };
        interactive.set_input_registry(inputs.clone());
        Self {
            run_id,
            registry,
            inputs,
            _gremlin: gremlin,
            sandbox,
        }
    }
    async fn stop(&self) {
        self.registry.stop_run(&self.run_id).await;
    }
    fn inbox(&self) -> (InputReceiver, Arc<InputRevoker>) {
        self.inputs.register_with_nonce(
            ExecutionIdentity {
                run_id: self.run_id.clone(),
                stage_name: "build".into(),
                stage_run_id: "execution".into(),
            },
            Some(7),
            |_| {},
        )
    }
    fn claim(&self) -> crate::executor::supervisor::run_registry::ControllerClaim {
        self.registry
            .claim_controller(&self.run_id, "execution")
            .unwrap()
    }
    fn request(&self) -> Value {
        json!({"op":"input", "target":format!("r:{}:s:build:x:execution", self.run_id), "nonce":7, "req_id":"bind"})
    }
}

#[tokio::test(start_paused = true)]
async fn ack_failure_and_timeout_release_without_dispatch() {
    for timeout in [false, true] {
        let fixture = Fixture::new().await;
        let (mut inbox, _revoker) = fixture.inbox();
        let request = fixture.request();
        let bound = bind_global(&request, &fixture.registry).await.unwrap();
        let reader = BufReader::new(&b"{\"cmd\":\"bail\",\"req_id\":\"buffered\"}\n"[..]);
        let serving = serve_bound_io(&request, &bound, reader, move |_| async move {
            if timeout {
                std::future::pending::<()>().await;
            }
            Err("ack failed".into())
        });
        tokio::pin!(serving);
        tokio::select! {
            _ = &mut serving => {},
            _ = async {
                tokio::task::yield_now().await;
                tokio::time::advance(WRITE_TIMEOUT).await;
            }, if timeout => { serving.await; }
        }
        assert!(matches!(
            inbox.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        let _claim = fixture.claim();
        fixture.stop().await;
    }

    let fixture = Fixture::with_saved_kind("chat").await;
    let (mut inbox, _revoker) = fixture.inbox();
    let request = fixture.request();
    let error = bind_global(&request, &fixture.registry)
        .await
        .err()
        .unwrap();
    assert_eq!(error["message"], "chat input requires its owning session");
    assert_eq!(error["req_id"], "bind");
    let session = spawn_session_task(
        fixture.sandbox.path().to_path_buf(),
        "sess-owner".into(),
        fixture.registry.clone(),
        None,
    );
    assert!(session.add_chat_id(&fixture.run_id).await);
    let bound = session.bind_input(&request).await.unwrap();
    let reader = BufReader::new(&b"{\"cmd\":\"bail\",\"req_id\":\"buffered\"}\n"[..]);
    let (started, mut ack_started) = mpsc::unbounded_channel();
    let serving = serve_bound_io(&request, &bound, reader, move |_| {
        let started = started.clone();
        async move {
            started.send(()).unwrap();
            std::future::pending::<Result<(), String>>().await
        }
    });
    tokio::pin!(serving);
    tokio::select! {
        _ = ack_started.recv() => {}
        _ = &mut serving => panic!("ACK writer must remain pending"),
    }
    session.mark_closed().await;
    let _claim = fixture.claim();
    serving.await;
    assert!(matches!(
        inbox.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    fixture.stop().await;
}

struct RaceReader {
    command: Option<&'static [u8]>,
    settle: Option<Box<dyn FnOnce() + Send>>,
}
impl tokio::io::AsyncRead for RaceReader {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        if let Some(command) = self.command.take() {
            buf.put_slice(command);
            return std::task::Poll::Ready(Ok(()));
        }
        if let Some(settle) = self.settle.take() {
            settle();
        }
        std::task::Poll::Pending
    }
}

#[tokio::test]
async fn revoke_preserves_original_delivered_before_ended() {
    let fixture = Fixture::new().await;
    let (mut inbox, _revoker) = fixture.inbox();
    let (close, closed) = tokio::sync::oneshot::channel();
    let (selected, selection) = tokio::sync::oneshot::channel();
    let request = fixture.request();
    let bound = bind_global(&request, &fixture.registry).await.unwrap();
    let reader = RaceReader {
        command: Some(b"{\"cmd\":\"message\",\"text\":\"fix\",\"req_id\":\"race\"}\n"),
        settle: Some(Box::new(move || {
            let InputCommand::Correction(correction) = inbox.try_recv().unwrap() else {
                panic!("expected correction")
            };
            close.send(()).unwrap();
            tokio::spawn(async move {
                // Closure has been selected with the original receipt still pending.
                selection.await.unwrap();
                assert!(correction.incorporate(|_, _| {}));
                drop(inbox);
            });
        })),
    };
    let (output, mut frames) = mpsc::unbounded_channel();
    serve_pending_io(
        Some(&bound),
        Some(BufReader::new(reader)),
        None,
        async move {
            closed.await.unwrap();
            selected.send(()).unwrap();
        },
        move |frame| {
            let output = output.clone();
            async move { output.send(frame).map_err(|e| e.to_string()) }
        },
    )
    .await;
    let mut kinds = Vec::new();
    while let Some(frame) = frames.recv().await {
        let kind = frame["type"].as_str().unwrap();
        if matches!(kind, "delivered" | "ended") {
            kinds.push(kind.to_owned());
        }
    }
    assert_eq!(kinds, ["delivered", "ended"]);
    fixture.stop().await;
}

#[tokio::test]
async fn correction_releases_before_shared_settlement() {
    let fixture = Fixture::new().await;
    let (_inbox, _revoker) = fixture.inbox();
    let request = fixture.request();
    let bound = bind_global(&request, &fixture.registry).await.unwrap();
    let mut request = request;
    request["text"] = json!("fix");
    let mut receipt = correction(&request, &bound).unwrap();
    assert!(matches!(
        receipt.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    let _claim = fixture.claim();
    fixture.stop().await;
}

// The capability, not the select-loop's prior closure poll, owns authorization.
#[tokio::test]
async fn released_binding_rejects_dispatch() {
    let fixture = Fixture::new().await;
    let (mut inbox, _revoker) = fixture.inbox();
    let bound = bind_global(&fixture.request(), &fixture.registry)
        .await
        .unwrap();
    bound.release_claim();
    let _claim = fixture.claim();
    assert!(bound
        .enqueue(|sender| command(
            Command::Bail {
                req_id: "late",
                reason: None
            },
            sender
        ))
        .is_err());
    assert!(matches!(
        inbox.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    fixture.stop().await;
}

#[tokio::test(start_paused = true)]
async fn connected_one_shot_waits_for_slow_final_write() {
    let (settle, receipt) = tokio::sync::oneshot::channel();
    settle.send(Delivery::Delivered).unwrap();
    let (output, mut frames) = mpsc::unbounded_channel();
    serve_pending_io::<BufReader<tokio::io::Empty>, _, _>(
        None,
        None,
        Some((json!({"req_id":"slow"}), Ok(receipt))),
        std::future::pending(),
        move |frame| {
            let output = output.clone();
            async move {
                if frame["type"] == "delivered" {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                output.send(frame).map_err(|error| error.to_string())
            }
        },
    )
    .await;
    assert_eq!(frames.recv().await.unwrap()["type"], "queued");
    assert_eq!(frames.recv().await.unwrap()["type"], "delivered");
}

#[tokio::test]
async fn failed_enqueue_releases_without_queued() {
    let fixture = Fixture::new().await;
    let (_inbox, _revoker) = fixture.inbox();
    let request = fixture.request();
    let bound = bind_global(&request, &fixture.registry).await.unwrap();
    let mut held = Vec::new();
    while let Ok(receipt) = bound.sender.try_send("fill".into(), "fill".into()) {
        held.push(receipt);
    }
    let mut request = request;
    request["text"] = json!("fix");
    let result = correction(&request, &bound);
    assert!(result.is_err());
    let _claim = fixture.claim();
    let (output, mut frames) = mpsc::unbounded_channel();
    serve_pending_io::<BufReader<tokio::io::Empty>, _, _>(
        None,
        None,
        Some((request, result)),
        std::future::pending(),
        move |frame| {
            let output = output.clone();
            async move { output.send(frame).map_err(|e| e.to_string()) }
        },
    )
    .await;
    assert_eq!(frames.recv().await.unwrap()["type"], "error");
    assert!(frames.recv().await.is_none());
    fixture.stop().await;
}

#[tokio::test]
async fn detach_releases_controller_before_original_receipt_settles() {
    let fixture = Fixture::new().await;
    let (mut inbox, _revoker) = fixture.inbox();
    let request = fixture.request();
    let bound = bind_global(&request, &fixture.registry).await.unwrap();
    let (mut peer, reader) = tokio::io::duplex(1024);
    let (output, mut frames) = mpsc::unbounded_channel();
    let task = tokio::spawn(async move {
        serve_bound_io(&request, &bound, BufReader::new(reader), move |frame| {
            let output = output.clone();
            async move { output.send(frame).map_err(|e| e.to_string()) }
        })
        .await;
    });
    assert_eq!(
        frames.recv().await.unwrap(),
        json!({"type":"input_bound", "target":fixture.request()["target"], "req_id":"bind"})
    );
    for command in [
        json!({"cmd":"message","req_id":"fix","text":"correct"}),
        json!({"cmd":"detach"}),
    ] {
        crate::executor::socket::write_json_line(&mut peer, &command)
            .await
            .unwrap();
    }
    assert_eq!(frames.recv().await.unwrap()["type"], "queued");
    assert_eq!(frames.recv().await.unwrap()["type"], "detached");
    let _claim = fixture.claim();
    let InputCommand::Correction(correction) = inbox.try_recv().unwrap() else {
        panic!("expected original correction")
    };
    assert!(correction.incorporate(|_, _| {}));
    assert!(matches!(
        inbox.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    assert_eq!(
        frames.recv().await.unwrap(),
        json!({"type":"delivered","req_id":"fix"})
    );
    task.await.unwrap();
    fixture.stop().await;
}
