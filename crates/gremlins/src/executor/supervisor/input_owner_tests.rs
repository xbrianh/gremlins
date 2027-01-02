use super::*;
use crate::clients::cancel::CancelToken;
use crate::clients::execution_input::{
    ExecutionIdentity, InputCommand, InputReceiver, InputRegistry, InputRevoker,
};
use crate::executor::supervisor::{
    chat::spawn_chat_gremlin,
    run_registry::LiveInput,
    session_task::{spawn_session_task, SessionTaskHandle},
};
use crate::model_uri::ModelURI;
use serde_json::json;

struct Fixture {
    run_id: String,
    registry: Arc<RunRegistry>,
    inputs: InputRegistry,
    _gremlin: Option<crate::executor::gremlin::Gremlin>,
    session: Option<SessionTaskHandle>,
    sandbox: crate::test_support::Sandbox,
}
impl Fixture {
    async fn new() -> Self {
        Self::with_registered_kind("pipeline").await
    }

    async fn with_registered_kind(kind: &str) -> Self {
        let sandbox = crate::test_support::Sandbox::new();
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let gremlin = crate::executor::gremlin::Gremlin::init_chat(
            &registry.reserve_chat_id().await.unwrap(),
            &ModelURI::parse("openai/echo").unwrap(),
            "helpful",
            sandbox.path(),
            &Default::default(),
            std::sync::Arc::new(crate::config::Config::default()),
            "test",
        )
        .await
        .unwrap();
        let run_id = gremlin.id().to_string();
        if kind == "pipeline" {
            gremlin.arrange_pipeline_input_owner().await;
        }
        let mut session = None;
        let gremlin = if kind == "pipeline" {
            Some(
                registry
                    .register_pipeline_input_for_test(gremlin, CancelToken::new())
                    .await,
            )
        } else {
            let owner = spawn_session_task(
                sandbox.path().into(),
                "sess-owner".into(),
                registry.clone(),
                None,
            );
            assert!(owner.reserve_chat_run_id(run_id.clone()).await);
            let lock = registry.lock_inactive(&run_id).await.unwrap();
            spawn_chat_gremlin(
                gremlin,
                std::sync::Arc::new(lock),
                registry.clone(),
                owner.clone(),
            )
            .await
            .unwrap();
            session = Some(owner);
            None
        };
        let inputs = InputRegistry::default();
        let interactive = match (kind, registry.get_live_input(&run_id).await.unwrap()) {
            ("chat", LiveInput::Chat(interactive)) => interactive,
            ("pipeline", LiveInput::NonChat(interactive)) => interactive,
            _ => panic!("live input must reflect the registered kind"),
        };
        interactive.set_input_registry(inputs.clone());
        Self {
            run_id,
            registry,
            inputs,
            _gremlin: gremlin,
            session,
            sandbox,
        }
    }
    async fn stop(&self) {
        if let Some(session) = &self.session {
            session.teardown(true).await;
        }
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
    fn request(&self) -> Value {
        json!({"op":"input", "target":format!("r:{}:s:build:x:execution", self.run_id), "nonce":7, "req_id":"bind"})
    }
}

#[tokio::test]
async fn two_sessions_bind_one_execution_and_deliver_inputs_in_order() {
    let fixture = Fixture::new().await;
    let (mut inbox, _revoker) = fixture.inbox();
    let request = fixture.request();
    let sessions = ["sess-first", "sess-second"].map(|session_id| {
        spawn_session_task(
            fixture.sandbox.path().to_path_buf(),
            session_id.into(),
            fixture.registry.clone(),
            None,
        )
    });
    let first = sessions[0]
        .bind_input(input_rules::descriptor(&request).unwrap())
        .await
        .unwrap();
    let second = sessions[1]
        .bind_input(input_rules::descriptor(&request).unwrap())
        .await
        .unwrap();
    let receipts = [
        (&first, "first", "first line"),
        (&second, "second", "second line"),
    ]
    .map(|(bound, req_id, text)| bound.enqueue(Command::Message { req_id, text }).unwrap());
    for expected in ["first line", "second line"] {
        let InputCommand::Correction(correction) = inbox.try_recv().unwrap() else {
            panic!("expected a correction from each session");
        };
        assert!(correction.incorporate(|_, text| assert_eq!(text, expected)));
    }
    for mut receipt in receipts {
        assert_eq!(receipt.try_recv().unwrap(), Delivery::Delivered);
    }
    for session in sessions {
        session.teardown(true).await;
    }
    fixture.stop().await;
}

#[tokio::test(start_paused = true)]
async fn buffered_input_requires_a_successful_ack() {
    for timeout in [false, true] {
        let fixture = Fixture::new().await;
        let (mut inbox, _revoker) = fixture.inbox();
        let request = fixture.request();
        let bound = bind_global(
            input_rules::descriptor(&request).unwrap(),
            &fixture.registry,
        )
        .await
        .unwrap();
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
        fixture.stop().await;
    }

    let fixture = Fixture::with_registered_kind("chat").await;
    let (mut inbox, _revoker) = fixture.inbox();
    let request = fixture.request();
    let error = bind_global(
        input_rules::descriptor(&request).unwrap(),
        &fixture.registry,
    )
    .await
    .err()
    .unwrap();
    let error = binding_error(&request, error);
    assert_eq!(error["message"], "chat input requires its owning session");
    assert_eq!(error["req_id"], "bind");
    let session = fixture.session.as_ref().unwrap();
    let bound = session
        .bind_input(input_rules::descriptor(&request).unwrap())
        .await
        .unwrap();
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
    bound.closed().await;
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
    let bound = bind_global(
        input_rules::descriptor(&request).unwrap(),
        &fixture.registry,
    )
    .await
    .unwrap();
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
async fn correction_receipt_is_pending_before_incorporation() {
    let fixture = Fixture::new().await;
    let (_inbox, _revoker) = fixture.inbox();
    let request = fixture.request();
    let bound = bind_global(
        input_rules::descriptor(&request).unwrap(),
        &fixture.registry,
    )
    .await
    .unwrap();
    let mut request = request;
    request["text"] = json!("fix");
    let mut receipt = correction(
        &request,
        input_rules::validate_wire(&request).unwrap(),
        "fix",
        &bound,
    )
    .unwrap();
    assert!(matches!(
        receipt.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    fixture.stop().await;
}

// The capability, not the select-loop's prior closure poll, owns authorization.
#[tokio::test]
async fn closed_binding_rejects_dispatch() {
    let fixture = Fixture::new().await;
    let (mut inbox, _revoker) = fixture.inbox();
    let bound = bind_global(
        input_rules::descriptor(&fixture.request()).unwrap(),
        &fixture.registry,
    )
    .await
    .unwrap();
    bound.close();
    bound.closed().await;
    assert!(bound
        .enqueue(Command::Bail {
            req_id: "late",
            reason: None
        })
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
async fn failed_enqueue_reports_error_without_queued() {
    let fixture = Fixture::new().await;
    let (_inbox, _revoker) = fixture.inbox();
    let request = fixture.request();
    let bound = bind_global(
        input_rules::descriptor(&request).unwrap(),
        &fixture.registry,
    )
    .await
    .unwrap();
    let mut held = Vec::new();
    while let Ok(receipt) = bound.enqueue(Command::Message {
        req_id: "fill",
        text: "fill",
    }) {
        held.push(receipt);
    }
    let mut request = request;
    request["text"] = json!("fix");
    let result = correction(
        &request,
        input_rules::validate_wire(&request).unwrap(),
        "fix",
        &bound,
    );
    assert!(result.is_err());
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
async fn detach_preserves_pending_receipt() {
    use tokio::io::AsyncWriteExt;

    let fixture = Fixture::new().await;
    let (mut inbox, _revoker) = fixture.inbox();
    let request = fixture.request();
    let bound = bind_global(
        input_rules::descriptor(&request).unwrap(),
        &fixture.registry,
    )
    .await
    .unwrap();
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
    peer.shutdown().await.unwrap();
    assert_eq!(frames.recv().await.unwrap()["type"], "queued");
    assert_eq!(frames.recv().await.unwrap()["type"], "detached");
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
