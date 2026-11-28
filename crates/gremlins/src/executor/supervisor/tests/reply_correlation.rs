use super::*;
use serde_json::json;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

async fn frame(reader: &mut BufReader<UnixStream>) -> Value {
    tokio::time::timeout(Duration::from_secs(2), socket::read_json_line(reader))
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn control_replies_echo_request_ids_on_success_and_failure() {
    let (registry, _) = spawn_test_actor().await;
    let sessions = Arc::new(Mutex::new(HashMap::new()));
    let (server, peer) = UnixStream::pair().unwrap();
    let (_, write) = server.into_split();
    let writer = SharedWriter::new(write);
    let mut reader = BufReader::new(peer);
    for (op, expected) in [
        ("version", "ok"),
        ("ls", "ok"),
        ("status", "error"),
        ("unknown", "error"),
    ] {
        let request = json!({"op":op, "req_id":format!("request-{op}")});
        super::super::dispatch_op(op, &request, &registry, &writer, &sessions).await;
        let reply = frame(&mut reader).await;
        assert_eq!(reply["type"], expected);
        assert_eq!(reply["req_id"], request["req_id"]);
    }
    super::super::dispatch_op("version", &json!({}), &registry, &writer, &sessions).await;
    assert!(frame(&mut reader).await.get("req_id").is_none());
}

#[tokio::test]
async fn session_replies_echo_ids_including_handler_and_verification_errors() {
    let (registry, _) = spawn_test_actor().await;
    let (id, task) = create_session(&registry).await;
    let (server, peer) = UnixStream::pair().unwrap();
    let (_, write) = server.into_split();
    let writer = SharedWriter::new(write);
    let mut reader = BufReader::new(peer);
    for (op, expected) in [
        ("chat_model", "ok"),
        ("read_blob", "error"),
        ("read_definition", "error"),
        ("chat", "error"),
        ("cancel_chat", "ok"),
        ("unknown", "error"),
    ] {
        let request = json!({"op":op, "req_id":format!("session-{op}")});
        super::super::session::handle_session_op(op, &request, &writer, &id, &registry, &task)
            .await;
        let reply = frame(&mut reader).await;
        assert_eq!(reply["type"], expected, "{op}: {reply}");
        assert_eq!(reply["req_id"], request["req_id"], "{op}");
    }
    let (tx, rx) = mpsc::channel(1);
    tx.send(json!({"op":"chat_model", "session_id":"wrong", "req_id":"wrong-session"}))
        .await
        .unwrap();
    drop(tx);
    super::super::session::run_session_dispatcher(rx, writer, id, registry, task.clone()).await;
    let reply = frame(&mut reader).await;
    assert_eq!(reply["type"], "error");
    assert_eq!(reply["req_id"], "wrong-session");
    teardown_session(&task).await;
}

#[tokio::test]
async fn handoff_and_auxiliary_errors_echo_request_ids() {
    let (registry, _) = spawn_test_actor().await;
    for auxiliary in [false, true] {
        for op in ["attach", "log", "watch", "input"] {
            let (server, mut peer) = UnixStream::pair().unwrap();
            let registry = registry.clone();
            let handler = tokio::spawn(async move {
                if auxiliary {
                    let (read, write) = server.into_split();
                    super::super::session::handle_session_aux(
                        read,
                        write,
                        "session".into(),
                        registry,
                    )
                    .await;
                } else {
                    super::super::handle_connection(
                        server,
                        registry,
                        Arc::new(Mutex::new(HashMap::new())),
                    )
                    .await;
                }
            });
            let request =
                json!({"op":op, "session_id":"session", "req_id":format!("handoff-{op}")});
            peer.write_all(format!("{request}\n").as_bytes())
                .await
                .unwrap();
            let mut reader = BufReader::new(peer);
            let reply = frame(&mut reader).await;
            assert_eq!(reply["type"], "error", "{op}: {reply}");
            assert_eq!(reply["req_id"], request["req_id"]);
            drop(reader);
            tokio::time::timeout(Duration::from_secs(2), handler)
                .await
                .unwrap()
                .unwrap();
        }
    }
}

#[tokio::test]
async fn scoped_reply_writer_does_not_tag_events_or_overwrite_receipt_ids() {
    let (server, peer) = UnixStream::pair().unwrap();
    let (_, write) = server.into_split();
    let writer = SharedWriter::new(write);
    let first = writer.for_request(&json!({"req_id":"first"}));
    let second = writer.for_request(&json!({"req_id":"second"}));
    let mut reader = BufReader::new(peer);
    for (output, value, expected) in [
        (&first, json!({"type":"ok"}), Some(json!("first"))),
        (&second, json!({"type":"error"}), Some(json!("second"))),
        (&first, json!({"type":"stream_chunk", "text":"hello"}), None),
        (&writer, json!({"type":"error"}), None),
        (
            &first,
            json!({"type":"error", "req_id":"command"}),
            Some(json!("command")),
        ),
        (&first.for_request(&json!({})), json!({"type":"ok"}), None),
    ] {
        output.write_json_line(&value).await.unwrap();
        let reply = frame(&mut reader).await;
        assert_eq!(reply.get("req_id"), expected.as_ref());
    }
}
