use super::{test_registry, Sandbox};
use crate::clients::agent::scripted::{named_mock, usage, Scripted, ScriptedBackend, Step};
use crate::clients::client::install_test_backend;
use crate::executor::socket::{read_json_line, write_json_line};
use crate::executor::supervisor::handle_connection;
use crate::test_support::within;
use rig_core::completion::Message;
use rig_core::test_utils::MockStreamEvent;
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::io::BufReader;
use tokio::net::unix::OwnedReadHalf;
use tokio::net::UnixStream;
use tokio::sync::Notify;

async fn reply(read: &mut BufReader<OwnedReadHalf>) -> Value {
    within(5, "waiting for supervisor reply", read_json_line(read))
        .await
        .unwrap()
        .expect("connection closed before the reply")
}

#[tokio::test]
async fn oneshot_does_not_block_other_requests_and_is_cancelled_on_disconnect() {
    let sandbox = Sandbox::new();
    let model = format!("oneshot-{}", uuid::Uuid::new_v4());
    let spec = format!("model://anthropic/{model}");
    let overlay = sandbox.join(".gremlins");
    std::fs::create_dir(&overlay).unwrap();
    std::fs::write(
        overlay.join("settings.yaml"),
        format!("model-profiles:\n  brief:\n    model: {spec}\n"),
    )
    .unwrap();

    let first_started = Arc::new(Notify::new());
    let first_release = Arc::new(Notify::new());
    let second_started = Arc::new(Notify::new());
    let second_release = Arc::new(Notify::new());
    let second_pending = Arc::downgrade(&second_release);
    let mut script = named_mock(&model, []);
    script.transport = Scripted::steps([
        vec![
            Step::Wait {
                started: first_started.clone(),
                release: first_release.clone(),
            },
            Step::Events(vec![MockStreamEvent::text("The answer."), usage(70)]),
        ],
        vec![Step::Wait {
            started: second_started.clone(),
            release: second_release,
        }],
    ]);
    install_test_backend(&spec, Arc::new(ScriptedBackend(script.clone())));

    let (registry, _shutdown) = test_registry().await;
    let (server, client) = UnixStream::pair().unwrap();
    let connection = tokio::spawn(handle_connection(server, registry, Default::default()));
    let (read, mut write) = client.into_split();
    let mut read = BufReader::new(read);
    let message = "What's your take?";
    let request = |id| {
        json!({
            "op": "oneshot", "req_id": id, "model": "profile/brief", "message": message,
            "project_root": sandbox.path(),
        })
    };
    write_json_line(&mut write, &request("first"))
        .await
        .unwrap();
    within(
        5,
        "waiting for the first model request",
        first_started.notified(),
    )
    .await;
    write_json_line(&mut write, &json!({"op":"version", "req_id":"version"}))
        .await
        .unwrap();
    assert_eq!(
        reply(&mut read).await,
        json!({
            "type": "ok", "req_id": "version", "version": crate::VERSION,
        })
    );
    first_release.notify_one();
    assert_eq!(
        reply(&mut read).await,
        json!({
            "type": "ok", "req_id": "first", "model": spec, "text": "The answer.",
            "input_tokens": 70, "output_tokens": 7, "truncated": false,
        })
    );

    let requests = script.requests();
    assert_eq!(requests.len(), 1);
    // The request expresses system prompts as separate history messages.
    assert_eq!(requests[0].chat_history, [Arc::new(Message::user(message))]);
    assert!(requests[0].tools.is_empty());

    write_json_line(&mut write, &request("second"))
        .await
        .unwrap();
    within(
        5,
        "waiting for the second model request",
        second_started.notified(),
    )
    .await;
    assert!(second_pending.upgrade().is_some());
    drop(read);
    drop(write);
    within(5, "waiting for the connection to close", connection)
        .await
        .unwrap();
    assert!(
        second_pending.upgrade().is_none(),
        "held model request was not dropped"
    );
}
