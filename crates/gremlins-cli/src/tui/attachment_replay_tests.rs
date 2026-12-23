use super::*;
use crate::daemon_client::SessionEvent;
use gremlins::executor::socket;
use serde_json::json;
use std::{fs, process::Command, time::Duration};
use tokio::{io::BufReader, net::UnixListener};

#[test]
fn finished_attachment_replays_transcript() {
    const CHILD: &str = "GREMLINS_TUI_REPLAY_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let root = tempfile::tempdir().unwrap();
        let completed = root.path().join("completed");
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tui::attachment_replay_tests::finished_attachment_replays_transcript",
                "--nocapture",
            ])
            .env(CHILD, &completed)
            .env("GREMLINS_SANDBOX_ROOT", root.path())
            .output()
            .unwrap();
        assert!(
            output.status.success() && completed.is_file(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        tokio::time::timeout(Duration::from_secs(10), finished_attachment())
            .await
            .unwrap();
    });
    fs::write(std::env::var_os(CHILD).unwrap(), b"completed").unwrap();
}

async fn finished_attachment() {
    gremlins::config::init_global().unwrap();
    let root = gremlins::config::state_root();
    fs::create_dir_all(&root).unwrap();
    let dir = root.join("gr-tui-replay-0001");
    fs::create_dir_all(&dir).unwrap();
    fs::write(
        dir.join("state.json"),
        json!({"id":"gr-tui-replay","exit_code":0}).to_string(),
    )
    .unwrap();
    gremlins::store_test_support::write_finished_marker(&dir).unwrap();
    let events = [
        json!({"type":"stream_chunk","text":"finished replay answer"}),
        json!({"type":"turn_complete","turn":1,"text":"finished replay answer","tool_calls":[]}),
    ];
    let log = events
        .into_iter()
        .enumerate()
        .map(|(index, event)| {
            json!({"ts":index + 1,"seq":index + 1,
            "corr_id":"r:gr-tui-replay:s:review:x:i:y:agent", "event":event})
            .to_string()
                + "\n"
        })
        .collect::<String>();
    fs::write(dir.join("log"), log).unwrap();

    let control = UnixListener::bind(socket::socket_path(&root)).unwrap();
    let session_listener =
        UnixListener::bind(socket::session_socket_path(&root, "tui-owner")).unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = control.accept().await.unwrap();
        let mut reader = BufReader::new(stream);
        let version = socket::read_json_line(&mut reader).await.unwrap().unwrap();
        assert_eq!(version["op"], "version");
        socket::write_json_line(reader.get_mut(), &json!({"version":gremlins::VERSION}))
            .await
            .unwrap();
        let create = socket::read_json_line(&mut reader).await.unwrap().unwrap();
        assert_eq!(create["op"], "create_session");
        socket::write_json_line(
            reader.get_mut(),
            &json!({
                "type":"session_created", "req_id":create["req_id"],
                "session_id":"tui-owner", "chat_run_id":"reserved-chat"
            }),
        )
        .await
        .unwrap();
        let (_session, _) = session_listener.accept().await.unwrap();
        // Finished replay must use the persisted log, not open another socket.
        tokio::select! {
            connection = session_listener.accept() => panic!("unexpected watch connection: {connection:?}"),
            connection = control.accept() => panic!("unexpected control connection: {connection:?}"),
            _ = std::future::pending::<()>() => {}
        }
    });
    let mut session = DaemonSession::connect(false).await.unwrap();
    let mut receiver = session.take_events();
    let session = Arc::new(session);
    let mut app = App::new();
    let mut live = LiveArea::with_backend(ratatui::backend::TestBackend::new(100, 40), 100, 40);
    let mut attachment = Attachment::default();
    select_passive_watch(
        &mut app,
        &mut live,
        &session,
        Target::from_run("gr-tui-replay"),
        &mut attachment,
    )
    .await;
    let owner = attachment.subscription.unwrap();
    let mut frame_count = 0;
    loop {
        match receiver.recv().await.unwrap() {
            SessionEvent::SubscriptionOpened { id, tag, result } => {
                assert_eq!(id, owner);
                assert_eq!(tag, json!({"kind":"attachment"}));
                result.unwrap();
            }
            SessionEvent::Subscription { id, frames } => {
                assert_eq!(id, owner);
                for mut value in frames {
                    value["_passive_watch"] = json!(true);
                    let generation = attachment.generation;
                    apply_attachment_frame(
                        &mut app,
                        &mut live,
                        &mut attachment,
                        AttachmentFrame {
                            generation,
                            target: Target::from_run("gr-tui-replay"),
                            execution: None,
                            value,
                        },
                    );
                    frame_count += 1;
                }
            }
            SessionEvent::SubscriptionCompleted { id } => {
                assert_eq!(id, owner);
                break;
            }
            other => panic!("unexpected session event: {other:?}"),
        }
    }
    assert_eq!(frame_count, 2);
    screen_app::compose(&mut live, &app, None).unwrap();
    let rendered = live
        .backend()
        .buffer()
        .content
        .iter()
        .map(|cell| cell.symbol())
        .collect::<String>();
    assert_eq!(
        rendered.matches("finished replay answer").count(),
        1,
        "{rendered}"
    );
    assert!(attachment.execution.is_none());
    session.close().await;
    assert!(!server.is_finished(), "fake socket server failed");
    server.abort();
}
