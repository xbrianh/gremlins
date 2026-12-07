use super::{Replay, SessionEvent};
use serde_json::json;
use tokio::sync::mpsc;

#[tokio::test]
async fn controls_bypass_pending_snapshot_work() {
    let (events, mut receiver) = mpsc::channel(1);
    let (wire, rx) = mpsc::channel(4);
    let notice = json!({"type":"lagged", "message":"during snapshot"});
    wire.send(notice.clone()).await.unwrap();
    let mut output = Replay::new(7, &events, rx);
    let work = async {
        tokio::task::yield_now().await;
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    };
    output.during(work).await;
    assert!(
        matches!(receiver.recv().await, Some(SessionEvent::Subscription { id: 7, frames }) if frames == vec![notice])
    );
}

#[tokio::test]
async fn pass_through_batches_boundary_held_and_queued_frames() {
    let (events, mut receiver) = mpsc::channel(4);
    let (wire, rx) = mpsc::channel(4);
    let boundary = json!({"opaque":"boundary"});
    let held = json!({"opaque":"held"});
    let queued = json!({"opaque":"queued"});
    wire.send(queued.clone()).await.unwrap();
    drop(wire);
    let mut output = Replay::new(7, &events, rx);
    output.held.push_back(held.clone());
    output.pass_through(Some(boundary.clone())).await;
    assert!(matches!(receiver.recv().await,
        Some(SessionEvent::Subscription { id: 7, frames })
        if frames == vec![boundary, held, queued]));
    assert!(receiver.try_recv().is_err());
}

#[tokio::test]
async fn catchup_failure_flushes_history() {
    use super::super::{replay_reader::with_scripted, test_transport::FakeTransport};
    use gremlins::{events::CorrId, log_record::LogRecord};
    use std::sync::Arc;

    // Unique state, no process-global environment mutation or child test binary.
    let root = gremlins::config::state_root();
    std::fs::create_dir_all(&root).unwrap();
    let dir = tempfile::Builder::new()
        .prefix("gr-replay-failure-")
        .tempdir_in(&root)
        .unwrap();
    let run = dir.path().file_name().unwrap().to_str().unwrap();
    let state = root.join(format!("{run}-0001"));
    std::fs::create_dir(&state).unwrap();
    std::fs::write(
        state.join("state.json"),
        json!({"id":run,"exit_code":null}).to_string(),
    )
    .unwrap();
    let record = |seq| json!({"seq":seq,"ts":seq,"corr_id":format!("r:{run}"),"event":{"type":"log_line","level":"info","line":"collected"}});
    let history = vec![record(1), record(2)];
    let decode = |value: &serde_json::Value| LogRecord::from_value(value).unwrap();
    let (events, mut receiver) = mpsc::channel(4);
    let (opens, mut openings) = mpsc::unbounded_channel();
    let transport = Arc::new(FakeTransport {
        session_id: "owner",
        requests: mpsc::unbounded_channel().0,
        opens,
        operations: mpsc::unbounded_channel().0,
        closed: false.into(),
        before_write: None.into(),
        write_entered: tokio::sync::Notify::new(),
    });
    let replay = super::run(
        (7, json!("replay")),
        CorrId::new().with_run(run),
        10,
        transport,
        events,
        false,
    );
    let replay = with_scripted(
        vec![decode(&history[0])],
        vec![
            Ok((vec![decode(&history[1])], false)),
            Err("injected read failure".into()),
        ],
        replay,
    );
    let wire = async {
        let opening = openings.recv().await.unwrap();
        let (sender, rx) = mpsc::channel(4);
        let task = tokio::spawn(std::future::pending());
        opening.reply.send(Ok((rx, task))).unwrap();
        // Keep the live wire open until production replay reports completion.
        let _sender = sender;
        assert!(matches!(
            receiver.recv().await,
            Some(SessionEvent::SubscriptionOpened {
                id: 7,
                result: Ok(()),
                ..
            })
        ));
        assert!(matches!(receiver.recv().await,
            Some(SessionEvent::Subscription { id: 7, frames }) if frames == history));
        assert!(matches!(receiver.recv().await,
            Some(SessionEvent::Subscription { id: 7, frames })
            if frames == vec![json!({"type":"error","message":"injected read failure"})]));
        assert!(matches!(
            receiver.recv().await,
            Some(SessionEvent::SubscriptionCompleted { id: 7 })
        ));
        assert!(receiver.recv().await.is_none());
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(replay, wire);
    })
    .await
    .expect("timed out waiting for production replay failure");
    std::fs::remove_dir_all(state).unwrap();
}
