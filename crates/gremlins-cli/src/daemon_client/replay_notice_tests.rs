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

#[test]
fn catchup_failure_flushes_history() {
    if std::env::var_os("GREMLINS_REPLAY_FAILURE_CHILD").is_none() {
        let root = tempfile::tempdir().unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "daemon_client::replay::notice_tests::catchup_failure_flushes_history",
                "--nocapture",
            ])
            .env("GREMLINS_REPLAY_FAILURE_CHILD", "1")
            .env("GREMLINS_SANDBOX_ROOT", root.path())
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        return;
    }
    let dir = gremlins::config::state_root().join("gr-replay-failure-0001");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("state.json"),
        r#"{"id":"gr-replay-failure","exit_code":null}"#,
    )
    .unwrap();
    let gremlin = gremlins::executor::gremlin::Gremlin::from("gr-replay-failure").unwrap();
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(failure(gremlin, dir.join("log")));
}

async fn failure(gremlin: gremlins::executor::gremlin::Gremlin, log: std::path::PathBuf) {
    use super::Reader;
    use gremlins::events::CorrId;
    let corr = CorrId::new().with_run(gremlin.id.as_str());
    let (mut reader, tail) = Reader::open(
        gremlins::executor::gremlin::Gremlin::from(gremlin.id.as_str()).unwrap(),
        corr,
        10,
    )
    .await
    .unwrap();
    assert!(tail.is_empty());
    // The absent log can become unreadable after the snapshot succeeds.
    std::fs::create_dir(log).unwrap();
    let (events, mut receiver) = mpsc::channel(4);
    let (wire, rx) = mpsc::channel(4);
    let record = |seq| json!({"seq":seq,"ts":seq,"corr_id":format!("r:{}", gremlin.id),"event":{"type":"log_line","level":"info","line":"collected"}});
    let history = vec![record(1), record(2)];
    let boundary = record(3);
    wire.send(boundary).await.unwrap();
    let mut output = Replay::new(7, &events, rx);
    output.history = history.clone();
    let error = output.forward(&mut reader, &gremlin).await.unwrap_err();
    assert!(!error.is_empty());
    output.error(error.clone()).await;
    assert!(matches!(receiver.recv().await,
        Some(SessionEvent::Subscription { id: 7, frames }) if frames == history));
    assert!(matches!(receiver.recv().await,
        Some(SessionEvent::Subscription { id: 7, frames })
        if frames == vec![json!({"type":"error", "message":error})]));
    assert!(
        receiver.try_recv().is_err(),
        "boundary must not pass through a failed catchup"
    );
}
