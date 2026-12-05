use super::{Replay, SessionEvent};
use serde_json::json;
use std::collections::VecDeque;
use tokio::sync::mpsc;

#[tokio::test]
async fn controls_bypass_pending_snapshot_work() {
    let (events, mut receiver) = mpsc::channel(1);
    let (wire, rx) = mpsc::channel(4);
    let notice = json!({"type":"lagged", "message":"during snapshot"});
    wire.send(notice.clone()).await.unwrap();
    let mut output = Replay {
        id: 7,
        events: &events,
        rx,
        held: VecDeque::new(),
        ended: false,
    };
    let work = async {
        tokio::task::yield_now().await;
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    };
    output.during(work).await;
    assert!(
        matches!(receiver.recv().await, Some(SessionEvent::Subscription { id: 7, frame }) if frame == notice)
    );
}
