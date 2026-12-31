//! Gremlin-owned saved log-policy scenarios on a run's selected attempt.

use super::Attempt;
use serde_json::{json, Map, Value};

async fn record(id: &str) -> (Attempt, Map<String, Value>) {
    let attempt = Attempt::select(id).await;
    let data = attempt.strict_checkpoint_object().await;
    (attempt, data)
}

pub(in crate::executor) async fn assert_saved_log_level(id: &str, expected: Option<&str>) {
    let (_, data) = record(id).await;
    assert_eq!(
        data.get("log_level"),
        expected.map(|level| json!(level)).as_ref()
    );
}

pub(in crate::executor) async fn seed_stopped_process(id: &str, pid: u32, started_at: &str) {
    let (attempt, mut data) = record(id).await;
    assert_eq!(data.get("status"), Some(&json!("stopped")));
    data.insert("pid".into(), json!(pid));
    data.insert("started_at".into(), json!(started_at));
    data.insert("pid_recorded_at".into(), json!(started_at));
    attempt.write_checkpoint_object(&data).await;
}

pub(in crate::executor) async fn copy_stopped_attempt_to_child(id: &str, child: &str) {
    let (attempt, mut data) = record(id).await;
    assert_eq!(data.get("status"), Some(&json!("stopped")));
    data.insert("id".into(), json!(child));
    attempt.copy_to_run(child, &data);
}
