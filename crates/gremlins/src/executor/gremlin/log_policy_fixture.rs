//! Gremlin-owned saved log-policy scenarios on one selected disk attempt.

use crate::executor::state::LogDirectory;
use serde_json::{json, Map, Value};

pub(in crate::executor) use crate::executor::state::{FailedLaunchObservation, LevelWriteFault};

fn record(id: &str) -> (LogDirectory, Map<String, Value>) {
    let directory = LogDirectory::selected(super::discovery::fixture_attempt_location(id));
    let bytes = directory.read().expect("read log-policy record");
    let data: Map<String, Value> =
        serde_json::from_slice(&bytes).expect("decode log-policy record");
    assert_eq!(data.get("id"), Some(&json!(id)));
    (directory, data)
}

pub(in crate::executor) fn assert_saved_log_level(id: &str, expected: Option<&str>) {
    let (_, data) = record(id);
    assert_eq!(
        data.get("log_level"),
        expected.map(|level| json!(level)).as_ref()
    );
}

pub(in crate::executor) fn seed_stopped_process(id: &str, pid: u32, started_at: &str) {
    let (directory, mut data) = record(id);
    assert_eq!(data.get("status"), Some(&json!("stopped")));
    data.insert("pid".into(), json!(pid));
    data.insert("started_at".into(), json!(started_at));
    data.insert("pid_recorded_at".into(), json!(started_at));
    directory.write(&data).expect("seed stopped process");
}

pub(in crate::executor) fn move_stopped_attempt_to_child(id: &str, child: &str) {
    let (directory, mut data) = record(id);
    assert_eq!(data.get("status"), Some(&json!("stopped")));
    let directory = directory.move_to_child(child);
    data.insert("id".into(), json!(child));
    data.insert("status".into(), json!("stopped"));
    directory.write(&data).expect("record child identity");
}

pub(in crate::executor) fn block_level_write(id: &str) -> LevelWriteFault {
    let (directory, _) = record(id);
    directory.block_level_write()
}

pub(in crate::executor) fn block_launch_options_write(id: &str) -> FailedLaunchObservation {
    let (directory, _) = record(id);
    directory.block_launch_options_write()
}
