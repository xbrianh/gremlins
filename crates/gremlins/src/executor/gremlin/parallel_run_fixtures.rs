//! Persisted parallel facts and damage policy, selected and verified by Gremlin.
mod rewind;

use super::Gremlin;
use crate::executor::state::{self, contracts::CheckpointWrite};
use serde_json::{Map, Value};

fn disk_location(id: &str) -> state::FamilyLocation {
    super::discovery::disk_winner(id, state::fixture_family_observations(id))
        .expect("select persisted fixture attempt")
}

fn record(id: &str) -> Map<String, Value> {
    let record = disk_location(id).read_parallel_checkpoint();
    assert_eq!(record.get("id").and_then(Value::as_str), Some(id));
    record
}

pub(in crate::executor) fn remove_checkpoint(id: &str) {
    record(id);
    disk_location(id).remove_parallel_checkpoint();
}

pub(in crate::executor) fn write_invalid_checkpoint_json(id: &str) {
    record(id);
    disk_location(id).write_invalid_parallel_checkpoint_json();
}

pub(in crate::executor) fn remove_cursor(id: &str) {
    let mut record = record(id);
    assert!(record.remove("cursor").is_some(), "saved child cursor");
    disk_location(id)
        .write_parallel_checkpoint(&record)
        .expect("write parallel checkpoint without cursor");
}

pub(in crate::executor) fn set_invalid_cursor_type(id: &str) {
    let mut record = record(id);
    let cursor = record
        .get_mut("cursor")
        .and_then(Value::as_object_mut)
        .expect("saved child cursor object");
    let stage_type = cursor.get_mut("type").expect("saved child cursor type");
    *stage_type = Value::String("invalid-stage-type".into());
    disk_location(id)
        .write_parallel_checkpoint(&record)
        .expect("write parallel checkpoint with invalid cursor type");
}

pub(in crate::executor) fn remove_parallel_loop_iter(id: &str) {
    let mut record = record(id);
    assert!(
        record.remove("parallel_loop_iter").is_some(),
        "saved parallel loop iteration"
    );
    disk_location(id)
        .write_parallel_checkpoint(&record)
        .expect("write parallel checkpoint without loop iteration");
}

pub(in crate::executor) fn set_numeric_parallel_loop_iter(id: &str) {
    let mut record = record(id);
    let iteration = record
        .get_mut("parallel_loop_iter")
        .expect("saved parallel loop iteration");
    *iteration = Value::from(42);
    disk_location(id)
        .write_parallel_checkpoint(&record)
        .expect("write parallel checkpoint with numeric loop iteration");
}

pub(in crate::executor) fn write_invalid_definition_archive_json(id: &str) {
    let revision = committed_revision(id);
    disk_location(id).write_invalid_parallel_definition_archive_json(&revision.0);
}

fn saved_cursor(record: &Map<String, Value>) -> Option<&Value> {
    record.get("cursor").filter(|cursor| !cursor.is_null())
}

pub(in crate::executor) fn outer_done_published(id: &str) -> bool {
    let record = record(id);
    saved_cursor(&record)
        .is_some_and(|cursor| cursor["child"]["child"]["branches"]["done"]["done"] == true)
}

pub(in crate::executor) fn inner_done_published(id: &str) -> bool {
    let record = record(id);
    saved_cursor(&record)
        .is_some_and(|cursor| cursor["child"]["branches"]["inner_done"]["done"] == true)
}

pub(in crate::executor) struct StoppedParallelFrame(Value);

pub(in crate::executor) fn stopped_parallel_frame(id: &str) -> StoppedParallelFrame {
    let record = record(id);
    StoppedParallelFrame(saved_cursor(&record).expect("saved parent cursor").clone())
}

impl StoppedParallelFrame {
    pub(in crate::executor) fn assert_round_children(
        &self,
        iteration: u64,
        slow_id: &str,
        done_id: &str,
    ) -> String {
        assert_eq!(self.0["child"]["iteration"], iteration);
        let branches = &self.0["child"]["child"]["branches"];
        assert_eq!(branches["slow"]["cursor_run_id"], slow_id);
        assert_eq!(branches["done"]["cursor_run_id"], done_id);
        branches["slow"]["cursor_run_id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    pub(in crate::executor) fn assert_queued_unadmitted(&self) {
        let queued = &self.0["child"]["child"]["branches"]["queued"];
        assert_eq!(queued["done"], false);
        assert!(queued
            .as_object()
            .expect("queued branch record")
            .get("cursor_run_id")
            .is_none());
    }
}

pub(in crate::executor) fn assert_saved_child_index(id: &str, expected: u64) {
    let record = record(id);
    let cursor = saved_cursor(&record).expect("saved child cursor");
    assert_eq!(cursor["child_index"], expected);
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::executor) struct CommittedRevision(String);

pub(in crate::executor) fn committed_revision(id: &str) -> CommittedRevision {
    let record = record(id);
    let revision = record
        .get("definition_revision")
        .and_then(Value::as_str)
        .filter(|revision| !revision.is_empty())
        .expect("nonempty committed definition revision");
    CommittedRevision(revision.to_owned())
}

pub(in crate::executor) fn assert_saved_loop(id: &str, expected: &str) {
    let record = record(id);
    assert_eq!(
        record.get("parallel_loop_iter").and_then(Value::as_str),
        Some(expected)
    );
}

pub(in crate::executor) fn assert_saved_cursor_presence(id: &str, expected: bool) {
    let record = record(id);
    assert_eq!(saved_cursor(&record).is_some(), expected);
}

pub(in crate::executor) fn assert_terminal_cursor(id: &str) {
    let record = record(id);
    let cursor = saved_cursor(&record).expect("saved terminal child cursor");
    assert_eq!(cursor["done"], true);
}

impl Gremlin {
    pub(in crate::executor) fn assert_stopped_parallel_cursor(&self, frame: &StoppedParallelFrame) {
        let record = self
            .state
            .read_checkpoint()
            .expect("read supplied worker checkpoint")
            .decode_object()
            .expect("decode supplied worker checkpoint");
        assert_eq!(saved_cursor(&record), Some(&frame.0));
    }

    pub(in crate::executor) fn arrange_parallel_new_attempt(&self) {
        let store = self.state.as_ref();
        let snapshot = store
            .read_checkpoint()
            .expect("read parallel fixture checkpoint");
        let mut candidate = snapshot
            .decode_object()
            .expect("decode parallel fixture checkpoint");
        assert_eq!(
            candidate.get("id").and_then(Value::as_str),
            Some(self.id().as_str())
        );
        candidate.insert("attempt".into(), serde_json::json!("entirely-new-attempt"));
        let bytes = serde_json::to_vec(&candidate).unwrap();
        assert_eq!(
            store
                .replace_checkpoint(snapshot.version(), &bytes)
                .unwrap(),
            CheckpointWrite::Applied
        );
    }

    pub(in crate::executor) fn assert_parallel_cursor_while_leaf_active(
        &self,
    ) -> impl FnOnce() + Send + 'static {
        let store = self.state.clone();
        move || {
            let cursor = &super::history::materialize(store.as_ref())["cursor"];
            let branches = &cursor["branches"];
            assert_eq!(branches["fast"]["done"], true);
            let branch = &branches["slow"];
            assert_eq!(branch["name"], "slow");
            assert_eq!(branch["type"], "branch");
            assert_eq!(branch["done"], false);
            let fork = super::GremlinView::from(branch["cursor_run_id"].as_str().unwrap()).unwrap();
            let cursor = fork.saved_cursor();
            assert_eq!(cursor["name"], "slow");
            assert_eq!(cursor["child"]["name"], "nested");
            let leaf = &cursor["child"]["child"];
            assert_eq!(leaf["name"], "actual-leaf");
            assert_eq!(leaf["type"], "exec");
            assert_eq!(leaf["done"], false);
        }
    }
}
