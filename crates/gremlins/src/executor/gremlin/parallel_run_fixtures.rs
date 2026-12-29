//! Persisted parallel facts and damage policy, selected and verified by Gremlin.
mod rewind;

use super::{Attempt, Gremlin};
use crate::executor::state::contracts::CheckpointWrite;
use serde_json::{Map, Value};

fn record(id: &str) -> Map<String, Value> {
    Attempt::select(id).strict_checkpoint_object()
}

pub(in crate::executor) fn write_invalid_checkpoint_json(id: &str) {
    record(id);
    Attempt::select(id).overwrite_checkpoint(Some(b"not json"));
}

impl Gremlin {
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
}
