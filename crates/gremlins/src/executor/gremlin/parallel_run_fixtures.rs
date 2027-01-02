//! Persisted parallel facts and damage policy, selected and verified by Gremlin.
mod rewind;

use super::{Attempt, Gremlin};
use gremlins_state::contracts::CheckpointWrite;
use serde_json::{Map, Value};

async fn record(id: &str) -> Map<String, Value> {
    Attempt::select(id).await.strict_checkpoint_object().await
}

pub(in crate::executor) async fn write_invalid_checkpoint_json(id: &str) {
    record(id).await;
    Attempt::select(id)
        .await
        .overwrite_checkpoint(Some(b"not json"));
}

impl Gremlin {
    pub(in crate::executor) async fn arrange_parallel_new_attempt(&self) {
        let store = self.state.as_ref();
        let snapshot = store
            .read_checkpoint()
            .await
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
                .replace_checkpoint(
                    snapshot.version().clone(),
                    bytes.to_vec(),
                    &crate::executor::gremlin::checkpoint_summary(&candidate)
                )
                .await
                .unwrap(),
            CheckpointWrite::Applied
        );
    }
}
