//! Named run-loop fixture arrangements; backing storage stays with its owner.

use super::Gremlin;
use crate::artifacts::uri::Uri;
use crate::executor::state::contracts::{CheckpointWrite, ACTIVE_INVOCATIONS};
use serde_json::Value;

impl Gremlin {
    pub(in crate::executor) fn arrange_run_model_cursor_with_differing_leaf(&self) {
        self.enter_cursor(
            &[],
            serde_json::json!({
                "name": "pipeline", "type": "sequence", "done": false,
                "child": {"name": "review", "type": "agent", "done": false}
            }),
        )
        .unwrap();
    }

    pub(in crate::executor) fn arrange_run_parent(&self, parent_id: &str) {
        let store = self.state.store_ref();
        let snapshot = store.read_checkpoint().expect("read fixture checkpoint");
        let mut candidate = snapshot.decode_object().expect("decode fixture checkpoint");
        assert_eq!(
            candidate.get("id").and_then(Value::as_str),
            Some(self.id.as_str())
        );
        candidate.insert("parent_id".into(), Value::from(parent_id));
        let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(snapshot.version(), &bytes)
                .expect("replace fixture checkpoint"),
            CheckpointWrite::Applied,
        );
    }

    pub(in crate::executor) fn arrange_run_stale_active_invocation(&self) {
        let store = self.state.store_ref();
        let snapshot = store.read_checkpoint().expect("read fixture checkpoint");
        let mut candidate = snapshot.decode_object().expect("decode fixture checkpoint");
        candidate.insert(
            ACTIVE_INVOCATIONS.into(),
            serde_json::json!({"stale-execution": {
                "stage": "interrupted-stage", "stage_type": "exec"
            }}),
        );
        let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(snapshot.version(), &bytes)
                .expect("replace fixture checkpoint"),
            CheckpointWrite::Applied,
        );
    }

    pub(in crate::executor) async fn seed_run_failing_agent_guard_artifact(&self) {
        self.state
            .store_ref()
            .write_bound_bytes(&Uri::parse("artifact://done.md").unwrap(), b"done")
            .await
            .unwrap();
    }

    pub(in crate::executor) async fn seed_run_done_artifact(&self) {
        self.state
            .store_ref()
            .write_bound_bytes(&Uri::parse("artifact://done").unwrap(), b"yes")
            .await
            .unwrap();
    }
}
