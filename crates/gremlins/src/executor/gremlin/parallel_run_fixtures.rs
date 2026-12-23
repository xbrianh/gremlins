mod rewind;

use super::Gremlin;
use crate::executor::state::contracts::CheckpointWrite;
use serde_json::Value;

impl Gremlin {
    pub(in crate::executor) fn assert_stopped_parallel_cursor(
        &self,
        frame: &crate::executor::state::StoppedParallelFrame,
    ) {
        frame.assert_worker_cursor(self.state.as_ref());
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
