use std::path::Path;

use serde_json::{json, Value};

use super::Gremlin;
use crate::executor::state::{
    contracts::{CheckpointWrite, FINISHED_MARKER},
    AttemptPin, StateData,
};

impl Gremlin {
    fn arrange_supervisor_checkpoint(&self, values: &[(&str, Value)]) {
        let store = self.state.store_ref();
        let checkpoint = store.read_checkpoint().expect("read fixture checkpoint");
        let mut candidate = checkpoint
            .decode_object()
            .expect("decode fixture checkpoint");
        assert_eq!(candidate["id"].as_str(), Some(self.id.as_str()));
        for (key, value) in values {
            candidate.insert((*key).into(), value.clone());
        }
        let bytes = serde_json::to_vec(&candidate).expect("encode fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(checkpoint.version(), &bytes)
                .expect("replace fixture checkpoint"),
            CheckpointWrite::Applied
        );
    }

    pub(in crate::executor) fn arrange_pipeline_input_owner(&self) {
        self.arrange_supervisor_checkpoint(&[("kind", json!("pipeline"))]);
    }

    pub(in crate::executor) fn arrange_succeeded_query(&self) {
        self.arrange_supervisor_checkpoint(&[
            ("status", json!("succeeded")),
            ("exit_code", json!(0)),
        ]);
    }

    pub(in crate::executor) fn arrange_reaped_query(&self, pid: u32) {
        self.arrange_supervisor_checkpoint(&[("status", json!("running")), ("pid", json!(pid))]);
    }

    pub(in crate::executor) fn arrange_running_resume(&self) {
        self.arrange_supervisor_checkpoint(&[("status", json!("running"))]);
    }

    pub(in crate::executor) fn arrange_saved_warn(&self) {
        self.arrange_supervisor_checkpoint(&[("log_level", json!("warn"))]);
    }

    pub(in crate::executor) fn arrange_terminal_snapshot(&self) {
        self.arrange_supervisor_checkpoint(&[
            ("status", json!("done")),
            ("attempt", json!(1)),
            ("stage", json!("old")),
            ("metadata", json!({"keep": true})),
        ]);
    }

    pub(in crate::executor) fn install_snapshot_terminal_sentinel(&self) {
        self.remove_snapshot_terminal_sentinel();
        assert!(self
            .state
            .store_ref()
            .publish_blob_if_absent(FINISHED_MARKER, b"terminal sentinel")
            .expect("install terminal sentinel"));
    }

    pub(in crate::executor) fn assert_snapshot_terminal_sentinel(&self) {
        assert_eq!(
            self.state
                .store_ref()
                .read_blob(FINISHED_MARKER)
                .expect("read terminal sentinel"),
            b"terminal sentinel"
        );
    }

    pub(in crate::executor) fn remove_snapshot_terminal_sentinel(&self) {
        self.state
            .store_ref()
            .delete_blob(FINISHED_MARKER)
            .expect("delete terminal sentinel");
    }

    pub(in crate::executor) fn arrange_reserved_chat_id(id: &str) -> AttemptPin {
        let initial = json!({"id": id, "kind": "chat"});
        let state = StateData::new(id, initial.as_object().unwrap(), false).unwrap();
        let pin = AttemptPin::select(id);
        pin.assert_worker_backing(&state);
        pin
    }

    pub(in crate::executor) fn arrange_serialized_removal(
        id: &str,
        workspace: &Path,
        marker: &Path,
    ) -> AttemptPin {
        let initial = json!({"id": id, "status": "stopped", "workdir": workspace});
        let state = StateData::new(id, initial.as_object().unwrap(), false).unwrap();
        let pin = AttemptPin::select(id);
        pin.assert_worker_backing(&state);
        let definition = json!({
            "default_model": "unavailable/cleanup-needs-no-client",
            "stages": [],
            "land": {"clean_cmds": [pin.cleanup_command(workspace, marker)]}
        });
        super::publication::initialize(
            state.store_ref(),
            &serde_json::to_vec(&definition).unwrap(),
        )
        .unwrap();
        pin
    }
}
