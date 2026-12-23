use std::path::Path;

use serde_json::{json, Value};

use super::Gremlin;
use crate::executor::state::{self, contracts::FINISHED_MARKER, AttemptPin};

impl Gremlin {
    pub(in crate::executor) fn commit_fixture_entry(
        id: &str,
        cursor: Value,
    ) -> Result<(), state::contracts::StateError> {
        let store = super::discovery::required(id)?;
        super::commit_entry(store.as_ref(), &[], cursor)
    }

    fn arrange_supervisor_checkpoint(&self, values: &[(&str, Value)]) {
        self.edit_fixture_checkpoint(values, &[]);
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
            .as_ref()
            .publish_blob_if_absent(FINISHED_MARKER, b"terminal sentinel")
            .expect("install terminal sentinel"));
    }

    pub(in crate::executor) fn assert_snapshot_terminal_sentinel(&self) {
        assert_eq!(
            self.state
                .as_ref()
                .read_blob(FINISHED_MARKER)
                .expect("read terminal sentinel"),
            b"terminal sentinel"
        );
    }

    pub(in crate::executor) fn remove_snapshot_terminal_sentinel(&self) {
        self.state
            .as_ref()
            .delete_blob(FINISHED_MARKER)
            .expect("delete terminal sentinel");
    }

    pub(in crate::executor) fn arrange_reserved_chat_id(id: &str) -> AttemptPin {
        let initial = json!({"id": id, "kind": "chat"});
        let state = state::create(id, initial.as_object().unwrap(), false).unwrap();
        let pin = AttemptPin::select(id);
        pin.assert_worker_backing(state.as_ref());
        pin
    }

    pub(in crate::executor) fn arrange_serialized_removal(
        id: &str,
        workspace: &Path,
        marker: &Path,
    ) -> AttemptPin {
        let initial = json!({"id": id, "status": "stopped", "workdir": workspace});
        let state = state::create(id, initial.as_object().unwrap(), false).unwrap();
        let pin = AttemptPin::select(id);
        pin.assert_worker_backing(state.as_ref());
        let definition = json!({
            "default_model": "unavailable/cleanup-needs-no-client",
            "stages": [],
            "land": {"clean_cmds": [pin.cleanup_command(workspace, marker)]}
        });
        super::publication::initialize(state.as_ref(), &serde_json::to_vec(&definition).unwrap())
            .unwrap();
        pin
    }
}
