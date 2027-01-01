use std::path::Path;

use serde_json::{json, Value};

use super::Gremlin;
use crate::executor::gremlin::Attempt;
use crate::executor::RunError;

impl Gremlin {
    pub(in crate::executor) async fn commit_fixture_entry(
        id: &str,
        cursor: Value,
    ) -> Result<(), RunError> {
        let store = super::discovery::required(id).await?;
        super::commit_entry(store.as_ref(), &[], cursor).await?;
        Ok(())
    }

    async fn arrange_supervisor_checkpoint(&self, values: &[(&str, Value)]) {
        self.edit_fixture_checkpoint(values, &[]).await;
    }

    pub(in crate::executor) async fn arrange_pipeline_input_owner(&self) {
        self.arrange_supervisor_checkpoint(&[("kind", json!("pipeline"))])
            .await;
    }

    pub(in crate::executor) async fn arrange_done_query(&self) {
        self.arrange_supervisor_checkpoint(&[("status", json!("done")), ("exit_code", json!(0))])
            .await;
    }

    pub(in crate::executor) async fn arrange_reaped_query(&self, pid: u32) {
        self.arrange_supervisor_checkpoint(&[("status", json!("running")), ("pid", json!(pid))])
            .await;
    }

    pub(in crate::executor) async fn arrange_running_resume(&self) {
        self.arrange_supervisor_checkpoint(&[("status", json!("running"))])
            .await;
    }

    pub(in crate::executor) async fn arrange_saved_warn(&self) {
        self.arrange_supervisor_checkpoint(&[("log_level", json!("warn"))])
            .await;
    }

    pub(in crate::executor) async fn arrange_serialized_removal(
        id: &str,
        project_root: &Path,
        workspace: &Path,
        marker: &Path,
    ) -> Attempt {
        super::check_gremlin_id(id).unwrap();
        let initial = json!({
            "id": id,
            "status": "stopped",
            "project_root": project_root,
            "workdir": workspace
        });
        let state = crate::executor::gremlin::namespace()
            .create(
                &format!("{id}-0001"),
                initial.as_object().unwrap(),
                &crate::executor::gremlin::checkpoint_summary(initial.as_object().unwrap()),
                &[],
            )
            .await
            .unwrap();
        let pin = Attempt::select(id).await;
        pin.assert_worker_backing(state.as_ref()).await;
        let definition = json!({
            "default_model": "unavailable/cleanup-needs-no-client",
            "stages": [],
            "land": {"clean_cmds": [format!(
                "test -d '{}' && touch '{}'",
                workspace.display(),
                marker.display()
            )]}
        });
        super::snapshot::save(state.as_ref(), &serde_json::to_vec(&definition).unwrap())
            .await
            .unwrap();
        pin
    }
}
