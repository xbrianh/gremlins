//! Focused arrangements for dispatch, scratchpad and invocation scenarios.

use super::super::{projection, strict_checkpoint, Gremlin};
use crate::definition::StageSpec;
use crate::executor::state::Uri;
use serde_json::json;

impl Gremlin {
    pub(in crate::executor) async fn arrange_unfinished_agent_cursor(&self, name: &str) {
        self.edit_fixture_checkpoint(
            &[(
                "cursor",
                json!({"name": name, "type": "agent", "done": false}),
            )],
            &[],
        )
        .await;
    }

    pub(in crate::executor) async fn arrange_guard_pipeline_cursor(&self) {
        self.edit_fixture_checkpoint(
            &[(
                "cursor",
                json!({"name": "pipeline", "type": "sequence", "done": false}),
            )],
            &[],
        )
        .await;
    }

    pub(in crate::executor) async fn assert_guard_pipeline_stage(&self) {
        assert_eq!(
            projection::root_stage(&strict_checkpoint(self.state.as_ref()).await.unwrap()),
            Some("pipeline"),
        );
    }

    pub(in crate::executor) async fn arrange_invocation_ready(&self) {
        crate::executor::gremlin::publish_bytes(
            self.state.as_ref(),
            &Uri::parse("artifact://ready").unwrap(),
            b"ready",
        )
        .await
        .unwrap();
    }

    pub(in crate::executor) async fn arrange_duplicate_publication_original(&self) {
        crate::executor::gremlin::publish_bytes(
            self.state.as_ref(),
            &Uri::parse("artifact://two.txt").unwrap(),
            b"original",
        )
        .await
        .unwrap();
    }

    pub(in crate::executor) async fn arrange_present_dispatch_guard(&self) {
        crate::executor::gremlin::publish_bytes(
            self.state.as_ref(),
            &Uri::parse("artifact://guard.txt").unwrap(),
            b"present",
        )
        .await
        .unwrap();
    }

    pub(in crate::executor) async fn arrange_provided_required_input(&self) {
        crate::executor::gremlin::publish_bytes(
            self.state.as_ref(),
            &Uri::parse("artifact://required.txt").unwrap(),
            b"provided",
        )
        .await
        .unwrap();
    }

    pub(in crate::executor) async fn arrange_guarded_parallel_branch_rewind(
        &self,
        stages: &[StageSpec],
    ) {
        let state = json!({"cursor":{"name":"group", "type":"parallel", "done":false,
            "branches":{}}, "progress_history_complete":true, "progress_history":[]});
        let fresh = crate::executor::rewind::plan(
            &crate::executor::gremlin::ArtifactReader::new(self.state.as_ref()),
            stages,
            state.as_object().unwrap(),
            "group",
        )
        .await
        .unwrap();
        assert_ne!(fresh.cursor["admitted"], true);
        let rewind = crate::executor::rewind::plan(
            &crate::executor::gremlin::ArtifactReader::new(self.state.as_ref()),
            stages,
            state.as_object().unwrap(),
            "group.target",
        )
        .await
        .unwrap();
        assert_eq!(rewind.cursor["admitted"], true);
        self.enter_cursor(&[], rewind.cursor).await.unwrap();
    }
}
