//! Named run-loop fixture arrangements; backing storage stays with its owner.

use super::{Gremlin, ACTIVE_INVOCATIONS};
use gremlins_state::contracts::CheckpointWrite;
use gremlins_state::Uri;
use serde_json::Value;

impl Gremlin {
    pub(in crate::executor) async fn arrange_run_parent(&self, parent_id: &str) {
        let store = self.state.as_ref();
        let snapshot = store
            .read_checkpoint()
            .await
            .expect("read fixture checkpoint");
        let mut candidate = snapshot.decode_object().expect("decode fixture checkpoint");
        assert_eq!(
            candidate.get("id").and_then(Value::as_str),
            Some(self.id().as_str())
        );
        candidate.insert("parent_id".into(), Value::from(parent_id));
        let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(
                    snapshot.version().clone(),
                    bytes.to_vec(),
                    &crate::executor::gremlin::checkpoint_summary(&candidate)
                )
                .await
                .expect("replace fixture checkpoint"),
            CheckpointWrite::Applied,
        );
    }

    pub(in crate::executor) async fn arrange_run_stale_active_invocation(&self) {
        let store = self.state.as_ref();
        let snapshot = store
            .read_checkpoint()
            .await
            .expect("read fixture checkpoint");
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
                .replace_checkpoint(
                    snapshot.version().clone(),
                    bytes.to_vec(),
                    &crate::executor::gremlin::checkpoint_summary(&candidate)
                )
                .await
                .expect("replace fixture checkpoint"),
            CheckpointWrite::Applied,
        );
    }

    pub(in crate::executor) async fn seed_run_failing_agent_guard_artifact(&self) {
        crate::executor::gremlin::publish_bytes(
            self.state.as_ref(),
            &Uri::parse("artifact://done.md").unwrap(),
            b"done",
        )
        .await
        .unwrap();
    }

    pub(in crate::executor) async fn seed_run_done_artifact(&self) {
        crate::executor::gremlin::publish_bytes(
            self.state.as_ref(),
            &Uri::parse("artifact://done").unwrap(),
            b"yes",
        )
        .await
        .unwrap();
    }

    pub(in crate::executor) async fn arrange_feedback_resume_paths(&self) {
        self.edit_fixture_checkpoint(
            &[
                ("project_root", serde_json::json!(self.project_root)),
                ("definition_path", serde_json::json!(self.definition_path)),
            ],
            &[],
        )
        .await;
    }

    pub(in crate::executor) async fn arrange_parallel_retry_project_root(&self) {
        self.edit_fixture_checkpoint(
            &[("project_root", serde_json::json!(self.project_root))],
            &[],
        )
        .await;
    }

    pub(in crate::executor) async fn arrange_parallel_retry_running(&self) {
        self.edit_fixture_checkpoint(&[("status", Value::from("running"))], &["exit_code"])
            .await;
    }

    pub(in crate::executor) async fn arrange_parallel_retry_fresh_attempt(&self) {
        self.edit_fixture_checkpoint(&[("attempt", serde_json::json!(""))], &[])
            .await;
    }

    /// Abandon a binding-namespace copy paused inside the store's writer group.
    pub(in crate::executor) async fn arrange_abandoned_storage_write(
        &self,
    ) -> gremlins_state::PreparationCopyBarrier {
        let child = format!("{}.drain", self.id());
        let key = super::discovery::first_key(&child);
        let barrier = arm_staging(&key, None);
        let mut write = Box::pin(super::prepare_binding_namespace(self.state.as_ref(), &key));
        tokio::select! {
            biased;
            _ = barrier.entered() => {},
            _ = &mut write => panic!("namespace copy finished before the barrier"),
        }
        drop(write);
        barrier
    }

    pub(super) fn fail_next_staging(&self) -> impl Drop {
        let barrier = arm_staging(
            &self.location.1,
            Some(Uri::parse("artifact://missing").unwrap()),
        );
        barrier.release();
        barrier
    }

    pub(in crate::executor) async fn initialize_run_definition(&self) {
        super::snapshot::save(self.state.as_ref(), &self.serialize_definition().unwrap())
            .await
            .unwrap();
    }
}

fn arm_staging(key: &str, missing: Option<Uri>) -> gremlins_state::PreparationCopyBarrier {
    gremlins_state::PreparationCopyBarrier::arm_staging(
        &gremlins_state::RawAttempt::new(crate::config::state_root(), key),
        missing,
    )
}
