//! Named run-loop fixture arrangements; backing storage stays with its owner.

use super::{Gremlin, ACTIVE_INVOCATIONS};
use crate::artifacts::uri::Uri;
use crate::executor::state::contracts::CheckpointWrite;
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
        let store = self.state.as_ref();
        let snapshot = store.read_checkpoint().expect("read fixture checkpoint");
        let mut candidate = snapshot.decode_object().expect("decode fixture checkpoint");
        assert_eq!(
            candidate.get("id").and_then(Value::as_str),
            Some(self.id().as_str())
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
        let store = self.state.as_ref();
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

    pub(in crate::executor) fn arrange_feedback_resume_paths(&self) {
        self.edit_fixture_checkpoint(
            &[
                ("project_root", serde_json::json!(self.project_root)),
                ("definition_path", serde_json::json!(self.definition_path)),
            ],
            &[],
        );
    }

    pub(in crate::executor) fn arrange_parallel_retry_project_root(&self) {
        self.edit_fixture_checkpoint(
            &[("project_root", serde_json::json!(self.project_root))],
            &[],
        );
    }

    pub(in crate::executor) fn arrange_parallel_retry_running(&self) {
        self.edit_fixture_checkpoint(&[("status", Value::from("running"))], &["exit_code"]);
    }

    pub(in crate::executor) fn arrange_parallel_retry_fresh_attempt(&self) {
        self.edit_fixture_checkpoint(&[("attempt", serde_json::json!(""))], &[]);
    }

    pub(in crate::executor) async fn arrange_cancelled_checkpoint_writer(
        &self,
    ) -> (
        std::sync::mpsc::Sender<()>,
        std::sync::Arc<std::sync::atomic::AtomicU8>,
    ) {
        use std::sync::atomic::{AtomicU8, Ordering};
        use std::sync::Arc;
        let writer = self
            .state
            .as_ref()
            .reserve_checkpoint_writer()
            .await
            .unwrap();
        let probe = Arc::new(AtomicU8::new(0));
        let job_probe = probe.clone();
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let mut write = Box::pin(writer.submit(move |_, _| {
            job_probe.store(1, Ordering::SeqCst);
            let _ = entered.send(());
            wait.recv().unwrap();
            job_probe.store(2, Ordering::SeqCst);
            Ok(())
        }));
        assert!(futures::poll!(write.as_mut()).is_pending());
        started.await.unwrap();
        drop(write);
        (release, probe)
    }

    pub(in crate::executor) fn initialize_run_definition(&self) {
        super::publication::initialize(self.state.as_ref(), &self.definition.serialize().unwrap())
            .unwrap();
    }
}
