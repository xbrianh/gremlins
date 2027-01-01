//! A run's persisted attempt, observed and arranged only through the storage seam.

use std::{fmt, fs, path::Path};

use serde_json::{json, Map, Value};

use super::{Gremlin, ACTIVE_INVOCATIONS};
use gremlins_state::contracts::{CheckpointWrite, StateStore};

use crate::executor::store_fixtures::terminal::{self, TerminalObservation};

const CONVERSATION: &str = "artifacts/turn.json";

/// One persisted attempt of a run, identified by its attempt key.
pub(in crate::executor) struct Attempt {
    id: String,
    key: String,
    store: Box<dyn StateStore + Send + Sync>,
}

impl PartialEq for Attempt {
    fn eq(&self, other: &Self) -> bool {
        (&self.id, &self.key) == (&other.id, &other.key)
    }
}

impl Eq for Attempt {}

impl fmt::Debug for Attempt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Attempt({})", self.key)
    }
}

/// Every blob of one or more attempts, compared by exact bytes.
#[derive(PartialEq, Eq)]
pub(in crate::executor) struct BlobImage(Vec<(String, Vec<u8>)>);

impl fmt::Debug for BlobImage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<_> = self.0.iter().map(|(name, _)| name).collect();
        write!(f, "BlobImage({names:?})")
    }
}

async fn blob_image(prefix: &str, store: &dyn StateStore) -> Vec<(String, Vec<u8>)> {
    let mut names = store.list_blobs("").await.expect("list attempt blobs");
    names.sort();
    let mut image = Vec::new();
    for name in names {
        let bytes = store.read_blob(&name).await.expect("read attempt blob");
        image.push((format!("{prefix}{name}"), bytes));
    }
    image
}

fn exec_log(stem: &str) -> String {
    assert_eq!(
        Path::new(stem).file_name(),
        Some(std::ffi::OsStr::new(stem)),
        "exec log stem must be one filename component"
    );
    format!("command_logs/exec-{stem}.log")
}

pub(in crate::executor) struct RejectionFixture<'a> {
    pin: &'a Attempt,
    original: Map<String, Value>,
}

impl RejectionFixture<'_> {
    pub(in crate::executor) async fn missing_cursor(&self) {
        let mut record = self.original.clone();
        record.remove("cursor");
        self.pin.write_checkpoint_object(&record).await;
    }

    pub(in crate::executor) async fn malformed_cursor(&self) {
        let mut record = self.original.clone();
        record.insert("cursor".into(), json!({"malformed": true}));
        self.pin.write_checkpoint_object(&record).await;
    }

    pub(in crate::executor) async fn original_cursor(&self) {
        self.pin.write_checkpoint_object(&self.original).await;
    }
}

async fn project(attempt: &Attempt) -> Map<String, Value> {
    super::history::materialize(attempt.store.as_ref())
        .await
        .unwrap()
}

impl Attempt {
    /// The attempt the run currently selects.
    pub(in crate::executor) async fn select(id: &str) -> Self {
        let key = super::discovery::fixture_attempt_key(id).await;
        let attempt = Self {
            id: id.to_owned(),
            store: super::open_attempt(&key).await,
            key,
        };
        let record = attempt.strict_checkpoint_object().await;
        assert_eq!(record.get("id").and_then(Value::as_str), Some(id));
        attempt
    }

    pub(in crate::executor) async fn strict_checkpoint_object(&self) -> Map<String, Value> {
        self.store
            .read_checkpoint()
            .await
            .expect("read attempt checkpoint")
            .decode_object()
            .expect("attempt checkpoint is a JSON object")
    }

    pub(in crate::executor) async fn write_checkpoint_object(&self, record: &Map<String, Value>) {
        let snapshot = self
            .store
            .read_checkpoint()
            .await
            .expect("read attempt checkpoint");
        let bytes = serde_json::to_vec(record).expect("encode attempt checkpoint");
        assert_eq!(
            self.store
                .replace_checkpoint(
                    snapshot.version().clone(),
                    bytes.to_vec(),
                    &crate::executor::gremlin::checkpoint_summary(record)
                )
                .await
                .expect("replace attempt checkpoint"),
            CheckpointWrite::Applied
        );
    }

    async fn replace_blob(&self, name: &str, bytes: &[u8]) {
        self.store
            .delete_blob(name)
            .await
            .expect("delete attempt blob");
        assert!(self
            .store
            .publish_blob_if_absent(name, bytes.to_vec())
            .await
            .expect("publish attempt blob"));
    }

    pub(in crate::executor) fn overwrite_checkpoint(&self, bytes: Option<&[u8]>) {
        crate::executor::store_fixtures::overwrite_checkpoint(&self.key, bytes);
    }

    /// Persist run `child` as a copy of this attempt holding `checkpoint`.
    pub(in crate::executor) fn copy_to_run(&self, child: &str, checkpoint: &Map<String, Value>) {
        crate::executor::store_fixtures::copy_attempt(&self.key, child, checkpoint);
    }

    pub(in crate::executor) async fn assert_first_attempt(&self) {
        assert_eq!(
            super::discovery::attempt_keys(&crate::executor::gremlin::namespace(), &self.id)
                .await
                .expect("enumerate persisted fixture attempts")
                .first(),
            Some(&self.key)
        );
    }

    pub(in crate::executor) async fn assert_removed(self) {
        assert!(
            !super::discovery::attempt_keys(&crate::executor::gremlin::namespace(), &self.id)
                .await
                .expect("enumerate persisted fixture attempts")
                .contains(&self.key)
        );
    }

    pub(in crate::executor) async fn assert_worker_backing(&self, worker: &dyn StateStore) {
        let probe = format!(
            "attempt-probe-{}",
            crate::core::entropy::secure_token_hex(8).unwrap()
        );
        let payload = b"claimed attempt backing\n";
        assert!(self
            .store
            .publish_blob_if_absent(&probe, payload.to_vec())
            .await
            .unwrap());
        let read = worker.read_blob(&probe).await;
        self.store.delete_blob(&probe).await.unwrap();
        assert_eq!(read.expect("read worker backing probe"), payload);
    }

    pub(in crate::executor) async fn read_definition(&self) -> Vec<u8> {
        self.store
            .read_blob(super::snapshot::DEFINITION)
            .await
            .expect("read definition")
    }

    pub(in crate::executor) async fn tree_snapshot(&self) -> BlobImage {
        BlobImage(blob_image("", self.store.as_ref()).await)
    }

    /// Every attempt of the run, so a rejected request can be shown to add none.
    pub(in crate::executor) async fn root_snapshot(&self) -> BlobImage {
        let keys = super::discovery::attempt_keys(&crate::executor::gremlin::namespace(), &self.id)
            .await
            .expect("enumerate persisted fixture attempts");
        let mut image = Vec::new();
        for key in keys {
            let store = super::open_attempt(&key).await;
            image.extend(blob_image(&format!("{key}/"), store.as_ref()).await);
        }
        BlobImage(image)
    }

    pub(in crate::executor) async fn record_bytes(&self) -> Vec<u8> {
        self.store
            .read_checkpoint()
            .await
            .expect("read state record")
            .bytes()
            .to_vec()
    }

    pub(in crate::executor) async fn record_snapshot(&self) -> BlobImage {
        let snapshot = self
            .store
            .read_checkpoint()
            .await
            .expect("read state record");
        snapshot
            .decode_object()
            .expect("state record is a JSON object");
        BlobImage(vec![(String::new(), snapshot.bytes().to_vec())])
    }

    pub(in crate::executor) async fn write_conversation(&self, bytes: &[u8]) {
        self.replace_blob(CONVERSATION, bytes).await;
    }

    pub(in crate::executor) async fn assert_chat_bytes(&self, log: &[u8], conversation: &[u8]) {
        assert_eq!(
            self.store
                .as_ref()
                .read_stream(crate::executor::run_log::RUN_LOG, 0..u64::MAX)
                .await
                .unwrap()
                .bytes,
            log
        );
        assert_eq!(
            self.store.read_blob(CONVERSATION).await.unwrap(),
            conversation
        );
    }

    pub(in crate::executor) async fn edit_saved_script_helper(&self) {
        self.replace_blob("bin/lib/common.sh", b"VALUE='saved-edited'\n")
            .await;
    }

    pub(in crate::executor) async fn publish_final(&self) {
        assert!(self
            .store
            .publish_blob_if_absent("final", b"complete".to_vec())
            .await
            .expect("publish final blob"));
    }

    pub(in crate::executor) async fn assert_final(&self) {
        assert_eq!(self.store.read_blob("final").await.unwrap(), b"complete");
    }

    pub(in crate::executor) async fn assert_labels(&self, expected: &[&str]) {
        let actual = self.store.labels().await.expect("read key labels");
        assert_eq!(
            actual
                .iter()
                .map(|label| label.as_str())
                .collect::<Vec<_>>(),
            expected
        );
    }

    pub(in crate::executor) async fn has_finished_marker(&self) -> bool {
        self.store
            .as_ref()
            .labels()
            .await
            .expect("look up finished label")
            .contains(&super::finished_label())
    }

    pub(in crate::executor) async fn assert_closed_checkpoint(&self) {
        self.strict_checkpoint_object().await;
        assert!(self
            .store
            .as_ref()
            .labels()
            .await
            .expect("look up closed label")
            .contains(&super::closed_label()));
    }

    pub(in crate::executor) async fn exec_log_text(&self, stem: &str) -> String {
        String::from_utf8(
            self.store
                .read_blob(&exec_log(stem))
                .await
                .expect("read exec log"),
        )
        .expect("exec log is UTF-8")
    }

    pub(in crate::executor) async fn has_exec_log(&self, name: &str) -> bool {
        self.store
            .exists(&format!("command_logs/{name}"))
            .await
            .expect("look up exec log")
    }

    pub(in crate::executor) fn observe_terminal(&self) -> TerminalObservation {
        terminal::observe_terminal(&self.key, "finished")
    }

    pub(in crate::executor) fn gate_command_close(&self) -> TerminalObservation {
        terminal::gate_command_close(&self.key, "finished")
    }

    pub(in crate::executor) async fn assert_terminal(&self, status: &str, exit: i64) {
        let record = self.strict_checkpoint_object().await;
        assert_eq!(record.get("status").and_then(Value::as_str), Some(status));
        assert_eq!(record.get("exit_code").and_then(Value::as_i64), Some(exit));
        assert!(!record.contains_key(ACTIVE_INVOCATIONS));
    }

    pub(in crate::executor) async fn assert_recorded_project_root(&self, expected: &str) {
        let record = self.strict_checkpoint_object().await;
        assert_eq!(record.get("project_root"), Some(&json!(expected)));
    }

    pub(in crate::executor) async fn assert_recorded_running(&self) {
        let record = self.strict_checkpoint_object().await;
        assert_eq!(record.get("status"), Some(&json!("running")));
    }

    pub(in crate::executor) async fn assert_recorded_log_level(&self, expected: &str) {
        let record = self.strict_checkpoint_object().await;
        assert_eq!(record.get("log_level"), Some(&json!(expected)));
    }

    pub(in crate::executor) async fn assert_recorded_stopped(&self) {
        let record = self.strict_checkpoint_object().await;
        assert_eq!(record.get("status"), Some(&json!("stopped")));
    }

    pub(in crate::executor) async fn assert_nonempty_materialized_history(&self) {
        let tree = project(self).await;
        let history = tree
            .get("progress_history")
            .and_then(Value::as_array)
            .expect("materialized progress history is an array");
        assert!(
            !history.is_empty(),
            "materialized progress history is nonempty"
        );
    }

    pub(in crate::executor) async fn bind_rejected_log_level_assertion<'a>(
        &'a self,
    ) -> impl Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> + 'a
    {
        let baseline = project(self).await;
        move || {
            let baseline = baseline.clone();
            Box::pin(async move { assert_eq!(project(self).await, baseline) })
        }
    }

    pub(in crate::executor) async fn recorded_root_branch_child_id(&self) -> String {
        Value::Object(self.strict_checkpoint_object().await)
            .pointer("/cursor/branches/branch/cursor_run_id")
            .and_then(Value::as_str)
            .expect("recorded root branch child ID is a string")
            .to_owned()
    }

    pub(in crate::executor) async fn recorded_branch_child_id(&self) -> String {
        self.strict_checkpoint_object()
            .await
            .get("cursor")
            .and_then(|cursor| cursor.pointer("/child/branches/branch/cursor_run_id"))
            .and_then(Value::as_str)
            .expect("recorded branch child ID is a string")
            .to_owned()
    }

    pub(in crate::executor) async fn set_stopped(&self) {
        let mut record = self.strict_checkpoint_object().await;
        record.insert("status".into(), json!("stopped"));
        self.write_checkpoint_object(&record).await;
    }

    pub(in crate::executor) async fn arrange_branch_resume_ready(&self) {
        let record = self.strict_checkpoint_object().await;
        let workspace = record
            .get("workdir")
            .and_then(Value::as_str)
            .filter(|workspace| !workspace.is_empty())
            .expect("recorded branch workspace is nonempty");
        fs::create_dir_all(workspace).expect("recreate branch workspace");
        fs::write(Path::new(workspace).join("resume-ready"), "ready")
            .expect("write branch resume prerequisite");
        self.set_stopped().await;
    }

    pub(in crate::executor) async fn rejection_fixture(&self) -> RejectionFixture<'_> {
        RejectionFixture {
            pin: self,
            original: self.strict_checkpoint_object().await,
        }
    }
}

impl Gremlin {
    pub(in crate::executor) async fn assert_attempt(&self, attempt: &Attempt) {
        attempt.assert_worker_backing(self.state.as_ref()).await;
    }
}
