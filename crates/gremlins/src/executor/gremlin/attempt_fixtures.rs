//! A run's persisted attempt, observed and arranged only through the storage seam.

use std::collections::BTreeSet;
use std::{fmt, fs, path::Path};

use serde_json::{json, Map, Value};

use super::{Gremlin, ACTIVE_INVOCATIONS, CLOSED_SLOT, FINISHED_SLOT};
use crate::executor::state::{
    self,
    contracts::{AppendSlot, ArtifactRead, CheckpointWrite, StateStore},
    TerminalObservation,
};

const ACCEPTANCE_HISTORY: &[u8] = b"historical bytes\n\0";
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

fn blob_image(prefix: &str, store: &dyn StateStore) -> Vec<(String, Vec<u8>)> {
    let mut names = store.list_blobs("").expect("list attempt blobs");
    names.sort();
    names
        .into_iter()
        .map(|name| {
            let bytes = store.read_blob(&name).expect("read attempt blob");
            (format!("{prefix}{name}"), bytes)
        })
        .collect()
}

fn exec_log(stem: &str) -> String {
    assert_eq!(
        Path::new(stem).file_name(),
        Some(std::ffi::OsStr::new(stem)),
        "exec log stem must be one filename component"
    );
    format!("command_logs/exec-{stem}.log")
}

#[derive(PartialEq, Eq)]
pub(in crate::executor) struct EnclosingValues {
    model: Value,
    task_models: Value,
}

impl fmt::Debug for EnclosingValues {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("EnclosingValues")
    }
}

pub(in crate::executor) struct RejectionFixture<'a> {
    pin: &'a Attempt,
    original: Map<String, Value>,
}

impl RejectionFixture<'_> {
    pub(in crate::executor) fn missing_cursor(&self) {
        let mut record = self.original.clone();
        record.remove("cursor");
        self.pin.write_checkpoint_object(&record);
    }

    pub(in crate::executor) fn malformed_cursor(&self) {
        let mut record = self.original.clone();
        record.insert("cursor".into(), json!({"malformed": true}));
        self.pin.write_checkpoint_object(&record);
    }

    pub(in crate::executor) fn original_cursor(&self) {
        self.pin.write_checkpoint_object(&self.original);
    }
}

fn project(attempt: &Attempt) -> Map<String, Value> {
    super::history::materialize(attempt.store.as_ref())
}

fn is_terminal_patch(bytes: &[u8]) -> Result<bool, serde_json::Error> {
    let candidate: Map<String, Value> = serde_json::from_slice(bytes)?;
    Ok(candidate
        .get("exit_code")
        .and_then(Value::as_i64)
        .is_some_and(|exit| {
            candidate.get("status").and_then(Value::as_str)
                == Some(if exit == 0 { "done" } else { "stopped" })
        })
        && candidate.get("ended_at").is_some_and(Value::is_string)
        && !candidate.contains_key(ACTIVE_INVOCATIONS))
}

impl Attempt {
    /// The attempt the run currently selects.
    pub(in crate::executor) fn select(id: &str) -> Self {
        let key = super::discovery::fixture_attempt_key(id);
        let attempt = Self {
            id: id.to_owned(),
            store: state::open_attempt(id, &key),
            key,
        };
        let record = attempt.strict_checkpoint_object();
        assert_eq!(record.get("id").and_then(Value::as_str), Some(id));
        attempt
    }

    pub(in crate::executor) fn strict_checkpoint_object(&self) -> Map<String, Value> {
        self.store
            .read_checkpoint()
            .expect("read attempt checkpoint")
            .decode_object()
            .expect("attempt checkpoint is a JSON object")
    }

    pub(in crate::executor) fn write_checkpoint_object(&self, record: &Map<String, Value>) {
        let snapshot = self
            .store
            .read_checkpoint()
            .expect("read attempt checkpoint");
        let bytes = serde_json::to_vec(record).expect("encode attempt checkpoint");
        assert_eq!(
            self.store
                .replace_checkpoint(snapshot.version(), &bytes)
                .expect("replace attempt checkpoint"),
            CheckpointWrite::Applied
        );
    }

    fn replace_blob(&self, name: &str, bytes: &[u8]) {
        self.store.delete_blob(name).expect("delete attempt blob");
        assert!(self
            .store
            .publish_blob_if_absent(name, bytes)
            .expect("publish attempt blob"));
    }

    pub(in crate::executor) fn overwrite_checkpoint(&self, bytes: Option<&[u8]>) {
        state::overwrite_checkpoint(&self.id, &self.key, bytes);
    }

    pub(in crate::executor) fn overwrite_definition_archive(&self, revision: &str, bytes: &[u8]) {
        state::overwrite_definition_archive(self.store.as_ref(), revision, Some(bytes))
            .expect("overwrite definition archive");
    }

    /// Persist run `child` as a copy of this attempt holding `checkpoint`.
    pub(in crate::executor) fn copy_to_run(&self, child: &str, checkpoint: &Map<String, Value>) {
        state::copy_attempt(&self.id, &self.key, child, checkpoint);
    }

    pub(in crate::executor) fn assert_first_attempt(&self) {
        assert_eq!(state::attempt_keys(&self.id).first(), Some(&self.key));
    }

    pub(in crate::executor) fn assert_removed(self) {
        assert!(!state::attempt_keys(&self.id).contains(&self.key));
    }

    pub(in crate::executor) fn assert_worker_backing(&self, worker: &dyn StateStore) {
        let probe = format!(
            "attempt-probe-{}",
            crate::core::entropy::secure_token_hex(8).unwrap()
        );
        let payload = b"claimed attempt backing\n";
        assert!(self.store.publish_blob_if_absent(&probe, payload).unwrap());
        let read = worker.read_blob(&probe);
        self.store.delete_blob(&probe).unwrap();
        assert_eq!(read.expect("read worker backing probe"), payload);
    }

    pub(in crate::executor) fn definition_mirror(&self) -> Vec<u8> {
        self.store
            .read_blob("definition.json")
            .expect("read definition mirror")
    }

    pub(in crate::executor) fn remove_definition_mirror(&self) {
        self.store
            .delete_blob("definition.json")
            .expect("remove definition mirror");
    }

    pub(in crate::executor) fn tree_snapshot(&self) -> BlobImage {
        BlobImage(blob_image("", self.store.as_ref()))
    }

    /// Every attempt of the run, so a rejected request can be shown to add none.
    pub(in crate::executor) fn root_snapshot(&self) -> BlobImage {
        BlobImage(
            state::attempt_keys(&self.id)
                .into_iter()
                .flat_map(|key| {
                    let store = state::open_attempt(&self.id, &key);
                    blob_image(&format!("{key}/"), store.as_ref())
                })
                .collect(),
        )
    }

    pub(in crate::executor) fn record_bytes(&self) -> Vec<u8> {
        self.store
            .read_checkpoint()
            .expect("read state record")
            .bytes()
            .to_vec()
    }

    pub(in crate::executor) fn record_snapshot(&self) -> BlobImage {
        let snapshot = self.store.read_checkpoint().expect("read state record");
        snapshot
            .decode_object()
            .expect("state record is a JSON object");
        BlobImage(vec![(String::new(), snapshot.bytes().to_vec())])
    }

    pub(in crate::executor) fn seed_acceptance_history(&self) {
        assert!(self
            .store
            .publish_blob_if_absent("artifacts/acceptance-history", ACCEPTANCE_HISTORY)
            .expect("seed acceptance history"));
    }

    pub(in crate::executor) fn assert_acceptance_history(&self) {
        assert_eq!(
            self.store
                .read_blob("artifacts/acceptance-history")
                .expect("read acceptance history"),
            ACCEPTANCE_HISTORY
        );
    }

    pub(in crate::executor) fn write_conversation(&self, bytes: &[u8]) {
        self.replace_blob(CONVERSATION, bytes);
    }

    pub(in crate::executor) fn assert_chat_bytes(&self, log: &[u8], conversation: &[u8]) {
        assert_eq!(
            AppendSlot::SLOT_0
                .read(self.store.as_ref(), 0..u64::MAX)
                .unwrap()
                .bytes,
            log
        );
        assert_eq!(self.store.read_blob(CONVERSATION).unwrap(), conversation);
    }

    pub(in crate::executor) fn edit_saved_script_helper(&self) {
        self.replace_blob("bin/lib/common.sh", b"VALUE='saved-edited'\n");
    }

    pub(in crate::executor) fn publish_final(&self) {
        assert!(self
            .store
            .publish_blob_if_absent("final", b"complete")
            .expect("publish final blob"));
    }

    pub(in crate::executor) fn assert_final(&self) {
        assert_eq!(self.store.read_blob("final").unwrap(), b"complete");
    }

    pub(in crate::executor) fn has_finished_marker(&self) -> bool {
        FINISHED_SLOT
            .try_exists(self.store.as_ref())
            .expect("look up finished marker")
    }

    pub(in crate::executor) fn assert_closed_checkpoint(&self) {
        self.strict_checkpoint_object();
        assert!(CLOSED_SLOT
            .try_exists(self.store.as_ref())
            .expect("look up closed marker"));
    }

    pub(in crate::executor) fn exec_log_text(&self, stem: &str) -> String {
        String::from_utf8(
            self.store
                .read_blob(&exec_log(stem))
                .expect("read exec log"),
        )
        .expect("exec log is UTF-8")
    }

    pub(in crate::executor) fn has_exec_log(&self, name: &str) -> bool {
        self.store
            .try_exists(&format!("command_logs/{name}"))
            .expect("look up exec log")
    }

    pub(in crate::executor) fn observe_terminal(&self) -> TerminalObservation {
        state::observe_terminal(&self.id, &self.key)
    }

    pub(in crate::executor) fn arrange_terminal_patch_failure(&self) -> TerminalObservation {
        state::fail_terminal_patch(&self.id, &self.key, is_terminal_patch)
    }

    pub(in crate::executor) fn arrange_terminal_marker_failure(&self) -> TerminalObservation {
        state::fail_terminal_marker(&self.id, &self.key)
    }

    pub(in crate::executor) fn gate_command_close(&self) -> TerminalObservation {
        state::gate_command_close(&self.id, &self.key)
    }

    pub(in crate::executor) fn assert_terminal(&self, status: &str, exit: i64) {
        let record = self.strict_checkpoint_object();
        assert_eq!(record.get("status").and_then(Value::as_str), Some(status));
        assert_eq!(record.get("exit_code").and_then(Value::as_i64), Some(exit));
        assert!(!record.contains_key(ACTIVE_INVOCATIONS));
    }

    pub(in crate::executor) fn assert_terminal_end_time(&self) {
        assert!(self
            .strict_checkpoint_object()
            .get("ended_at")
            .is_some_and(Value::is_string));
    }

    pub(in crate::executor) fn assert_nonterminal(&self) {
        let record = self.strict_checkpoint_object();
        assert!(record.get("exit_code").is_none_or(Value::is_null));
        assert!(record.get("ended_at").is_none_or(Value::is_null));
        assert_ne!(record.get("status").and_then(Value::as_str), Some("done"));
        assert_ne!(
            record.get("status").and_then(Value::as_str),
            Some("stopped")
        );
    }

    pub(in crate::executor) fn assert_recorded_project_root(&self, expected: &str) {
        let record = self.strict_checkpoint_object();
        assert_eq!(record.get("project_root"), Some(&json!(expected)));
    }

    pub(in crate::executor) fn assert_recorded_running(&self) {
        let record = self.strict_checkpoint_object();
        assert_eq!(record.get("status"), Some(&json!("running")));
    }

    pub(in crate::executor) fn assert_recorded_log_level(&self, expected: &str) {
        let record = self.strict_checkpoint_object();
        assert_eq!(record.get("log_level"), Some(&json!(expected)));
    }

    pub(in crate::executor) fn assert_recorded_stopped(&self) {
        let record = self.strict_checkpoint_object();
        assert_eq!(record.get("status"), Some(&json!("stopped")));
    }

    pub(in crate::executor) fn assert_model_selection(
        &self,
        model: &str,
        model_override: &str,
        metadata: &Value,
    ) {
        let record = self.strict_checkpoint_object();
        assert_eq!(record.get("model"), Some(&json!(model)));
        assert_eq!(record.get("model_override"), Some(&json!(model_override)));
        assert_eq!(record.get("metadata"), Some(metadata));
    }

    pub(in crate::executor) fn assert_done(&self) {
        assert_eq!(
            self.strict_checkpoint_object().get("status"),
            Some(&json!("done"))
        );
    }

    pub(in crate::executor) fn seed_selection_profile(&self, profile: Option<&str>) {
        let mut record = self.strict_checkpoint_object();
        match profile {
            Some(profile) => {
                record.insert("model_selection_profile".into(), json!(profile));
            }
            None => {
                record.remove("model_selection_profile");
            }
        }
        self.write_checkpoint_object(&record);
    }

    pub(in crate::executor) fn assert_null_selection_profile(&self) {
        let record = self.strict_checkpoint_object();
        assert_eq!(record.get("model_selection_profile"), Some(&Value::Null));
    }

    pub(in crate::executor) fn assert_history(&self, snapshots: &[&[u8]]) {
        let record = self.strict_checkpoint_object();
        let history = record
            .get("definition_history")
            .and_then(Value::as_array)
            .expect("definition history is an array");
        assert_eq!(history.len(), snapshots.len());
        assert!(!history.is_empty(), "definition history is nonempty");
        let mut ids = BTreeSet::new();
        let mut predecessor = Value::Null;
        for (entry, expected) in history.iter().zip(snapshots) {
            let entry = entry.as_object().expect("history entry is an object");
            let id = entry
                .get("id")
                .and_then(Value::as_str)
                .expect("revision ID is a string");
            assert!(ids.insert(id), "duplicate revision ID: {id}");
            assert_eq!(entry.get("predecessor"), Some(&predecessor));
            assert_eq!(
                state::read_definition_archive(self.store.as_ref(), id)
                    .expect("read immutable revision"),
                *expected
            );
            predecessor = Value::String(id.to_owned());
        }
        assert_eq!(record.get("definition_revision"), Some(&predecessor));
    }

    pub(in crate::executor) fn assert_nonempty_materialized_history(&self) {
        let tree = project(self);
        let history = tree
            .get("progress_history")
            .and_then(Value::as_array)
            .expect("materialized progress history is an array");
        assert!(
            !history.is_empty(),
            "materialized progress history is nonempty"
        );
    }

    pub(in crate::executor) fn bind_rejected_log_level_assertion(&self) -> impl Fn() + '_ {
        let baseline = project(self);
        move || assert_eq!(project(self), baseline)
    }

    pub(in crate::executor) fn recorded_root_branch_child_id(&self) -> String {
        Value::Object(self.strict_checkpoint_object())
            .pointer("/cursor/branches/branch/cursor_run_id")
            .and_then(Value::as_str)
            .expect("recorded root branch child ID is a string")
            .to_owned()
    }

    pub(in crate::executor) fn recorded_branch_child_id(&self) -> String {
        self.strict_checkpoint_object()
            .get("cursor")
            .and_then(|cursor| cursor.pointer("/child/branches/branch/cursor_run_id"))
            .and_then(Value::as_str)
            .expect("recorded branch child ID is a string")
            .to_owned()
    }

    pub(in crate::executor) fn enclosing_values(
        &self,
        scout: &str,
        implement: &str,
    ) -> EnclosingValues {
        let record = self.strict_checkpoint_object();
        let model = record
            .get("enclosing_model")
            .expect("saved enclosing model");
        let task_models = record
            .get("enclosing_task_models")
            .expect("saved enclosing task models");
        assert_eq!(task_models["Scout"], scout);
        assert_eq!(task_models["Implement"], implement);
        EnclosingValues {
            model: model.clone(),
            task_models: task_models.clone(),
        }
    }

    pub(in crate::executor) fn set_stopped(&self) {
        let mut record = self.strict_checkpoint_object();
        record.insert("status".into(), json!("stopped"));
        self.write_checkpoint_object(&record);
    }

    pub(in crate::executor) fn arrange_branch_resume_ready(&self) {
        let record = self.strict_checkpoint_object();
        let workspace = record
            .get("workdir")
            .and_then(Value::as_str)
            .filter(|workspace| !workspace.is_empty())
            .expect("recorded branch workspace is nonempty");
        fs::create_dir_all(workspace).expect("recreate branch workspace");
        fs::write(Path::new(workspace).join("resume-ready"), "ready")
            .expect("write branch resume prerequisite");
        self.set_stopped();
    }

    pub(in crate::executor) fn stop_at_gate(&self, frame: Value) {
        let mut record = self.strict_checkpoint_object();
        record.insert("status".into(), json!("stopped"));
        self.write_checkpoint_object(&record);
        record.insert("stage".into(), json!("gate"));
        record.insert("cursor".into(), frame);
        self.write_checkpoint_object(&record);
    }

    pub(in crate::executor) fn seed_misleading_hints_at_gate(&self) {
        let mut record = self.strict_checkpoint_object();
        assert_eq!(
            record
                .get("cursor")
                .and_then(|cursor| cursor.pointer("/child/name")),
            Some(&json!("gate"))
        );
        record.insert("stage".into(), json!("wrong-stage"));
        record.insert("sub_stage".into(), json!("wrong-leaf"));
        record.insert("model_stage_path".into(), json!("wrong/path"));
        record.insert("active_sequence".into(), json!(["wrong-sequence"]));
        self.write_checkpoint_object(&record);
    }

    pub(in crate::executor) fn rejection_fixture(&self) -> RejectionFixture<'_> {
        RejectionFixture {
            pin: self,
            original: self.strict_checkpoint_object(),
        }
    }
}

impl Gremlin {
    pub(in crate::executor) fn assert_attempt(&self, attempt: &Attempt) {
        attempt.assert_worker_backing(self.state.as_ref());
    }

    pub(in crate::executor) fn bind_aborted_branch_publication(
        &self,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        let store = self.state.clone();
        async move {
            super::publish_outputs(
                store.as_ref(),
                super::PublicationBatch::Branch(vec![(
                    "artifact://branch/out".into(),
                    "artifact://out".into(),
                    "https://output".into(),
                )]),
                &[],
                None,
            )
            .await
            .unwrap();
        }
    }

    pub(in crate::executor) fn bind_aborted_branch_assertion(
        &self,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        let store = self.state.clone();
        async move {
            assert_eq!(
                super::history::materialize(store.as_ref())["cursor"]["done"],
                false
            );
            assert!(
                crate::executor::gremlin::ArtifactReader::new(store.as_ref())
                    .data_uri("artifact://branch/out")
                    .await
                    .is_err()
            );
        }
    }
}
