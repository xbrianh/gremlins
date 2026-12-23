//! Gremlin-owned logical arrangements and assertions over exact attempt pins.

use std::collections::BTreeSet;
use std::{fmt, fs, path::Path};

use serde_json::{json, Map, Value};

use super::{Gremlin, ACTIVE_INVOCATIONS};
use crate::executor::state::contracts::ArtifactRead;
use crate::executor::state::{AttemptPin, TerminalObservation};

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
    pin: &'a AttemptPin,
    original: Map<String, Value>,
}

impl RejectionFixture<'_> {
    pub(in crate::executor) fn missing_cursor(&self) {
        let mut record = self.original.clone();
        record.remove("cursor");
        self.pin
            .write_checkpoint_object(&record)
            .expect("write missing cursor");
    }

    pub(in crate::executor) fn malformed_cursor(&self) {
        let mut record = self.original.clone();
        record.insert("cursor".into(), json!({"malformed": true}));
        self.pin
            .write_checkpoint_object(&record)
            .expect("write malformed cursor");
    }

    pub(in crate::executor) fn original_cursor(&self) {
        self.pin
            .write_checkpoint_object(&self.original)
            .expect("restore original record");
    }
}

fn project(pin: &AttemptPin) -> Map<String, Value> {
    let reader = pin.reader();
    super::history::materialize_observation(reader.observe_checkpoint())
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

impl AttemptPin {
    pub(in crate::executor) fn select(id: &str) -> Self {
        let pin = super::discovery::fixture_attempt_location(id).into_attempt_pin();
        let record = pin.strict_checkpoint_object();
        assert_eq!(record.get("id").and_then(Value::as_str), Some(id));
        pin
    }

    pub(in crate::executor) fn arrange_terminal_patch_failure(&self) -> TerminalObservation {
        self.register_terminal_patch_failure(is_terminal_patch)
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
        self.write_checkpoint_object(&record)
            .expect("write selection profile");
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
        let reader = self.reader();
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
                reader
                    .read_definition_archive(id)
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
        self.write_checkpoint_object(&record)
            .expect("write stopped status");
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
        self.write_checkpoint_object(&record)
            .expect("write stopped state");
        record.insert("stage".into(), json!("gate"));
        record.insert("cursor".into(), frame);
        self.write_checkpoint_object(&record)
            .expect("write gate cursor");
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
        self.write_checkpoint_object(&record)
            .expect("write misleading hints");
    }

    pub(in crate::executor) fn rejection_fixture(&self) -> RejectionFixture<'_> {
        RejectionFixture {
            pin: self,
            original: self.strict_checkpoint_object(),
        }
    }
}

impl Gremlin {
    pub(in crate::executor) fn assert_attempt_pin(&self, pin: &AttemptPin) {
        pin.assert_worker_backing(self.state.as_ref());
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
