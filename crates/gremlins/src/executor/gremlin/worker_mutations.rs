//! Worker-owned metadata and stage attempt transitions on exact backing.

use serde_json::{Map, Value};

use super::Gremlin;
use crate::events::RunLogLevel;
use crate::executor::state;
use crate::executor::state::contracts::{CheckpointSnapshot, CheckpointWrite, StateError};

/// Closed set of worker metadata edits; callers never supply checkpoint fields.
enum WorkerEdit<'a> {
    Launch {
        command: &'a str,
        level: Option<RunLogLevel>,
    },
    Model(&'a str),
    StageAttempt(&'a str),
}

fn object_child<'a>(
    object: &'a Map<String, Value>,
    key: &str,
) -> Result<Option<&'a Map<String, Value>>, StateError> {
    object
        .get(key)
        .map(|value| {
            value
                .as_object()
                .ok_or_else(|| StateError::Other(format!("worker edit: {key} must be an object")))
        })
        .transpose()
}

impl WorkerEdit<'_> {
    fn targets(&self, object: &Map<String, Value>) -> Result<[Option<Value>; 2], StateError> {
        match self {
            Self::Launch { level, .. } => {
                let cli = object_child(object, "metadata")?
                    .map(|metadata| object_child(metadata, "cli"))
                    .transpose()?
                    .flatten();
                Ok([
                    cli.and_then(|cli| cli.get("launch_cmd")).cloned(),
                    level.and_then(|_| object.get("log_level").cloned()),
                ])
            }
            Self::Model(_) => Ok([object.get("model").cloned(), None]),
            Self::StageAttempt(_) => Ok([object.get("attempt").cloned(), None]),
        }
    }

    // targets() has validated any existing containers before this edit.
    fn apply(&self, object: &mut Map<String, Value>) {
        match self {
            Self::Launch { command, level } => {
                let metadata = object
                    .entry("metadata")
                    .or_insert_with(|| Value::Object(Map::new()))
                    .as_object_mut()
                    .expect("validated metadata object");
                let cli = metadata
                    .entry("cli")
                    .or_insert_with(|| Value::Object(Map::new()))
                    .as_object_mut()
                    .expect("validated cli object");
                cli.insert("launch_cmd".into(), (*command).into());
                if let Some(level) = level {
                    object.insert("log_level".into(), level.to_string().into());
                }
            }
            Self::Model(label) => {
                object.insert("model".into(), (*label).into());
            }
            Self::StageAttempt(attempt) => {
                object.insert("attempt".into(), (*attempt).into());
            }
        }
    }
}

impl Gremlin {
    pub(in crate::executor) fn prepare_stage_attempt(&self, stage: &str) {
        let result = self
            .state
            .store_ref()
            .read_checkpoint()
            .and_then(|snapshot| self.prepare_stage_attempt_from(stage, snapshot));
        if let Err(error) = result {
            self.warn_worker_operation("prepare stage attempt", &error);
        }
    }

    fn warn_worker_operation(&self, operation: &str, error: &StateError) {
        // JSON diagnostics may contain checkpoint values; report only their location.
        let mut cause = error;
        while let StateError::Shared(inner) = cause {
            cause = inner.as_ref();
        }
        let cause = match cause {
            StateError::Json(error) => format!(
                "JSON {:?} at line {} column {}",
                error.classify(),
                error.line(),
                error.column()
            ),
            _ => error.to_string(),
        };
        log::warn!("{operation} for worker {} failed: {cause}", self.id);
    }

    fn prepare_stage_attempt_from(
        &self,
        stage: &str,
        snapshot: CheckpointSnapshot,
    ) -> Result<(), StateError> {
        let observed = snapshot.decode_object()?;
        let reused = observed
            .get("attempt")
            .and_then(Value::as_str)
            .filter(|attempt| {
                attempt
                    .strip_prefix(stage)
                    .is_some_and(|suffix| suffix.starts_with('-'))
            });
        let selected = reused
            .map(str::to_owned)
            .unwrap_or_else(|| format!("{stage}-{}", state::token_hex(4)));
        let reuse = reused.is_some();
        self.commit_decoded_worker_edit(WorkerEdit::StageAttempt(&selected), snapshot, observed)?;
        // The top-level stage turn is serialized, but replacement and deletion are
        // separate writes. Only confirmed publication authorizes this exact cleanup.
        if reuse {
            if let Err(error) = self.state.clear_stage_error(&selected) {
                self.warn_worker_operation("clear previous stage bail", &error);
            }
        }
        Ok(())
    }

    pub(in crate::executor) fn save_launch_options(
        &self,
        command: &str,
        level: Option<RunLogLevel>,
    ) -> Result<(), StateError> {
        let snapshot = self.state.store_ref().read_checkpoint()?;
        self.commit_worker_edit(WorkerEdit::Launch { command, level }, snapshot)
    }

    pub(in crate::executor) fn save_model_label(&self, label: String) {
        let result = self
            .state
            .store_ref()
            .read_checkpoint()
            .and_then(|snapshot| self.commit_worker_edit(WorkerEdit::Model(&label), snapshot));
        if let Err(error) = result {
            let mut cause = &error;
            while let StateError::Shared(inner) = cause {
                cause = inner.as_ref();
            }
            let cause = match cause {
                StateError::Json(error) => format!(
                    "JSON {:?} at line {} column {}",
                    error.classify(),
                    error.line(),
                    error.column()
                ),
                _ => error.to_string(),
            };
            log::warn!("save model label for worker {} failed: {cause}", self.id);
        }
    }

    fn commit_worker_edit(
        &self,
        edit: WorkerEdit<'_>,
        snapshot: CheckpointSnapshot,
    ) -> Result<(), StateError> {
        let candidate = snapshot.decode_object()?;
        self.commit_decoded_worker_edit(edit, snapshot, candidate)
    }

    fn commit_decoded_worker_edit(
        &self,
        edit: WorkerEdit<'_>,
        mut snapshot: CheckpointSnapshot,
        mut candidate: Map<String, Value>,
    ) -> Result<(), StateError> {
        let store = self.state.store_ref();
        let guards = ["attempt", "status", "exit_code", "ended_at"]
            .map(|key| (key, candidate.get(key).cloned()));
        let targets = edit.targets(&candidate)?;
        loop {
            if candidate.get("id").and_then(Value::as_str) != Some(self.id.as_str())
                || guards
                    .iter()
                    .any(|(key, value)| candidate.get(*key) != value.as_ref())
                || edit.targets(&candidate)? != targets
            {
                return Err(StateError::Other(
                    "worker edit conflict: identity, attempt, terminal fields or targets changed"
                        .into(),
                ));
            }
            edit.apply(&mut candidate);
            let bytes = serde_json::to_vec(&candidate)
                .map_err(|error| StateError::Other(format!("worker edit serialize: {error}")))?;
            match store.replace_checkpoint(snapshot.version(), &bytes)? {
                CheckpointWrite::Applied => return Ok(()),
                CheckpointWrite::Conflict => {
                    snapshot = store.read_checkpoint()?;
                    candidate = snapshot.decode_object()?;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::test_harness::GremlinBuilder;
    use serde_json::json;

    #[test]
    fn stage_attempt_cleanup_requires_confirmed_selection() {
        let (_sandbox, worker) = GremlinBuilder::new([]).build();
        let store = worker.state.store_ref();
        let replace = |snapshot: &CheckpointSnapshot, key: &str, value: Value| {
            let mut candidate = snapshot.decode_object().unwrap();
            candidate.insert(key.into(), value);
            assert_eq!(
                store
                    .replace_checkpoint(
                        snapshot.version(),
                        &serde_json::to_vec(&candidate).unwrap()
                    )
                    .unwrap(),
                CheckpointWrite::Applied
            );
        };
        let first = "build-12345678-resume-1";
        let winning = "build-abcdef01-resume-2";
        replace(&store.read_checkpoint().unwrap(), "attempt", json!(first));
        worker.state.record_stage_error("other", "first failure");
        let stale = store.read_checkpoint().unwrap();
        replace(&stale, "attempt", json!(winning));
        worker.state.record_stage_error("other", "winning failure");
        let winner = store.read_checkpoint().unwrap();
        let error = worker
            .prepare_stage_attempt_from("build", stale)
            .unwrap_err();
        assert!(error.to_string().contains("conflict"));
        assert_eq!(store.read_checkpoint().unwrap().bytes(), winner.bytes());
        assert!(worker
            .state
            .stage_error_for_attempt(first)
            .unwrap()
            .is_some());
        assert!(worker
            .state
            .stage_error_for_attempt(winning)
            .unwrap()
            .is_some());

        let fresh = store.read_checkpoint().unwrap();
        replace(&fresh, "sibling", json!({"progress": 3}));
        worker.prepare_stage_attempt_from("build", fresh).unwrap();
        let saved = store.read_checkpoint().unwrap().decode_object().unwrap();
        assert_eq!(saved["attempt"], winning);
        assert_eq!(saved["sibling"], json!({"progress": 3}));
        assert!(worker
            .state
            .stage_error_for_attempt(first)
            .unwrap()
            .is_some());
        assert!(worker
            .state
            .stage_error_for_attempt(winning)
            .unwrap()
            .is_none());

        worker.state.record_stage_error("other", "retry failure");
        worker.prepare_stage_attempt("review");
        let saved = store.read_checkpoint().unwrap().decode_object().unwrap();
        assert!(saved["attempt"].as_str().unwrap().starts_with("review-"));
        assert_eq!(saved["sibling"], json!({"progress": 3}));
        assert!(worker
            .state
            .stage_error_for_attempt(first)
            .unwrap()
            .is_some());
        assert!(worker
            .state
            .stage_error_for_attempt(winning)
            .unwrap()
            .is_some());
    }

    #[test]
    fn worker_options_merge_siblings_but_model_publication_respects_winner() {
        let (_sandbox, worker) = GremlinBuilder::new([]).build();
        let store = worker.state.store_ref();
        let initial = store.read_checkpoint().unwrap();
        let mut sibling = initial.decode_object().unwrap();
        sibling.insert(
            "metadata".into(),
            json!({"owner": "sibling", "cli": {"trace": true}}),
        );
        assert_eq!(
            store
                .replace_checkpoint(initial.version(), &serde_json::to_vec(&sibling).unwrap())
                .unwrap(),
            CheckpointWrite::Applied
        );
        let command = "gremlins launch 'two words'";
        worker
            .commit_worker_edit(
                WorkerEdit::Launch {
                    command,
                    level: Some(RunLogLevel::Warn),
                },
                initial,
            )
            .unwrap();
        let stale = store.read_checkpoint().unwrap();
        let saved = stale.decode_object().unwrap();
        assert_eq!(
            saved["metadata"],
            json!({
                "owner": "sibling", "cli": {"trace": true, "launch_cmd": command}
            })
        );
        assert_eq!(saved["log_level"], "warn");

        worker.save_model_label("openai/winner".into());
        let winner = store.read_checkpoint().unwrap();
        assert!(worker
            .commit_worker_edit(WorkerEdit::Model("openai/stale"), stale)
            .is_err());
        assert_eq!(store.read_checkpoint().unwrap().bytes(), winner.bytes());

        worker.save_model_label("openai/fresh".into());
        let fresh = store.read_checkpoint().unwrap().decode_object().unwrap();
        assert_eq!(fresh["model"], "openai/fresh");
        assert_eq!(fresh["metadata"], saved["metadata"]);
        assert_eq!(fresh["log_level"], saved["log_level"]);
    }
}
