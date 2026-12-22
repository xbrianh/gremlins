//! Read a run's authoritative committed definition without loading its runtime.
#[cfg(test)]
use super::history;
use crate::executor::state::contracts::{StateError, StateStore};

/// Failure to read a run's authoritative definition snapshot.
#[derive(Debug)]
pub enum DefinitionReadError {
    InvalidRevision,
    Revision(String),
    MissingRevision,
}

impl DefinitionReadError {
    pub(crate) fn query_message(&self) -> &str {
        match self {
            Self::InvalidRevision => "invalid definition_revision: expected a string",
            Self::Revision(error) => error,
            Self::MissingRevision => "saved definition has no committed revision",
        }
    }
}

impl std::error::Error for DefinitionReadError {}

impl std::fmt::Display for DefinitionReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidRevision => f.write_str(self.query_message()),
            Self::Revision(error) => write!(f, "failed to read definition revision: {error}"),
            Self::MissingRevision => f.write_str(self.query_message()),
        }
    }
}

/// Failure to read or parse a saved definition snapshot.
#[derive(Debug)]
pub enum DefinitionSnapshotError {
    Read(DefinitionReadError),
    Parse(crate::definition::DefinitionError),
}

impl std::fmt::Display for DefinitionSnapshotError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Read(error) => error.fmt(f),
            Self::Parse(error) => write!(f, "failed to parse definition: {error}"),
        }
    }
}

impl std::error::Error for DefinitionSnapshotError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Read(error) => Some(error),
            Self::Parse(error) => Some(error),
        }
    }
}

pub(crate) fn definition_bytes_from_store(
    store: &dyn StateStore,
) -> Result<Vec<u8>, DefinitionReadError> {
    let snapshot = definition_observation(store)?;
    definition_bytes_from_snapshot(store, &snapshot)
}

fn definition_observation(
    store: &dyn StateStore,
) -> Result<serde_json::Map<String, serde_json::Value>, DefinitionReadError> {
    store
        .read_checkpoint()
        .and_then(|checkpoint| checkpoint.decode_object())
        .map_err(|error| DefinitionReadError::Revision(error.to_string()))
}

#[cfg(test)]
pub(super) fn assert_launch_revision_retained(
    launched: &super::Gremlin,
) -> impl FnOnce(&super::DirectRunResult) + 'static {
    let launch = definition_observation(launched.state.as_ref()).unwrap();
    let revision = launch
        .get("definition_revision")
        .filter(|revision| !revision.is_null())
        .expect("launch must have a committed definition revision")
        .clone();

    move |result| {
        let completed = definition_observation(result.store.as_ref()).unwrap();
        assert_eq!(completed.get("definition_revision"), Some(&revision));
        let history = completed
            .get("definition_history")
            .and_then(serde_json::Value::as_array)
            .expect("completed definition history must be an array");
        assert_eq!(history.len(), 1);
    }
}

fn definition_bytes_from_snapshot(
    store: &dyn StateStore,
    snapshot: &serde_json::Map<String, serde_json::Value>,
) -> Result<Vec<u8>, DefinitionReadError> {
    match snapshot.get("definition_revision") {
        Some(revision) => {
            let revision = revision
                .as_str()
                .ok_or(DefinitionReadError::InvalidRevision)?;
            crate::executor::state::read_definition_archive(store, revision)
                .map_err(DefinitionReadError::Revision)
        }
        None => Err(DefinitionReadError::MissingRevision),
    }
}

impl super::Gremlin {
    pub(super) fn selected_definition_bytes(
        &self,
        snapshot: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<Vec<u8>, String> {
        definition_bytes_from_snapshot(self.state.as_ref(), snapshot).map_err(|error| match error {
            DefinitionReadError::MissingRevision | DefinitionReadError::InvalidRevision => {
                "saved definition has no valid committed revision".to_owned()
            }
            DefinitionReadError::Revision(detail) => detail,
        })
    }

    /// Read the definition selected by a caller's planning observation on this worker.
    pub(in crate::executor) fn pinned_definition_bytes(
        &self,
        snapshot: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<Vec<u8>, StateError> {
        self.selected_definition_bytes(snapshot)
            .map_err(|detail| StateError::Io(std::io::Error::other(detail)))
    }

    pub(super) fn live_worker_definition_bytes(
        &self,
        missing: &str,
    ) -> Result<Vec<u8>, crate::executor::RunError> {
        use crate::executor::RunError;
        let snapshot = definition_observation(self.state.as_ref())
            .map_err(|error| RunError::Message(error.to_string()))?;
        if snapshot
            .get("definition_revision")
            .is_none_or(serde_json::Value::is_null)
        {
            return Err(RunError::Message(format!("gremlin {}: {missing}", self.id)));
        }
        self.pinned_definition_bytes(&snapshot)
            .map_err(|error| RunError::Message(error.to_string()))
    }
}

#[cfg(test)]
impl super::Gremlin {
    pub(in crate::executor) fn assert_selection_definition_retained(
        &self,
    ) -> (
        impl Fn(&Self) + 'static,
        impl Fn(&Self, &crate::definition::ResolvedModelSelection) + 'static,
    ) {
        let baseline = std::sync::Arc::new(history::materialize(self.state.as_ref()));
        let pinned_bytes = self.pinned_definition_bytes(&baseline).unwrap();
        let unchanged = baseline.clone();
        (
            move |worker| assert_eq!(history::materialize(worker.state.as_ref()), *unchanged),
            move |worker, selection| {
                assert_eq!(
                    worker.pinned_definition_bytes(&baseline).unwrap(),
                    pinned_bytes
                );
                let live = definition_bytes_from_store(worker.state.as_ref()).unwrap();
                assert_ne!(live, pinned_bytes);
                let committed: serde_json::Value = serde_json::from_slice(&live).unwrap();
                assert_eq!(
                    committed["resolved_model_selection"],
                    serde_json::json!(selection)
                );
            },
        )
    }

    pub(in crate::executor) fn assert_refreshed_definition(
        &self,
        refresh_index: usize,
        original: &[u8],
        current: &[u8],
    ) {
        let store = self.state.as_ref();
        let checkpoint = definition_observation(store).unwrap();
        let history = checkpoint["definition_history"].as_array().unwrap();
        assert_eq!(history.len(), refresh_index + 2);
        assert_eq!(
            checkpoint["definition_revision"],
            history.last().unwrap()["id"]
        );
        for revisions in history.windows(2) {
            assert_eq!(revisions[1]["predecessor"], revisions[0]["id"]);
        }
        assert_eq!(
            crate::executor::state::read_definition_archive(
                store,
                history[0]["id"].as_str().unwrap(),
            )
            .unwrap(),
            original,
        );
        assert_eq!(
            crate::executor::state::read_definition_archive(
                store,
                checkpoint["definition_revision"].as_str().unwrap(),
            )
            .unwrap(),
            current,
        );
        assert_eq!(checkpoint["status"], "done");
        assert_eq!(checkpoint["attempt"], 1);
        assert_eq!(checkpoint["metadata"], serde_json::json!({"keep": true}));
    }
}
