//! Read-only access to a persisted run, without an executor runtime.

use super::{validate_gremlin_id, GremlinId, GremlinStatus};
use crate::config;
use crate::executor::state::{contracts::BlobMode, StateData};
use crate::executor::{str_field, RunError};
use serde_json::{Map, Value};
use std::path::PathBuf;

/// A persisted run reader with no mutation or runtime capability.
pub struct GremlinView {
    id: GremlinId,
    state: StateData,
}

impl GremlinView {
    /// Open an existing run through the configured storage backend, without writes.
    pub fn from(id: &str) -> Result<Self, RunError> {
        let (id, state, _) = open_run_state(id)?;
        Ok(Self { id, state })
    }

    /// Read persisted status, including resolved paths and current-attempt bail details.
    pub fn status_view(&self) -> GremlinStatus {
        let tree = self.state.state_tree();
        let mut view = GremlinStatus::from_tree(self.id.as_str(), &tree, self.state.state_dir());
        view.project_root = project_root_from_tree(&tree);
        view.bail_info = self.state.stage_error();
        view
    }
}

pub(super) fn project_root_from_tree(tree: &Map<String, Value>) -> PathBuf {
    let recorded = str_field(tree, "project_root");
    if recorded.is_empty() {
        config::project_root()
    } else {
        PathBuf::from(recorded)
    }
}

pub(super) fn open_run_state(
    id: &str,
) -> Result<(GremlinId, StateData, Map<String, Value>), RunError> {
    let gremlin_id = validate_gremlin_id(id).map_err(RunError::Message)?;
    let state = StateData::open(gremlin_id.as_str())?;
    let tree = state.state_tree();
    if tree.is_empty() {
        let blob = state
            .store_ref()
            .open("state.json", BlobMode::Read)
            .map_err(|error| {
                RunError::Message(format!("failed to read run state for {id:?}: {error}"))
            })?;
        let value: Value = serde_json::from_reader(blob).map_err(|error| {
            RunError::Message(format!("invalid run state JSON for {id:?}: {error}"))
        })?;
        let detail = if value.is_object() {
            "run state must be a non-empty JSON object"
        } else {
            "run state must be a JSON object"
        };
        return Err(RunError::Message(format!("{detail} for {id:?}")));
    }
    Ok((gremlin_id, state, tree))
}
