//! Read-only access to a persisted run, without an executor runtime.

use super::{
    validate_gremlin_id, ActiveInvocation, DefinitionSnapshotError, GremlinId, GremlinStatus,
    UsageLedger,
};
use crate::config;
use crate::definition::StaticDefinition;
use crate::executor::state::contracts::{StateError, StreamReader, RUN_LOG_BLOB};
use crate::executor::state::StateData;
use crate::executor::{str_field, RunError};
use serde_json::{Map, Value};
use std::path::PathBuf;

/// Read-only access to a persisted run, with no mutation or runtime capability.
/// Status is captured at open; all other reads, including usage and invocations, are live.
pub struct GremlinView {
    id: GremlinId,
    state: StateData,
    status: GremlinStatus,
}

impl GremlinView {
    /// Open an existing run through the configured storage backend, without writes.
    pub fn from(id: &str) -> Result<Self, RunError> {
        let (id, state, tree) = open_run_state(id)?;
        let mut status = GremlinStatus::from_tree(id.as_str(), &tree, state.state_dir());
        status.project_root = project_root_from_tree(&tree);
        status.bail_info = state.stage_error();
        Ok(Self { id, state, status })
    }

    /// The validated identity of this run.
    pub fn id(&self) -> &GremlinId {
        &self.id
    }

    /// Open the live, seekable run log. A run that has not logged returns NotFound;
    /// a removed run returns a run-state error instead.
    pub fn open_log(&self) -> Result<StreamReader, StateError> {
        match StreamReader::new(self.state.store_handle(), RUN_LOG_BLOB) {
            Err(StateError::Io(error))
                if error.kind() == std::io::ErrorKind::NotFound
                    && !self.state.store_ref().exists("state.json") =>
            {
                Err(StateError::Other("run state no longer exists".into()))
            }
            result => result,
        }
    }

    /// Read the finished marker live, never the open-time status.
    /// Once present, all run-owned streams are complete and the exit code is set.
    pub fn is_finished(&self) -> bool {
        super::is_finished(&self.state)
    }

    /// Read the current persisted exit code, not the open-time status.
    pub fn exit_code(&self) -> Option<i32> {
        super::exit_code(&self.state)
    }

    /// Read current persisted parallel-group tries keyed by structural path.
    pub fn parallel_tries(&self) -> Option<Value> {
        self.state.read_field("parallel_tries")
    }

    /// Decode the current authoritative committed definition without runtime setup.
    pub fn definition_snapshot(&self) -> Result<StaticDefinition, DefinitionSnapshotError> {
        super::definition_snapshot_from_store(self.state.store_ref())
    }

    /// Read current typed invocations using persisted running/orphan/terminal status policy.
    pub fn active_invocations(&self) -> Vec<ActiveInvocation> {
        super::status::active_invocations(&self.state.state_tree(), &self.state.state_dir())
    }

    /// Read current native accounting without recovery, writes, or runtime initialization.
    pub fn usage_ledger(&self) -> Result<UsageLedger, StateError> {
        super::usage_ledger(&self.state)
    }

    /// Return the status snapshot taken at open, including paths and current-attempt bail details.
    pub fn status_view(self) -> GremlinStatus {
        self.status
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
        let blob = state.store_ref().read_blob("state.json").map_err(|error| {
            RunError::Message(format!("failed to read run state for {id:?}: {error}"))
        })?;
        let value: Value = serde_json::from_slice(&blob).map_err(|error| {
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
