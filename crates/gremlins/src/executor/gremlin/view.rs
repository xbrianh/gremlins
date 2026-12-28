//! Read-only access to a selected run backing, without an executor runtime.

use super::{
    history, validate_gremlin_id, ActiveInvocation, DefinitionSnapshotError, GremlinId,
    GremlinStatus, UsageLedger,
};
use crate::config;
use crate::definition::StaticDefinition;
use crate::executor::accounting::AccountingError;
use crate::executor::state;
use crate::executor::state::contracts::{
    AppendSlot, ArtifactRead, StateError, StateStore, StreamReader,
};
use crate::executor::{str_field, RunError};
use serde_json::{Map, Value};
use std::path::PathBuf;
use std::sync::Arc;

/// Read-only access to an exact backing, without mutation or runtime capability.
/// Status (including errors) is captured at construction. Other reads are current
/// reads of the same backing, not an atomic snapshot across calls.
pub struct GremlinView<S = GremlinStatus> {
    id: GremlinId,
    store: Arc<dyn StateStore + Send + Sync>,
    status: S,
}

impl GremlinView {
    /// Open an existing run through the configured storage backend, without writes.
    pub fn from(id: &str) -> Result<Self, RunError> {
        let (id, store, tree) = open_run_state(id)?;
        let status = persisted_status(id.as_str(), store.as_ref(), &tree);
        Ok(Self {
            id,
            store: Arc::from(store),
            status,
        })
    }
}

/// An exact registered backing retained without reading or projecting it.
/// Construction stays inside Gremlin; projection consumes the observation.
pub(in crate::executor) struct RegisteredObservation {
    id: GremlinId,
    store: Arc<dyn StateStore + Send + Sync>,
}

impl RegisteredObservation {
    pub(super) fn capture(id: GremlinId, store: Arc<dyn StateStore + Send + Sync>) -> Self {
        Self { id, store }
    }

    /// Project only after releasing the registry membership guard.
    pub(in crate::executor) fn project(self) -> GremlinView<Result<GremlinStatus, RunError>> {
        let Self { id, store } = self;
        let tree = super::raw_checkpoint(store.as_ref());
        let status = if tree.is_empty() {
            Err(RunError::Message("state is empty".into()))
        } else {
            Ok(GremlinStatus::live(
                id.as_str(),
                &tree,
                store.state_uri_display().into(),
                store.artifact_uri_display().into(),
                AppendSlot::RUN_LOG.display(store.as_ref()).into(),
                super::stage_errors::current(store.as_ref()),
            ))
        };
        GremlinView { id, store, status }
    }
}

impl GremlinView<Result<GremlinStatus, RunError>> {
    /// Resolve persisted existence independently of status validity.
    pub(crate) fn persisted(id: &str) -> Result<Option<Self>, RunError> {
        let id = validate_gremlin_id(id).map_err(RunError::Message)?;
        let Some(store) = super::discovery::optional(id.as_str())? else {
            return Ok(None);
        };
        let tree = super::raw_checkpoint(store.as_ref());
        let status = validate_state_tree(id.as_str(), store.as_ref(), &tree)
            .map(|()| persisted_status(id.as_str(), store.as_ref(), &tree));
        Ok(Some(Self {
            id,
            store: Arc::from(store),
            status,
        }))
    }
}

impl<S> GremlinView<S> {
    /// The validated identity of this run.
    pub fn id(&self) -> &GremlinId {
        &self.id
    }

    /// Open the live, seekable run log. A run that has not logged returns NotFound;
    /// a removed run returns a run-state error instead.
    pub fn open_log(&self) -> Result<StreamReader, StateError> {
        match AppendSlot::RUN_LOG.reader(self.store.clone()) {
            Err(StateError::Io(error))
                if error.kind() == std::io::ErrorKind::NotFound
                    && !state::checkpoint_entry_present(self.store.as_ref()) =>
            {
                Err(StateError::Other("run state no longer exists".into()))
            }
            result => result,
        }
    }

    /// Read the finished marker live, never the open-time status.
    /// Once present, all run-owned streams are complete and the exit code is set.
    pub fn is_finished(&self) -> bool {
        super::is_finished(self.store.as_ref())
    }

    /// Read the current persisted exit code, not the open-time status.
    pub fn exit_code(&self) -> Option<i32> {
        super::exit_code(self.store.as_ref())
    }

    /// Read current persisted parallel-group tries keyed by structural path.
    pub fn parallel_tries(&self) -> Option<Value> {
        self.store
            .read_checkpoint()
            .and_then(|snapshot| snapshot.decode_object())
            .ok()?
            .remove("parallel_tries")
            .filter(|tries| !tries.is_null())
    }

    #[cfg(test)]
    pub(in crate::executor) fn saved_cursor(&self) -> Value {
        self.store
            .read_checkpoint()
            .expect("fixture checkpoint must be readable")
            .decode_object()
            .expect("fixture checkpoint must be an object")
            .remove("cursor")
            .filter(|cursor| !cursor.is_null())
            .expect("fixture checkpoint must contain a non-null cursor")
    }

    /// Read currently registered produced artifact keys.
    pub(in crate::executor) async fn artifact_keys(&self) -> Result<Vec<String>, StateError> {
        crate::executor::gremlin::ArtifactReader::new(self.store.as_ref())
            .keys()
            .await
    }

    /// Read current artifact content with optional JSON selection.
    pub(in crate::executor) async fn content(
        &self,
        uri: &str,
        json_path: Option<&str>,
    ) -> Result<String, Box<dyn std::error::Error>> {
        ArtifactRead::content(
            &crate::executor::gremlin::ArtifactReader::new(self.store.as_ref()),
            uri,
            json_path,
        )
        .await
    }

    /// Read missing URIs in request order, preserving operational errors.
    pub(in crate::executor) async fn missing_artifacts(
        &self,
        uris: &[String],
    ) -> Result<Vec<String>, Box<dyn std::error::Error>> {
        let present = crate::executor::gremlin::ArtifactReader::new(self.store.as_ref())
            .bound_regular_files(uris)
            .await?;
        Ok(uris
            .iter()
            .filter(|uri| !present.contains(*uri))
            .cloned()
            .collect())
    }

    /// Read authoritative committed bytes independently of status validity.
    pub(in crate::executor) fn definition_bytes(
        &self,
    ) -> Result<Vec<u8>, crate::executor::state::contracts::StateError> {
        super::snapshot::read(self.store.as_ref())
    }

    /// Decode the current authoritative committed definition without runtime setup.
    pub fn definition_snapshot(&self) -> Result<StaticDefinition, DefinitionSnapshotError> {
        super::snapshot::load(self.store.as_ref())
    }

    /// Read a fresh tree and checked marker presence from the selected backing.
    /// Only confirmed absence permits orphan classification; probe errors retain running.
    pub fn active_invocations(&self) -> Vec<ActiveInvocation> {
        super::status::active_invocations(
            &super::raw_checkpoint(self.store.as_ref()),
            self.store.as_ref(),
        )
    }

    /// Read current native accounting without recovery, writes, or runtime initialization.
    /// Accounting errors retain typed request conflicts and underlying storage failures.
    pub fn usage_ledger(&self) -> Result<UsageLedger, AccountingError> {
        super::usage_ledger(self.store.as_ref())
    }

    /// Return the status snapshot taken at open, including display-only locations
    /// and current-attempt bail details.
    pub fn status_view(self) -> S {
        self.status
    }
}

pub(super) fn persisted_status(
    id: &str,
    store: &dyn StateStore,
    tree: &Map<String, Value>,
) -> GremlinStatus {
    let mut status = GremlinStatus::persisted(id, tree, store);
    status.project_root = project_root_from_tree(tree);
    status.bail_info = super::stage_errors::current(store);
    status
}

pub(super) fn project_root_from_tree(tree: &Map<String, Value>) -> PathBuf {
    let recorded = str_field(tree, "project_root");
    if recorded.is_empty() {
        config::project_root()
    } else {
        PathBuf::from(recorded)
    }
}

type OpenedRunState = (
    GremlinId,
    Box<dyn StateStore + Send + Sync>,
    Map<String, Value>,
);

pub(super) fn open_run_state(id: &str) -> Result<OpenedRunState, RunError> {
    let gremlin_id = validate_gremlin_id(id).map_err(RunError::Message)?;
    let store = super::discovery::required(gremlin_id.as_str())?;
    let tree = history::materialize(store.as_ref());
    validate_state_tree(gremlin_id.as_str(), store.as_ref(), &tree)?;
    Ok((gremlin_id, store, tree))
}

fn validate_state_tree(
    id: &str,
    store: &dyn StateStore,
    tree: &Map<String, Value>,
) -> Result<(), RunError> {
    if tree.is_empty() {
        let checkpoint = store.read_checkpoint().map_err(|error| {
            RunError::Message(format!("failed to read run state for {id:?}: {error}"))
        })?;
        let value: Value = serde_json::from_slice(checkpoint.bytes()).map_err(|error| {
            RunError::Message(format!("invalid run state JSON for {id:?}: {error}"))
        })?;
        let detail = if value.is_object() {
            "run state must be a non-empty JSON object"
        } else {
            "run state must be a JSON object"
        };
        return Err(RunError::Message(format!("{detail} for {id:?}")));
    }
    Ok(())
}
