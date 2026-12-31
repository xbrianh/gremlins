//! Read-only access to a selected run backing, using async storage reads.

use super::{
    validate_gremlin_id, ActiveInvocation, DefinitionSnapshotError, GremlinId, GremlinStatus,
    UsageLedger,
};
use crate::definition::StaticDefinition;
use crate::executor::accounting::AccountingError;
use crate::executor::state;
use crate::executor::state::contracts::{ArtifactRead, StateError, StateStore, StreamReader};
use crate::executor::RunError;
use serde_json::{Map, Value};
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
    pub async fn from(id: &str) -> Result<Self, RunError> {
        let (id, store, _, tree) = open_run_state(id).await?;
        let status = persisted_status(id.as_str(), store.as_ref(), &tree).await?;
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
    pub(in crate::executor) async fn project(self) -> GremlinView<Result<GremlinStatus, RunError>> {
        let Self { id, store } = self;
        let status = async {
            let tree = super::strict_checkpoint(store.as_ref()).await?;
            validate_state_tree(id.as_str(), &tree)?;
            Ok(GremlinStatus::live(id.as_str(), &tree, store.as_ref()).await?)
        }
        .await;
        GremlinView { id, store, status }
    }
}

impl GremlinView<Result<GremlinStatus, RunError>> {
    /// Resolve persisted existence independently of status validity.
    pub async fn persisted(id: &str) -> Result<Option<Self>, RunError> {
        let id = validate_gremlin_id(id).map_err(RunError::Message)?;
        let Some(store) = super::discovery::optional(id.as_str()).await? else {
            return Ok(None);
        };
        let status = async {
            let tree = super::strict_checkpoint(store.as_ref()).await?;
            validate_state_tree(id.as_str(), &tree)?;
            Ok(persisted_status(id.as_str(), store.as_ref(), &tree).await?)
        }
        .await;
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

    /// Open the live, seekable run log, or return `None` before its first write.
    /// A removed run returns a run-state error instead.
    pub async fn open_log(&self) -> Result<Option<StreamReader>, StateError> {
        let store = self.store.clone();
        let probe = tokio::task::spawn_blocking(move || {
            StreamReader::new(store, crate::executor::run_log::RUN_LOG)
        })
        .await
        .map_err(|error| StateError::Other(format!("run log probe failed: {error}")))?;
        match probe {
            Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                if state::checkpoint_entry_present(self.store.as_ref()).await? {
                    Ok(None)
                } else {
                    Err(StateError::Other("run state no longer exists".into()))
                }
            }
            result => result.map(Some),
        }
    }

    /// Read the finished marker live, never the open-time status.
    /// Once present, all run-owned streams are complete and the exit code is set.
    pub async fn is_finished(&self) -> Result<bool, StateError> {
        super::is_finished(self.store.as_ref()).await
    }

    /// Read the current persisted exit code, not the open-time status.
    pub async fn exit_code(&self) -> Result<Option<i32>, StateError> {
        super::exit_code(self.store.as_ref()).await
    }

    /// Read current parallel-group occurrences at their structural stage paths.
    pub async fn parallel_tries(&self) -> Result<Option<Vec<super::ParallelTry>>, RunError> {
        Ok(super::progress::parallel_tries(
            &self.validated_checkpoint().await?,
        ))
    }

    async fn validated_checkpoint(&self) -> Result<Map<String, Value>, RunError> {
        let tree = super::strict_checkpoint(self.store.as_ref()).await?;
        validate_state_tree(self.id.as_str(), &tree)?;
        Ok(tree)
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
    pub(in crate::executor) async fn definition_bytes(
        &self,
    ) -> Result<Vec<u8>, crate::executor::state::contracts::StateError> {
        super::snapshot::read(self.store.as_ref()).await
    }

    /// Decode the current authoritative committed definition without runtime setup.
    pub async fn definition_snapshot(&self) -> Result<StaticDefinition, DefinitionSnapshotError> {
        super::snapshot::load(self.store.as_ref()).await
    }

    /// Read current active invocations, preserving checkpoint and marker lookup failures.
    pub async fn active_invocations(&self) -> Result<Vec<ActiveInvocation>, RunError> {
        let tree = self.validated_checkpoint().await?;
        Ok(super::status::active_invocations(&tree, self.store.as_ref()).await?)
    }

    /// Read current native accounting without recovery, writes, or runtime initialization.
    /// Accounting errors retain typed request conflicts and underlying storage failures.
    pub async fn usage_ledger(&self) -> Result<UsageLedger, AccountingError> {
        super::usage_ledger(self.store.clone()).await
    }

    /// Return the status snapshot taken at open, including display-only locations
    /// and current-attempt bail details.
    pub fn status_view(self) -> S {
        self.status
    }
}

pub(super) async fn persisted_status(
    id: &str,
    store: &dyn StateStore,
    tree: &Map<String, Value>,
) -> Result<GremlinStatus, StateError> {
    GremlinStatus::persisted(id, tree, store).await
}

type OpenedRunState = (
    GremlinId,
    Box<dyn StateStore + Send + Sync>,
    (state::Namespace, String),
    Map<String, Value>,
);

pub(super) async fn open_run_state(id: &str) -> Result<OpenedRunState, RunError> {
    let gremlin_id = validate_gremlin_id(id).map_err(RunError::Message)?;
    let (store, location) = super::discovery::required_location(gremlin_id.as_str()).await?;
    let tree = super::strict_checkpoint(store.as_ref()).await?;
    validate_state_tree(gremlin_id.as_str(), &tree)?;
    Ok((gremlin_id, store, location, tree))
}

fn validate_state_tree(id: &str, tree: &Map<String, Value>) -> Result<(), RunError> {
    if tree.is_empty() {
        return Err(RunError::Message(format!(
            "run state must be a non-empty JSON object for {id:?}"
        )));
    }
    Ok(())
}
