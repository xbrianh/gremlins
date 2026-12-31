//! The run's definition snapshot, saved at creation.
//! Only a retried fork recreating its child replaces it; ordinary resume never does.
use crate::definition::{DefinitionError, StaticDefinition};
use crate::executor::state::contracts::{StateError, StateStore};

pub(in crate::executor) const DEFINITION: &str = "definition.json";

/// Failure to read or parse a run's definition snapshot.
#[derive(Debug)]
pub enum DefinitionSnapshotError {
    Read(StateError),
    Parse(DefinitionError),
}

impl std::fmt::Display for DefinitionSnapshotError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Read(error) => write!(f, "failed to read definition snapshot: {error}"),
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

/// Write the run's snapshot; a run that already has one is an error.
pub(in crate::executor) async fn save(
    store: &dyn StateStore,
    bytes: &[u8],
) -> Result<(), StateError> {
    if store
        .publish_blob_if_absent(DEFINITION, bytes.to_vec())
        .await?
    {
        Ok(())
    } else {
        Err(StateError::Other(
            "run already has a definition snapshot".into(),
        ))
    }
}

pub(crate) async fn read(store: &dyn StateStore) -> Result<Vec<u8>, StateError> {
    store.read_blob(DEFINITION).await
}

/// Replace the snapshot of a child that a retried fork creates again.
pub(in crate::executor) async fn recreate(
    store: &dyn StateStore,
    bytes: &[u8],
) -> Result<(), StateError> {
    store.delete_blob(DEFINITION).await?;
    save(store, bytes).await
}

impl super::Gremlin {
    pub(super) async fn read_snapshot(&self) -> Result<Vec<u8>, super::RunError> {
        read(self.state.as_ref()).await.map_err(|error| {
            super::RunError::Message(format!("failed to read definition snapshot: {error}"))
        })
    }
}

pub(super) async fn load(
    store: &dyn StateStore,
) -> Result<StaticDefinition, DefinitionSnapshotError> {
    let bytes = read(store).await.map_err(DefinitionSnapshotError::Read)?;
    StaticDefinition::from_expanded_bytes(&bytes).map_err(|error| {
        DefinitionSnapshotError::Parse(DefinitionError::Message(error.to_string()))
    })
}
