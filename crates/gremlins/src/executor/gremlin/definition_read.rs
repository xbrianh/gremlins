//! Read a run's authoritative committed definition without loading its runtime.
use crate::executor::state::contracts::StateStore;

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
    let snapshot = store.state_tree();
    match snapshot.get("definition_revision") {
        Some(revision) => {
            let revision = revision
                .as_str()
                .ok_or(DefinitionReadError::InvalidRevision)?;
            store
                .read_definition_revision(revision)
                .map_err(DefinitionReadError::Revision)
        }
        None => Err(DefinitionReadError::MissingRevision),
    }
}
