use super::contracts::{ReservedBlob, StateError, StateStore, TOKEN_USAGE_JSONL};
use std::path::Path;

pub(super) const CHECKPOINT: &str = "state.json";
pub(super) const REGISTRY: &str = "registry.json";

pub(in crate::executor) fn checkpoint_entry_present(store: &dyn StateStore) -> bool {
    store.exists(CHECKPOINT)
}

pub(in crate::executor) fn read_checkpoint_bytes(
    store: &dyn StateStore,
) -> Result<Vec<u8>, StateError> {
    store.read_blob(CHECKPOINT)
}

/// An opaque diagnostic address constructed from an executor-selected suffix.
pub(in crate::executor) struct DiagnosticSlot(String);

impl DiagnosticSlot {
    pub(in crate::executor) fn new(suffix: &str) -> Self {
        Self(format!("bail_{suffix}.json"))
    }

    pub(super) fn blob_name(&self) -> &str {
        &self.0
    }

    pub(in crate::executor) fn read(&self, store: &dyn StateStore) -> Result<Vec<u8>, StateError> {
        store.read_blob(&self.0)
    }

    pub(in crate::executor) fn publish_if_absent(
        &self,
        store: &dyn StateStore,
        bytes: &[u8],
    ) -> Result<bool, StateError> {
        store.publish_blob_if_absent(&self.0, bytes)
    }

    pub(in crate::executor) fn delete(&self, store: &dyn StateStore) -> Result<(), StateError> {
        store.delete_blob(&self.0)
    }
}

pub(super) fn replacement_blob_name(blob: ReservedBlob) -> Result<&'static str, StateError> {
    if blob == ReservedBlob::SLOT_0 {
        Ok("usage_checkpoint.json")
    } else if blob == ReservedBlob::SLOT_1 {
        Ok(TOKEN_USAGE_JSONL)
    } else {
        Err(StateError::Other(
            "unknown reserved replacement blob".into(),
        ))
    }
}

/// Reserved storage remains readable, but generic mutation must not bypass its locks.
pub(super) fn validate_blob_write_name(name: &str) -> Result<(), StateError> {
    validate_blob_name(name)?;
    let reserved = super::history::journal_name(super::history::JOURNAL_SLOT)?;
    let mut components = Path::new(name)
        .components()
        .filter(|component| !matches!(component, std::path::Component::CurDir));
    if let Some(first) = components
        .next()
        .and_then(|component| component.as_os_str().to_str())
    {
        let kind = if first.eq_ignore_ascii_case(reserved) {
            Some("stream")
        } else if first.eq_ignore_ascii_case(REGISTRY) {
            Some("registry")
        } else {
            None
        };
        if let Some(kind) = kind {
            return Err(StateError::Other(format!(
                "reserved {kind} cannot be mutated as a blob: {name:?}"
            )));
        }
    }
    Ok(())
}

pub(super) fn validate_blob_name(name: &str) -> Result<(), StateError> {
    if name.contains("..")
        || name.starts_with('/')
        || name.contains('\0')
        || Path::new(name).components().any(|component| {
            matches!(
                component,
                std::path::Component::Prefix(_) | std::path::Component::RootDir
            )
        })
    {
        return Err(StateError::Other(format!(
            "invalid blob name {name:?}: traversal or absolute path rejected"
        )));
    }
    Ok(())
}
