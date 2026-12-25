use super::contracts::{ReservedBlob, StateError, StateStore, TOKEN_USAGE_JSONL};
use std::path::Path;

pub(super) const CHECKPOINT: &str = "state.json";
pub(super) const REGISTRY: &str = "registry.json";

pub(in crate::executor) fn checkpoint_entry_present(store: &dyn StateStore) -> bool {
    store.exists(CHECKPOINT)
}

/// Remove the checkpoint around its writer lock, for loss scenarios only.
#[cfg(test)]
pub(in crate::executor) fn delete_checkpoint(store: &dyn StateStore) -> Result<(), StateError> {
    damaging(|| store.delete_blob(CHECKPOINT))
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

const USAGE_CHECKPOINT: &str = "usage_checkpoint.json";

pub(super) fn replacement_blob_name(blob: ReservedBlob) -> Result<&'static str, StateError> {
    if blob == ReservedBlob::USAGE_CHECKPOINT {
        Ok(USAGE_CHECKPOINT)
    } else if blob == ReservedBlob::USAGE_ROWS {
        Ok(TOKEN_USAGE_JSONL)
    } else {
        Err(StateError::Other(
            "unknown reserved replacement blob".into(),
        ))
    }
}

#[cfg(test)]
thread_local! {
    static DAMAGE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Run `edit` with generic blob mutation admitted on checkpoint entries, for
/// damage and loss scenarios only.
#[cfg(test)]
pub(super) fn damaging<R>(edit: impl FnOnce() -> R) -> R {
    DAMAGE.set(true);
    let result = edit();
    DAMAGE.set(false);
    result
}

fn damage_admitted() -> bool {
    #[cfg(test)]
    return DAMAGE.get();
    #[cfg(not(test))]
    false
}

/// Reserved storage remains readable, but generic mutation must not bypass its locks.
pub(super) fn validate_blob_write_name(name: &str) -> Result<(), StateError> {
    validate_blob_name(name)?;
    let reserved = super::history::journal_name(super::contracts::ReservedStream::JOURNAL)?;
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
        } else if [CHECKPOINT, USAGE_CHECKPOINT, TOKEN_USAGE_JSONL]
            .iter()
            .any(|entry| first.eq_ignore_ascii_case(entry))
            && !damage_admitted()
        {
            Some("checkpoint entry")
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
