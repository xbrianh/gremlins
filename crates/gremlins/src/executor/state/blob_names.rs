use super::contracts::{ReservedBlob, StateError, StateStore, TOKEN_USAGE_JSONL};
use std::path::Path;

pub(super) const REGISTRY: &str = "registry.json";

pub(in crate::executor) fn checkpoint_entry_present(store: &dyn StateStore) -> bool {
    store.exists("state.json")
}

fn stage_error_name(suffix: &str) -> String {
    format!("bail_{suffix}.json")
}

pub(in crate::executor) fn read_stage_error_bytes(
    store: &dyn StateStore,
    suffix: &str,
) -> Result<Vec<u8>, StateError> {
    store.read_blob(&stage_error_name(suffix))
}

pub(in crate::executor) fn publish_stage_error_bytes(
    store: &dyn StateStore,
    suffix: &str,
    bytes: &[u8],
) -> Result<bool, StateError> {
    store.publish_blob_if_absent(&stage_error_name(suffix), bytes)
}

pub(in crate::executor) fn delete_stage_error_bytes(
    store: &dyn StateStore,
    suffix: &str,
) -> Result<(), StateError> {
    store.delete_blob(&stage_error_name(suffix))
}

/// Check the editable alias is readable without using it as a definition.
pub(in crate::executor) fn definition_alias_present(
    store: &dyn StateStore,
) -> Result<bool, StateError> {
    match store.read_blob("definition.json") {
        Ok(_) => Ok(true),
        Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

pub(super) fn definition_archive_name(id: &str) -> Result<String, String> {
    if id.is_empty() || !id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') {
        return Err("invalid definition revision ID".into());
    }
    Ok(format!("definition-revisions/{id}.json"))
}

/// Read one immutable archive without selecting an active revision or mutating storage.
pub(in crate::executor) fn read_definition_archive(
    store: &dyn StateStore,
    id: &str,
) -> Result<Vec<u8>, String> {
    store
        .read_blob(&definition_archive_name(id)?)
        .map_err(|error| error.to_string())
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
