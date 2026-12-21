use super::contracts::{ReservedBlob, StateError, TOKEN_USAGE_JSONL};
use std::path::Path;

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

/// Reserved streams remain readable, but generic mutation must not bypass CAS.
pub(super) fn validate_blob_write_name(name: &str) -> Result<(), StateError> {
    validate_blob_name(name)?;
    let reserved = super::history::journal_name(super::history::JOURNAL_SLOT)?;
    let mut components = Path::new(name)
        .components()
        .filter(|component| !matches!(component, std::path::Component::CurDir));
    if components.next().is_some_and(|component| {
        component
            .as_os_str()
            .to_str()
            .is_some_and(|name| name.eq_ignore_ascii_case(reserved))
    }) {
        return Err(StateError::Other(format!(
            "reserved stream cannot be mutated as a blob: {name:?}"
        )));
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
