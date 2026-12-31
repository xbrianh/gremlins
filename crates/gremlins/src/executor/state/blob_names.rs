use super::contracts::{StateError, StateStore, HISTORY_STREAM};
use std::path::Path;

pub(super) const CHECKPOINT: &str = "state.json";

pub(in crate::executor) async fn checkpoint_entry_present(
    store: &dyn StateStore,
) -> Result<bool, StateError> {
    store.exists(CHECKPOINT).await
}

/// Remove the checkpoint around its writer lock, for loss scenarios only.
#[cfg(test)]
pub(in crate::executor) fn delete_checkpoint(store: &dyn StateStore) -> Result<(), StateError> {
    damaging(|| store.delete_blob(CHECKPOINT))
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
    let mut components = Path::new(name)
        .components()
        .filter(|component| !matches!(component, std::path::Component::CurDir));
    if let Some(first) = components
        .next()
        .and_then(|component| component.as_os_str().to_str())
    {
        let kind = if first.eq_ignore_ascii_case(HISTORY_STREAM) {
            Some("stream")
        } else if first.eq_ignore_ascii_case(CHECKPOINT) && !damage_admitted() {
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
