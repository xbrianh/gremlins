use super::contracts::{StateError, StateStore, HISTORY_STREAM};
use std::path::Path;

pub(super) const CHECKPOINT: &str = "state.json";

pub async fn checkpoint_entry_present(store: &dyn StateStore) -> Result<bool, StateError> {
    store.exists(CHECKPOINT).await
}

/// Remove the checkpoint around its writer lock, for loss scenarios only.
#[cfg(any(test, feature = "test-support"))]
pub async fn delete_checkpoint(store: &dyn StateStore) -> Result<(), StateError> {
    DAMAGE_SCOPE.scope((), store.delete_blob(CHECKPOINT)).await
}

#[cfg(any(test, feature = "test-support"))]
tokio::task_local! {
    static DAMAGE_SCOPE: ();
}

#[cfg(any(test, feature = "test-support"))]
pub(super) fn with_damage_context<T, R>(job: impl FnOnce(&T) -> R) -> impl FnOnce(&T) -> R {
    let admitted = damage_admitted();
    move |arg| {
        if admitted {
            DAMAGE_SCOPE.sync_scope((), || job(arg))
        } else {
            job(arg)
        }
    }
}

fn damage_admitted() -> bool {
    #[cfg(any(test, feature = "test-support"))]
    return DAMAGE_SCOPE.try_with(|()| ()).is_ok();
    #[cfg(not(any(test, feature = "test-support")))]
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
