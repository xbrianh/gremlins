//! Conditional checkpoint edits: read, change, replace, and retry on a version conflict.
use serde_json::{Map, Value};

use gremlins_state::contracts::{CheckpointAppend, CheckpointWrite, StateError, StateStore};

/// What an edit decided for one freshly read checkpoint.
pub(super) enum Change<T> {
    /// Leave the checkpoint unchanged.
    Keep(T),
    /// Publish the edited checkpoint.
    Write(T),
    /// Append to the reserved history stream, then publish the edited checkpoint.
    Append(T, CheckpointAppend),
}

/// Apply `edit` to the current checkpoint and publish the result conditionally.
/// A version conflict rereads and applies `edit` again; every other error returns.
pub(super) async fn edit_checkpoint<T, E: From<StateError>>(
    store: &(impl StateStore + ?Sized),
    mut edit: impl FnMut(&mut Map<String, Value>) -> Result<Change<T>, E>,
) -> Result<T, E> {
    loop {
        if let Some(value) = try_edit_checkpoint(store, &mut edit).await? {
            return Ok(value);
        }
    }
}

/// Attempt one conditional edit; only a definitive version conflict returns `None`.
pub(super) async fn try_edit_checkpoint<T, E: From<StateError>>(
    store: &(impl StateStore + ?Sized),
    edit: impl FnOnce(&mut Map<String, Value>) -> Result<Change<T>, E>,
) -> Result<Option<T>, E> {
    let snapshot = store.read_checkpoint().await?;
    let mut tree = snapshot.decode_object()?;
    let (value, append) = match edit(&mut tree)? {
        Change::Keep(value) => return Ok(Some(value)),
        Change::Write(value) => (value, None),
        Change::Append(value, append) => (value, Some(append)),
    };
    let bytes = serde_json::to_vec(&tree).map_err(StateError::from)?;
    let written = match append {
        None => {
            store
                .replace_checkpoint(
                    snapshot.version().clone(),
                    bytes,
                    &crate::executor::gremlin::checkpoint_summary(&tree),
                )
                .await?
        }
        Some(append) => {
            store
                .replace_checkpoint_with_append(
                    snapshot.version().clone(),
                    bytes,
                    &crate::executor::gremlin::checkpoint_summary(&tree),
                    append,
                )
                .await?
        }
    };
    Ok((written == CheckpointWrite::Applied).then_some(value))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::test_harness::GremlinBuilder;
    use gremlins_state::contracts::StateError;

    #[tokio::test]
    async fn a_conflict_reapplies_the_edit_to_the_current_checkpoint() {
        let (_sandbox, worker) = GremlinBuilder::new([]).build().await;
        let store = worker.state.as_ref();
        let snapshot = store.read_checkpoint().await.unwrap();
        let mut calls = 0;
        edit_checkpoint(store, |tree| {
            calls += 1;
            if calls == 1 {
                let mut sibling = snapshot.decode_object()?;
                sibling.insert("sibling".into(), true.into());
                let bytes = serde_json::to_vec(&sibling)?;
                std::thread::scope(|scope| {
                    scope
                        .spawn(|| {
                            tokio::runtime::Builder::new_current_thread()
                                .enable_all()
                                .build()
                                .unwrap()
                                .block_on(store.replace_checkpoint(
                                    snapshot.version().clone(),
                                    bytes,
                                    &crate::executor::gremlin::checkpoint_summary(&sibling),
                                ))
                        })
                        .join()
                        .unwrap()
                })?;
            }
            tree.insert("edited".into(), calls.into());
            Ok::<_, StateError>(Change::Write(()))
        })
        .await
        .unwrap();
        let saved = store
            .read_checkpoint()
            .await
            .unwrap()
            .decode_object()
            .unwrap();
        assert_eq!(
            (saved["sibling"].clone(), saved["edited"].clone()),
            (true.into(), 2.into())
        );
    }
}
