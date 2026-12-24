//! Durable checkpoint publication and crash recovery on the worker's exact
//! retained backing. The caller holds the run's ID lock.
use serde_json::{Map, Value};

use super::definition_read::DefinitionReadError;
use crate::executor::state::{
    self,
    contracts::{
        CheckpointRecovery, CheckpointWrite, DurableCheckpointReplacement, DurableWrite,
        ImmutableEntry, LockedNamespace, PendingRecovery, RecoverySettlement, ReservedDeletion,
        StateError, StateStore,
    },
};

pub(in crate::executor) const PUBLICATION_ID: &str = "resume_publication_id";

pub(in crate::executor) fn initialize(store: &dyn StateStore, bytes: &[u8]) -> Result<(), String> {
    super::Gremlin::recover_checkpoint(store).map_err(|error| error.to_string())?;
    publish(store, None, &Map::new(), Some(bytes), &Map::new(), None)
}

pub(in crate::executor) fn refresh(
    store: &dyn StateStore,
    expected: &Map<String, Value>,
    bytes: &[u8],
) -> Result<(), String> {
    publish(
        store,
        Some(expected),
        &Map::new(),
        Some(bytes),
        &Map::new(),
        None,
    )
}

pub(in crate::executor) fn resume(
    store: &dyn StateStore,
    expected: &Map<String, Value>,
    fields: &Map<String, Value>,
    bytes: Option<&[u8]>,
    metadata: &Map<String, Value>,
) -> Result<(), String> {
    super::Gremlin::recover_checkpoint(store).map_err(|error| error.to_string())?;
    publish(
        store,
        Some(expected),
        fields,
        bytes,
        metadata,
        Some(ReservedDeletion::SLOT_0),
    )
}

fn publish(
    store: &dyn StateStore,
    expected: Option<&Map<String, Value>>,
    fields: &Map<String, Value>,
    bytes: Option<&[u8]>,
    metadata: &Map<String, Value>,
    deletion: Option<ReservedDeletion>,
) -> Result<(), String> {
    let snapshot = if let Some(expected) = expected {
        let (snapshot, projection) =
            super::history::read_planning_pair(store).map_err(|error| error.to_string())?;
        if expected != &projection {
            return Err("resume conflict: state changed since planning".into());
        }
        snapshot
    } else {
        store.read_checkpoint().map_err(|error| error.to_string())?
    };
    let mut destination = snapshot
        .decode_object()
        .map_err(|error| error.to_string())?;
    let predecessor = predecessor(&destination)?;
    destination.extend(fields.clone());
    let payload = bytes
        .map(|bytes| {
            let id = prepare_revision(&mut destination, bytes, metadata)?;
            Ok::<_, String>(ImmutableEntry::new(id, bytes.to_vec()))
        })
        .transpose()?;
    insert_publication_id(&mut destination)?;
    let replacement = DurableCheckpointReplacement::new(
        snapshot.version().clone(),
        predecessor,
        serde_json::to_vec(&destination).map_err(|error| error.to_string())?,
        payload,
        deletion,
    );
    let written = store
        .replace_checkpoint_durably(&replacement)
        .map_err(|error| error.to_string())?;
    match written {
        DurableWrite::Written(CheckpointWrite::Applied) => Ok(()),
        DurableWrite::Written(CheckpointWrite::Conflict) => {
            Err("resume conflict: checkpoint changed or recovery is pending".into())
        }
        DurableWrite::FailedPrecommit(error) => {
            Err(match super::Gremlin::recover_checkpoint(store) {
                Ok(_) => format!("failed to publish resume state: {error}"),
                Err(recovery) => {
                    format!("failed to publish resume state: {error}; recovery failed: {recovery}")
                }
            })
        }
    }
}

/// The committed definition revision a publication must preserve.
pub(super) fn predecessor(raw: &Map<String, Value>) -> Result<Option<String>, String> {
    match raw.get("definition_revision") {
        Some(Value::String(id)) => Ok(Some(id.clone())),
        Some(_) => Err(DefinitionReadError::InvalidRevision.to_string()),
        None => Ok(None),
    }
}

impl super::Gremlin {
    /// Settle any journal a crashed or failed durable publication left behind.
    pub(in crate::executor) fn recover_checkpoint(
        store: &dyn StateStore,
    ) -> Result<CheckpointRecovery, StateError> {
        let Some(pending) = store.read_recovery()? else {
            return Ok(CheckpointRecovery::Clean);
        };
        store.settle_recovery(settlement(pending)?)?;
        Ok(CheckpointRecovery::Recovered)
    }

    /// Recover, then capture the backing as a successor source.
    pub(in crate::executor) async fn acquire_namespace(
        store: &dyn StateStore,
    ) -> Result<Box<dyn LockedNamespace + '_>, StateError> {
        Self::recover_checkpoint(store)?;
        store.lock_namespace().await
    }
}

pub(super) fn settlement(pending: PendingRecovery) -> Result<RecoverySettlement, StateError> {
    let target = match pending.current {
        None => serde_json::from_str(&pending.target)
            .map_err(|error| StateError::Other(error.to_string()))?,
        Some(current) => match compared_target(&current, &pending.target)? {
            Some(target) => target,
            None => return Ok(RecoverySettlement::Unmatched),
        },
    };
    Ok(RecoverySettlement::Committed {
        revision: recovery_revision(&target)?,
    })
}

fn indeterminate(evidence: &str, cause: impl std::fmt::Display) -> StateError {
    StateError::Other(format!(
        "resume recovery indeterminate: {evidence}: {cause}"
    ))
}

fn compared_target(current: &[u8], target: &str) -> Result<Option<Map<String, Value>>, StateError> {
    let current: Map<String, Value> = serde_json::from_slice(current)
        .map_err(|error| indeterminate("invalid current checkpoint object", error))?;
    let target: Map<String, Value> = serde_json::from_str(target)
        .map_err(|error| indeterminate("invalid journal target object", error))?;
    let target_id = target
        .get(PUBLICATION_ID)
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or_else(|| {
            indeterminate(
                "invalid journal target publication ID",
                "expected a nonempty string",
            )
        })?;
    let matched = match current.get(PUBLICATION_ID) {
        None => false,
        Some(Value::String(id)) if !id.is_empty() => id == target_id,
        Some(_) => {
            return Err(indeterminate(
                "invalid current checkpoint publication ID",
                "expected a nonempty string",
            ))
        }
    };
    Ok(matched.then_some(target))
}

fn recovery_revision(target: &Map<String, Value>) -> Result<Option<String>, StateError> {
    match target.get("definition_revision") {
        None => Ok(None),
        Some(Value::String(id))
            if id.len() == 32 && id.bytes().all(|byte| byte.is_ascii_hexdigit()) =>
        {
            Ok(Some(id.clone()))
        }
        Some(_) => Err(StateError::Other(
            "invalid definition revision in recovery journal".into(),
        )),
    }
}

pub(super) fn insert_publication_id(state: &mut Map<String, Value>) -> Result<(), String> {
    state.insert(
        PUBLICATION_ID.into(),
        Value::String(state::secure_token_hex(16).map_err(|e| e.to_string())?),
    );
    Ok(())
}

pub(super) fn prepare_revision(
    state: &mut Map<String, Value>,
    bytes: &[u8],
    metadata: &Map<String, Value>,
) -> Result<String, String> {
    let prepared = prepare(state, bytes, metadata);
    let id = state::secure_token_hex(16).map_err(|e| e.to_string())?;
    append(state, id.clone(), &prepared)?;
    Ok(id)
}

fn prepare(
    state: &Map<String, Value>,
    bytes: &[u8],
    metadata: &Map<String, Value>,
) -> Map<String, Value> {
    let mut entry = metadata.clone();
    let snapshot = crate::definition::r#static::expanded::parse_expanded_json(bytes).ok();
    let selection = snapshot.as_ref().and_then(|value| {
        value
            .get("resolved_model_selection")
            .or_else(|| value.get("launch_model_selection"))
    });
    entry.entry("requested_selection").or_insert_with(|| {
        selection
            .and_then(|value| value.get("requested"))
            .cloned()
            .or_else(|| state.get("model_override").cloned())
            .unwrap_or(Value::Null)
    });
    if let Some(resolved) = selection.cloned().or_else(|| {
        snapshot
            .as_ref()
            .and_then(|value| value.get("default_model"))
            .cloned()
    }) {
        entry.entry("resolved_selection").or_insert(resolved);
    }
    entry
}

fn append(
    state: &mut Map<String, Value>,
    id: String,
    metadata: &Map<String, Value>,
) -> Result<(), String> {
    let mut entry = metadata.clone();
    entry.insert("id".into(), Value::String(id.clone()));
    entry.insert(
        "predecessor".into(),
        state
            .get("definition_revision")
            .cloned()
            .unwrap_or(Value::Null),
    );
    entry.insert(
        "attempt".into(),
        state.get("attempt").cloned().unwrap_or(Value::Null),
    );
    entry.insert("timestamp".into(), Value::String(state::now_iso()));
    state
        .entry("definition_history")
        .or_insert_with(|| Value::Array(Vec::new()))
        .as_array_mut()
        .ok_or("invalid definition history")?
        .push(Value::Object(entry));
    state.insert("definition_revision".into(), Value::String(id));
    Ok(())
}
