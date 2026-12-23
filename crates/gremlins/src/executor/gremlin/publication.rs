//! Complete live checkpoint planning on the worker's exact retained backing.
//! Seal the original raw version and deferred selection before applying any edits;
//! replacement immutable bytes cannot supply or repair either protected input.
use serde_json::{Map, Value};

use crate::executor::state::{
    self,
    contracts::{
        CheckpointWrite, DurableCheckpointReplacement, ImmutableEntry, ReservedDeletion, StateStore,
    },
};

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
    let (mut destination, predecessor) =
        super::Gremlin::decode_live_predecessor(&snapshot).map_err(|error| error.to_string())?;
    destination.extend(fields.clone());
    let payload = bytes
        .map(|bytes| {
            let id = prepare_revision(&mut destination, bytes, metadata)?;
            Ok::<_, String>(ImmutableEntry::new(id, bytes.to_vec()))
        })
        .transpose()?;
    insert_publication_id(&mut destination)?;
    let replacement = DurableCheckpointReplacement::new(
        predecessor,
        serde_json::to_vec(&destination).map_err(|error| error.to_string())?,
        payload,
        deletion,
    );
    let publication = store
        .begin_durable_replacement(&replacement)
        .map_err(|error| error.to_string())?;
    match super::Gremlin::publish_durable(publication).map_err(|error| error.to_string())? {
        CheckpointWrite::Applied => Ok(()),
        CheckpointWrite::Conflict => Err(
            "resume conflict: checkpoint changed, a newer attempt exists or recovery is pending"
                .into(),
        ),
    }
}

pub(super) fn insert_publication_id(state: &mut Map<String, Value>) -> Result<(), String> {
    state.insert(
        crate::executor::protected_publication::PUBLICATION_ID.into(),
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
