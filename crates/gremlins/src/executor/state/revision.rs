//! Shared immutable revision creation and opaque history publication.
use std::fs;
use std::path::Path;

use serde_json::{Map, Value};

use super::durable::{stage, sync_dir};

pub(super) const PUBLICATION_ID: &str = "resume_publication_id";

pub(in crate::executor) fn insert_publication_id(
    state: &mut Map<String, Value>,
) -> Result<(), String> {
    state.insert(
        PUBLICATION_ID.into(),
        Value::String(super::secure_token_hex(16).map_err(|e| e.to_string())?),
    );
    Ok(())
}

pub(super) fn archive(dir: &Path, id: &str, bytes: &[u8]) -> Result<(), String> {
    let name = super::blob_names::definition_archive_name(id)?;
    let revisions = dir.join("definition-revisions");
    fs::create_dir_all(&revisions).map_err(|e| e.to_string())?;
    stage(&revisions, bytes)?
        .persist_noclobber(dir.join(name))
        .map_err(|e| e.to_string())?;
    sync_dir(&revisions)?;
    sync_dir(dir)?;
    Ok(())
}

pub(in crate::executor) fn prepare_revision(
    state: &mut Map<String, Value>,
    bytes: &[u8],
    metadata: &Map<String, Value>,
) -> Result<String, String> {
    let prepared = prepare(state, bytes, metadata);
    let id = super::secure_token_hex(16).map_err(|e| e.to_string())?;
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
    entry.insert("timestamp".into(), Value::String(super::now_iso()));
    state
        .entry("definition_history")
        .or_insert_with(|| Value::Array(Vec::new()))
        .as_array_mut()
        .ok_or("invalid definition history")?
        .push(Value::Object(entry));
    state.insert("definition_revision".into(), Value::String(id));
    Ok(())
}
