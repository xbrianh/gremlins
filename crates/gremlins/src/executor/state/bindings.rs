//! Backend-independent rules for effective registry bindings.
use super::contracts::{DuplicateArtifact, StateError};
use serde_json::{Map, Value};
use std::collections::HashMap;

pub(super) const OUTPUTS: &str = "published_outputs";

pub(super) type EditPlan = (Vec<u8>, Option<Map<String, Value>>);

/// Returns true for an insertion, false for an already identical binding.
pub(super) fn bind(
    registry: &mut HashMap<String, String>,
    key: &str,
    incoming: &str,
) -> Result<bool, StateError> {
    if let Some(existing) = registry.get(key) {
        if existing == incoming {
            return Ok(false);
        }
        return Err(StateError::Other(
            DuplicateArtifact {
                key: key.to_owned(),
                existing: existing.clone(),
                incoming: incoming.to_owned(),
            }
            .to_string(),
        ));
    }
    registry.insert(key.to_owned(), incoming.to_owned());
    Ok(true)
}

pub(super) fn merge_outputs(state: &Map<String, Value>, registry: &mut HashMap<String, String>) {
    if let Some(outputs) = state.get(OUTPUTS).and_then(Value::as_object) {
        for (key, value) in outputs {
            if let Some(path) = value.as_str() {
                registry.insert(key.clone(), path.to_owned());
            } else if value.is_null() {
                registry.remove(key);
            }
        }
    }
}

pub(super) fn plan_edit(
    mut registry: HashMap<String, String>,
    mut state: Map<String, Value>,
    apply: impl FnOnce(&mut HashMap<String, String>) -> Result<(), StateError>,
) -> Result<EditPlan, StateError> {
    merge_outputs(&state, &mut registry);
    apply(&mut registry)?;
    let checkpoint = reconcile_outputs(&mut state, &registry).then_some(state);
    let base: Map<String, Value> = registry
        .into_iter()
        .map(|(key, value)| (key, Value::String(value)))
        .collect();
    Ok((serde_json::to_vec(&base)?, checkpoint))
}

fn reconcile_outputs(state: &mut Map<String, Value>, registry: &HashMap<String, String>) -> bool {
    let Some(outputs) = state.get_mut(OUTPUTS).and_then(Value::as_object_mut) else {
        return false;
    };
    for (key, value) in outputs.iter_mut() {
        // Tombstones prevent stale registry snapshots from resurrecting deletions.
        *value = registry
            .get(key)
            .cloned()
            .map(Value::String)
            .unwrap_or(Value::Null);
    }
    true
}

pub(in crate::executor) fn plan_publication(
    state: &mut Map<String, Value>,
    mut registry: HashMap<String, String>,
    staged: Vec<(String, Option<String>, String, String)>,
) -> Result<Map<String, Value>, StateError> {
    merge_outputs(state, &mut registry);
    let mut accepted = Map::new();
    for (primary, alias, source, destination) in staged {
        if let Some(alias) = alias {
            if registry.contains_key(&primary) || accepted.contains_key(&primary) {
                continue;
            }
            accepted.insert(primary.clone(), Value::String(destination.clone()));
            if alias != primary && !registry.contains_key(&alias) && !accepted.contains_key(&alias)
            {
                accepted.insert(alias, Value::String(destination));
            }
        } else {
            // Primitive duplicates are checked against the pre-batch bindings only.
            if let Some(existing) = registry.get(&primary) {
                return Err(StateError::Other(
                    DuplicateArtifact {
                        key: primary,
                        existing: existing.clone(),
                        incoming: source,
                    }
                    .to_string(),
                ));
            }
            accepted.insert(primary, Value::String(destination));
        }
    }
    let published = state
        .entry(OUTPUTS)
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| StateError::Other("invalid published output map".into()))?;
    published.extend(accepted.clone());
    Ok(accepted)
}
