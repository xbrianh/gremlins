//! Backend-independent rules for effective registry bindings.
use serde_json::{Map, Value};
use std::collections::HashMap;

pub(in crate::executor) const OUTPUTS: &str = "published_outputs";

pub(in crate::executor) fn merge_outputs(
    state: &Map<String, Value>,
    registry: &mut HashMap<String, String>,
) {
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
