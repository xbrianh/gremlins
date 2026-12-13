//! Shared run usage snapshots for accounting, events, and status readers.

use serde_json::{Map, Value};

/// Recorded run usage. Missing or invalid totals remain unknown, not zero.
#[derive(Debug, Clone, Copy, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RunUsage {
    /// Number of accepted native accounting records.
    pub revision: u64,
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub reasoning_tokens: Option<u64>,
    pub cached_input_tokens: Option<u64>,
    pub cache_creation_input_tokens: Option<u64>,
    pub turns: Option<u64>,
    pub cost_usd: Option<f64>,
}

impl RunUsage {
    pub(crate) fn from_tree(tree: &Map<String, Value>) -> Self {
        let tokens = tree.get("token_usage").and_then(Value::as_object);
        let count = |key| tokens?.get(key)?.as_u64();
        Self {
            revision: tree
                .get("usage_revision")
                .and_then(Value::as_u64)
                .unwrap_or(0),
            prompt_tokens: count("prompt_tokens"),
            completion_tokens: count("completion_tokens"),
            reasoning_tokens: count("reasoning_tokens"),
            cached_input_tokens: count("cached_input_tokens"),
            cache_creation_input_tokens: count("cache_creation_input_tokens"),
            turns: count("turns"),
            cost_usd: tree.get("total_cost_usd").and_then(Value::as_f64),
        }
    }
}
