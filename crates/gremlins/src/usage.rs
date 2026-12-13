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
        let count = |key: &str| tokens?.get(key)?.as_u64();
        Self::from_counters(
            tree.get("usage_revision")
                .and_then(Value::as_u64)
                .unwrap_or(0),
            tree.get("total_cost_usd").and_then(Value::as_f64),
            count,
        )
    }

    /// Convert known counters without replacing missing values with zero.
    pub(crate) fn from_counters(
        revision: u64,
        cost_usd: Option<f64>,
        count: impl Fn(&str) -> Option<u64>,
    ) -> Self {
        Self {
            revision,
            prompt_tokens: count("prompt_tokens"),
            completion_tokens: count("completion_tokens"),
            reasoning_tokens: count("reasoning_tokens"),
            cached_input_tokens: count("cached_input_tokens"),
            cache_creation_input_tokens: count("cache_creation_input_tokens"),
            turns: count("turns"),
            cost_usd,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counter_conversion_matches_projection() {
        let tree = serde_json::json!({
            "usage_revision": 7,
            "total_cost_usd": 0.0,
            "token_usage": {
                "prompt_tokens": 0,
                "completion_tokens": 12,
                "reasoning_tokens": 3,
                "cached_input_tokens": 4,
                "cache_creation_input_tokens": 5,
                "turns": 2,
                "unknown": 99
            }
        });
        let counters = tree["token_usage"].as_object().unwrap();
        let usage = RunUsage::from_counters(7, Some(0.0), |key| {
            counters.get(key).and_then(Value::as_u64)
        });
        assert_eq!(usage, RunUsage::from_tree(tree.as_object().unwrap()));
        assert_eq!(
            usage,
            RunUsage {
                revision: 7,
                prompt_tokens: Some(0),
                completion_tokens: Some(12),
                reasoning_tokens: Some(3),
                cached_input_tokens: Some(4),
                cache_creation_input_tokens: Some(5),
                turns: Some(2),
                cost_usd: Some(0.0),
            }
        );
    }

    #[test]
    fn projection_preserves_unknown_and_invalid_counters() {
        let tree = serde_json::json!({
            "usage_revision": 9,
            "token_usage": {
                "prompt_tokens": "malformed",
                "completion_tokens": 0,
                "reasoning_tokens": -1,
                "cached_input_tokens": null,
                "cache_creation_input_tokens": 1.5,
                "turns": false,
                "unknown": 99
            }
        });
        assert_eq!(
            RunUsage::from_tree(tree.as_object().unwrap()),
            RunUsage {
                revision: 9,
                completion_tokens: Some(0),
                ..RunUsage::default()
            }
        );
    }
}
