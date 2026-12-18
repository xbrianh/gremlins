//! Leaf module shared by the chat request handler and the turn loop:
//! usage accounting and the chat JSON-line envelope.
//!
//! Keeping these in a leaf module lets [`super::turn`] import downward instead
//! of reaching back into its parent, so `chat → turn` stays a one-way edge.
//!
//! [`PromptMsg`] is re-exported from [`super::super::prompt_msg`] so the
//! chat module and [`super::super::chat_handle`] share a neutral prompt type
//! without creating a dependency cycle.

#[cfg(test)]
use serde_json::Value;

#[cfg(test)]
use crate::events::UsageStats;

pub(crate) use super::super::prompt_msg::PromptMsg;

/// Read persisted `state.json.token_usage` as [`UsageStats`].
#[cfg(test)]
pub(crate) fn usage_stats_from_state(value: Option<&Value>) -> UsageStats {
    let obj = value
        .and_then(|v| v.as_object())
        .cloned()
        .unwrap_or_default();
    UsageStats {
        prompt_tokens: obj.get("prompt_tokens").and_then(|v| v.as_u64()),
        completion_tokens: obj.get("completion_tokens").and_then(|v| v.as_u64()),
        cached_input_tokens: obj.get("cached_input_tokens").and_then(|v| v.as_u64()),
        cache_creation_input_tokens: obj
            .get("cache_creation_input_tokens")
            .and_then(|v| v.as_u64()),
        reasoning_tokens: obj.get("reasoning_tokens").and_then(|v| v.as_u64()),
        turns: obj.get("turns").and_then(|v| v.as_u64()).unwrap_or(0) as usize,
    }
}
