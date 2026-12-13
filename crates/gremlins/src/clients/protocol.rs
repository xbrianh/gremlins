use serde::{Deserialize, Serialize};

use super::conversation::Conversation;
use rig_core::completion::Message;

pub use crate::events::{add_opt, TurnStats, UsageStats};

impl UsageStats {
    /// Add usage without mutating either operand, preserving missing counters
    /// and reported zeroes according to [`add_opt`].
    pub fn plus(&self, other: &Self) -> Self {
        Self {
            turns: self.turns + other.turns,
            prompt_tokens: add_opt(self.prompt_tokens, other.prompt_tokens),
            completion_tokens: add_opt(self.completion_tokens, other.completion_tokens),
            cached_input_tokens: add_opt(self.cached_input_tokens, other.cached_input_tokens),
            cache_creation_input_tokens: add_opt(
                self.cache_creation_input_tokens,
                other.cache_creation_input_tokens,
            ),
            reasoning_tokens: add_opt(self.reasoning_tokens, other.reasoning_tokens),
        }
    }

    /// Combine optional usage summaries, cloning a lone summary and returning
    /// `None` only when neither summary is present.
    pub fn combine(baseline: Option<&Self>, local: Option<&Self>) -> Option<Self> {
        match (baseline, local) {
            (Some(baseline), Some(local)) => Some(baseline.plus(local)),
            (Some(usage), None) | (None, Some(usage)) => Some(usage.clone()),
            (None, None) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::UsageStats;

    fn assert_usage_eq(actual: &UsageStats, expected: &UsageStats) {
        assert_eq!(actual.turns, expected.turns);
        assert_eq!(actual.prompt_tokens, expected.prompt_tokens);
        assert_eq!(actual.completion_tokens, expected.completion_tokens);
        assert_eq!(actual.cached_input_tokens, expected.cached_input_tokens);
        assert_eq!(
            actual.cache_creation_input_tokens,
            expected.cache_creation_input_tokens
        );
        assert_eq!(actual.reasoning_tokens, expected.reasoning_tokens);
    }

    fn usage(turns: usize, counter: Option<u64>) -> UsageStats {
        UsageStats {
            turns,
            prompt_tokens: counter,
            completion_tokens: counter,
            cached_input_tokens: counter,
            cache_creation_input_tokens: counter,
            reasoning_tokens: counter,
        }
    }

    #[test]
    fn plus_preserves_all_optional_counter_combinations_without_mutation() {
        for (left, right, expected) in [
            (None, None, None),
            (None, Some(0), Some(0)),
            (Some(0), None, Some(0)),
            (None, Some(7), Some(7)),
            (Some(5), None, Some(5)),
            (Some(0), Some(0), Some(0)),
            (Some(0), Some(7), Some(7)),
            (Some(5), Some(0), Some(5)),
            (Some(5), Some(7), Some(12)),
        ] {
            let baseline = usage(2, left);
            let local = usage(3, right);
            let baseline_before = baseline.clone();
            let local_before = local.clone();
            assert_usage_eq(&baseline.plus(&local), &usage(5, expected));
            assert_usage_eq(&local.plus(&baseline), &usage(5, expected));
            assert_usage_eq(&baseline, &baseline_before);
            assert_usage_eq(&local, &local_before);
        }
    }

    #[test]
    fn plus_adds_each_counter_independently() {
        let baseline = UsageStats {
            turns: 2,
            prompt_tokens: Some(1),
            completion_tokens: Some(2),
            cached_input_tokens: Some(3),
            cache_creation_input_tokens: Some(4),
            reasoning_tokens: Some(5),
        };
        let local = UsageStats {
            turns: 3,
            prompt_tokens: Some(10),
            completion_tokens: Some(20),
            cached_input_tokens: Some(30),
            cache_creation_input_tokens: Some(40),
            reasoning_tokens: Some(50),
        };
        assert_usage_eq(
            &baseline.plus(&local),
            &UsageStats {
                turns: 5,
                prompt_tokens: Some(11),
                completion_tokens: Some(22),
                cached_input_tokens: Some(33),
                cache_creation_input_tokens: Some(44),
                reasoning_tokens: Some(55),
            },
        );
    }

    #[test]
    fn combine_handles_all_summary_options_without_mutation() {
        let baseline = usage(2, None);
        let local = usage(3, Some(0));
        let baseline_before = baseline.clone();
        let local_before = local.clone();
        assert!(UsageStats::combine(None, None).is_none());
        assert_usage_eq(
            &UsageStats::combine(Some(&baseline), None).unwrap(),
            &baseline,
        );
        assert_usage_eq(&UsageStats::combine(None, Some(&local)).unwrap(), &local);
        assert_usage_eq(
            &UsageStats::combine(Some(&baseline), Some(&local)).unwrap(),
            &usage(5, Some(0)),
        );
        // A present empty summary must not be collapsed into absence.
        assert_usage_eq(
            &UsageStats::combine(None, Some(&UsageStats::default())).unwrap(),
            &UsageStats::default(),
        );
        let mut combined = UsageStats::combine(Some(&baseline), Some(&local)).unwrap();
        combined.turns = 99;
        combined.prompt_tokens = Some(99);
        assert_eq!(combined.turns, 99);
        assert_usage_eq(&baseline, &baseline_before);
        assert_usage_eq(&local, &local_before);
    }

    #[test]
    fn default_usage_serializes_only_zero_turns() {
        assert_eq!(
            serde_json::to_string(&UsageStats::default()).unwrap(),
            r#"{"turns":0}"#
        );
    }
}

/// A signed compaction block from the Anthropic on-demand compaction API
/// (`compact-2026-09-04`). Round-tripped verbatim in subsequent requests.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompactionBlock {
    pub content: String,
    pub signature: String,
    #[serde(default)]
    pub encrypted_content: Option<String>,
    #[serde(default)]
    pub tool_changes: Option<Vec<serde_json::Value>>,
}

/// The result of a successful server-side compaction call: the signed block
/// plus optional token usage from the compaction API call itself (reported
/// in `usage.iterations` rather than the top-level `usage` fields).
#[derive(Debug, Clone)]
pub struct CompactionResult {
    pub block: Option<CompactionBlock>,
    /// Input tokens consumed by the compaction summarization.
    pub input_tokens: Option<u64>,
    /// Output tokens produced by the compaction summarization.
    pub output_tokens: Option<u64>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct CompletedRun {
    pub exit_code: i32,
    pub text_result: Option<String>,
    /// The `Done` tool's `summary` argument, preserved distinctly from
    /// `text_result` so the chat TUI can append it at turn end.
    pub summary: Option<String>,
    pub cost_usd: Option<f64>,
    pub token_usage: Option<UsageStats>,
    /// The agent loop's final conversation, when the backend captures it.
    /// Used by the chat gremlin to persist full model context between stages
    /// via `artifact://conversation.json`. The `messages()` method provides
    /// the serializable transcript; the trait object itself is never serialized.
    #[serde(skip)]
    pub(crate) conversation: Option<Box<dyn Conversation>>,
}

impl CompletedRun {
    /// The agent loop's final durable message transcript.
    /// `None` for non-agent backends (e.g. `cmd`, `exec`).
    pub fn messages(&self) -> Option<Vec<Message>> {
        self.conversation.as_ref().map(|conv| conv.messages())
    }
}

// Manual Clone impl needed because `Box<dyn Conversation>` doesn't
// auto-derive Clone — we use the trait's `clone_box()` method.
impl Clone for CompletedRun {
    fn clone(&self) -> Self {
        Self {
            exit_code: self.exit_code,
            text_result: self.text_result.clone(),
            summary: self.summary.clone(),
            cost_usd: self.cost_usd,
            token_usage: self.token_usage.clone(),
            conversation: self.conversation.clone(),
        }
    }
}
