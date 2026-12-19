use std::collections::{BTreeMap, BTreeSet};

use crate::events::{ModelCallUsage, UsageStats};

/// Invocation-owned request IDs and compact pre-invocation chat history.
/// Neither bus delivery nor collector progress participates in turn accounting.
#[derive(Default)]
pub(super) struct RequestFold {
    history: BTreeMap<String, UsageStats>,
    requests: BTreeSet<String>,
    local: Aggregate,
    conversational: Aggregate,
}

impl RequestFold {
    pub(super) fn new(history: Vec<ModelCallUsage>) -> Self {
        let history: BTreeMap<_, _> = history
            .into_iter()
            .map(|record| (record.request_id.clone(), conversational_usage(record)))
            .collect();
        let mut conversational = Aggregate::default();
        for usage in history.values() {
            conversational.add(usage);
        }
        Self {
            history,
            conversational,
            ..Self::default()
        }
    }

    /// Preserve the first invocation record for each request ID. Local records
    /// supersede overlapping history, including a change to compaction status.
    pub(super) fn insert_if_absent(&mut self, record: ModelCallUsage) {
        let id = record.request_id.clone();
        if !self.requests.insert(id.clone()) {
            return;
        }
        if let Some(prior) = self.history.remove(&id) {
            self.conversational.remove(&prior);
        }
        self.local.add(&record.usage);
        let usage = conversational_usage(record);
        self.conversational.add(&usage);
    }

    pub(super) fn local(&self) -> UsageStats {
        self.local.usage()
    }

    pub(super) fn conversational(&self) -> UsageStats {
        self.conversational.usage()
    }
}

fn conversational_usage(record: ModelCallUsage) -> UsageStats {
    if record.request_kind == "compaction" {
        UsageStats::default()
    } else {
        record.usage
    }
}

/// Wide sums avoid overflow during replacement; presence counts allow removal
/// of the last reported counter without confusing absence with reported zero.
#[derive(Default)]
struct Aggregate {
    counters: [(u128, usize); 5],
    turns: u128,
}

impl Aggregate {
    fn add(&mut self, usage: &UsageStats) {
        for ((sum, reports), value) in self.counters.iter_mut().zip(counters(usage)) {
            if let Some(value) = value {
                *sum += u128::from(value);
                *reports += 1;
            }
        }
        self.turns += usage.turns as u128;
    }

    fn remove(&mut self, usage: &UsageStats) {
        for ((sum, reports), value) in self.counters.iter_mut().zip(counters(usage)) {
            if let Some(value) = value {
                *sum -= u128::from(value);
                *reports -= 1;
            }
        }
        self.turns -= usage.turns as u128;
    }

    fn usage(&self) -> UsageStats {
        // Saturate only at the output boundary, retaining exact replacement sums.
        let [prompt_tokens, completion_tokens, cached_input_tokens, cache_creation_input_tokens, reasoning_tokens] =
            self.counters.map(|(sum, reports)| {
                (reports != 0).then_some(sum.min(u128::from(u64::MAX)) as u64)
            });
        UsageStats {
            prompt_tokens,
            completion_tokens,
            cached_input_tokens,
            cache_creation_input_tokens,
            reasoning_tokens,
            turns: self.turns.min(usize::MAX as u128) as usize,
        }
    }
}

fn counters(usage: &UsageStats) -> [Option<u64>; 5] {
    [
        usage.prompt_tokens,
        usage.completion_tokens,
        usage.cached_input_tokens,
        usage.cache_creation_input_tokens,
        usage.reasoning_tokens,
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(id: &str, prompt_tokens: Option<u64>) -> ModelCallUsage {
        ModelCallUsage {
            request_id: id.into(),
            request_kind: String::new(),
            provider: "test".into(),
            model: "test".into(),
            agent_id: String::new(),
            reported: prompt_tokens.is_some(),
            completed: true,
            cost_usd: None,
            raw: serde_json::Value::Null,
            usage: UsageStats {
                prompt_tokens,
                turns: 1,
                ..Default::default()
            },
        }
    }

    #[test]
    fn snapshot_and_invocation_are_a_union_by_request_id() {
        let prior = record("same-request", Some(100));
        let mut fold = RequestFold::new(vec![prior.clone(), prior]);
        fold.insert_if_absent(record("same-request", Some(118)));
        fold.insert_if_absent(record("same-request", Some(999)));
        assert_eq!(fold.conversational().prompt_tokens, Some(118));
        assert_eq!(fold.conversational().turns, 1);
        assert_eq!(fold.local().prompt_tokens, Some(118));
    }

    #[test]
    fn replacement_preserves_missing_and_reported_zero() {
        let mut fold = RequestFold::new(vec![record("overlap", Some(100))]);
        fold.insert_if_absent(record("overlap", None));
        assert_eq!(fold.conversational().prompt_tokens, None);
        fold.insert_if_absent(record("zero", Some(0)));
        assert_eq!(fold.conversational().prompt_tokens, Some(0));
        assert_eq!(fold.local().prompt_tokens, Some(0));
    }

    #[test]
    fn compaction_replaces_history_and_retains_only_local_usage() {
        let mut fold = RequestFold::new(vec![record("overlap", Some(100))]);
        let mut compaction = record("overlap", Some(200));
        compaction.request_kind = "compaction".into();
        compaction.usage = UsageStats {
            prompt_tokens: Some(200),
            completion_tokens: Some(30),
            cached_input_tokens: Some(40),
            cache_creation_input_tokens: Some(50),
            reasoning_tokens: Some(10),
            turns: 0,
        };
        let expected_local = compaction.usage.clone();
        fold.insert_if_absent(compaction);
        let conversational = fold.conversational();
        assert_eq!(counters(&conversational), [None; 5]);
        assert_eq!(conversational.turns, 0);
        let local = fold.local();
        assert_eq!(counters(&local), counters(&expected_local));
        assert_eq!(local.turns, 0);
    }

    #[test]
    fn overflowing_totals_saturate_and_replacement_remains_exact() {
        let mut fold = RequestFold::new(vec![
            record("first", Some(u64::MAX)),
            record("second", Some(1)),
        ]);
        assert_eq!(fold.conversational().prompt_tokens, Some(u64::MAX));
        fold.insert_if_absent(record("first", Some(0)));
        assert_eq!(fold.conversational().prompt_tokens, Some(1));
        fold.insert_if_absent(record("third", Some(u64::MAX)));
        assert_eq!(fold.local().prompt_tokens, Some(u64::MAX));
    }
}
