use std::collections::BTreeMap;

use crate::events::{CorrId, ModelCallUsage};
use crate::usage::RunUsage;
use crate::usage_record::UsageRecord;

use crate::executor::state::usage_projection::{add, counters};

/// Immutable native accounting snapshot, independent of derived usage projections.
#[derive(Debug, Clone)]
pub struct UsageLedger {
    records: Vec<UsageRecord>,
}

impl UsageLedger {
    pub(crate) fn new(records: Vec<UsageRecord>) -> Self {
        Self { records }
    }

    /// Number of unique accepted records in the entire snapshot.
    pub fn revision(&self) -> u64 {
        self.records.len() as u64
    }

    /// Sum the union of matching correlation prefixes; an empty list selects nothing.
    /// Missing counters remain unknown. Revision always identifies the whole snapshot.
    pub fn totals(&self, prefixes: &[CorrId]) -> RunUsage {
        self.sum_matching(|corr| prefixes.iter().any(|prefix| corr.matches_prefix(prefix)))
    }

    /// Sum an exact run's stage prefix and the union of attached descendant scopes.
    /// Descendants are correlation prefixes, independent of the selected stage.
    /// Missing counters remain unknown. Revision always identifies the whole snapshot.
    pub fn totals_for_stage(&self, run: &str, stage: &str, descendants: &[CorrId]) -> RunUsage {
        let stage_prefix = CorrId::new().with_stage(stage);
        self.sum_matching(|corr| {
            (corr.run() == Some(run) && corr.matches_prefix(&stage_prefix))
                || descendants.iter().any(|prefix| corr.matches_prefix(prefix))
        })
    }

    /// Outer conversational requests for an exact run, including failed attempts.
    /// Task requests and compaction requests are excluded.
    pub(crate) fn conversational_records(&self, run: &str) -> Vec<ModelCallUsage> {
        self.records
            .iter()
            .filter(|record| {
                record.corr_id.run() == Some(run)
                    && record.corr_id.task().is_none()
                    && record.usage.request_kind != "compaction"
            })
            .map(|record| record.usage.clone())
            .collect()
    }

    fn sum_matching(&self, matches: impl Fn(&CorrId) -> bool) -> RunUsage {
        let mut totals = BTreeMap::new();
        let mut cost = None;
        for record in &self.records {
            if !matches(&record.corr_id) {
                continue;
            }
            // Construction validates all records and the full, nonnegative sum.
            let values = counters(record).expect("validated ledger counters");
            add(&mut totals, values).expect("validated ledger totals");
            if let Some(value) = record.usage.cost_usd {
                cost = Some(cost.unwrap_or(0.0) + value);
            }
        }
        RunUsage::from_counters(self.revision(), cost, |key| totals.get(key).copied())
    }
}
