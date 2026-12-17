//! Validation and folding shared by durable accounting and its presentation.
use super::contracts::StateError;
use crate::events::CorrId;
use crate::usage_record::{UsageRecord, UsageRecordKind};
use std::collections::BTreeMap;

/// Only reported tokens contribute; requests normalize turns, aggregates preserve them.
pub(crate) fn counters(record: &UsageRecord) -> Result<BTreeMap<String, u64>, StateError> {
    let mut counters = BTreeMap::new();
    if record.usage.reported {
        let value = serde_json::to_value(&record.usage.usage)?;
        counters.extend(
            value
                .as_object()
                .unwrap()
                .iter()
                .filter(|(key, _)| key.as_str() != "turns")
                .filter_map(|(k, v)| v.as_u64().map(|n| (k.clone(), n))),
        );
    }
    counters.insert(
        "turns".into(),
        match record.kind {
            UsageRecordKind::Request => {
                u64::from(record.usage.completed && record.usage.usage.turns > 0)
            }
            UsageRecordKind::ReportedAggregate => record.usage.usage.turns as u64,
        },
    );
    Ok(counters)
}

pub(crate) fn add(
    total: &mut BTreeMap<String, u64>,
    values: BTreeMap<String, u64>,
) -> Result<(), StateError> {
    for (key, value) in values {
        let entry = total.entry(key).or_default();
        *entry = entry
            .checked_add(value)
            .ok_or_else(|| StateError::Other("native usage counter overflow".into()))?;
    }
    Ok(())
}

/// Validate invocation identity without allocating a projection path.
pub(crate) fn validate_identity(corr: &CorrId) -> Result<&str, StateError> {
    let stage = corr
        .stage()
        .ok_or_else(|| StateError::Other("usage missing s: (stage) segment".into()))?;
    corr.stage_run_id()
        .ok_or_else(|| StateError::Other("usage missing x: (stage_run_id) segment".into()))?;
    corr.run()
        .ok_or_else(|| StateError::Other("usage missing r: (run) segment".into()))?;
    Ok(stage)
}

/// Derive the accounting projection path from a validated invocation identity.
pub(crate) fn projection_path(corr: &CorrId) -> Result<String, StateError> {
    Ok(validate_identity(corr)?.replace(gremlins_magic_bus::HIERARCHY_SEPARATOR, "/"))
}
