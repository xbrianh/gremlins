//! Backend-neutral native usage journal and derived projections.
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use serde_json::Value;

use super::projection::{add, counters, validate_identity};
use super::{AccountingError, AccountingEvent, UsageLedger};
use crate::executor::run_log::RUN_LOG;
use crate::executor::state::contracts::{
    CheckpointReplacement, CheckpointSnapshot, CheckpointWrite, StateError, StateStore,
};
use crate::usage::RunUsage;
use crate::usage_record::UsageRecord;

pub(in crate::executor) const USAGE_CHECKPOINT: &str = "usage_checkpoint.json";
pub(in crate::executor) const USAGE_ROWS: &str = "token_usage.jsonl";

type Store = Arc<dyn StateStore + Send + Sync>;

#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct NativeJournal {
    log_offset: u64,
    #[serde(skip)]
    scan_offset: u64,
    #[serde(skip)]
    checkpoint_exists: bool,
    records: Vec<UsageRecord>,
    #[serde(skip)]
    index: HashMap<String, usize>,
    #[serde(skip)]
    totals: BTreeMap<String, u64>,
    #[serde(skip)]
    stages: BTreeMap<(String, String, String), BTreeMap<String, u64>>,
}

#[derive(Debug)]
pub(super) enum ProjectionError {
    Fold(AccountingError),
    Publish(AccountingError),
}

impl From<ProjectionError> for AccountingError {
    fn from(error: ProjectionError) -> Self {
        match error {
            ProjectionError::Fold(error) | ProjectionError::Publish(error) => error,
        }
    }
}

struct PreparedProjection {
    checkpoint: Option<Vec<u8>>,
    rows: Vec<u8>,
    totals: Value,
    revision: u64,
}

struct PendingUpdate {
    key: (String, String, String),
    stage: BTreeMap<String, u64>,
    totals: BTreeMap<String, u64>,
}

impl NativeJournal {
    pub(crate) fn into_ledger(self) -> UsageLedger {
        UsageLedger::new(self.records)
    }

    fn validate_candidate(
        &self,
        record: &UsageRecord,
    ) -> Result<Option<PendingUpdate>, AccountingError> {
        let path = validate_identity(&record.corr_id)?;
        if record.usage.request_id.is_empty() {
            return Err(AccountingError::Other(
                "native usage requires request_id".into(),
            ));
        }
        if let Some(index) = self.index.get(&record.usage.request_id) {
            if serde_json::to_value(&self.records[*index])? != serde_json::to_value(record)? {
                return Err(AccountingError::RequestConflict {
                    request_id: record.usage.request_id.clone(),
                });
            }
            return Ok(None);
        }
        let values = counters(record)?;
        let key = (
            record.corr_id.run().unwrap().into(),
            record.corr_id.stage_run_id().unwrap().into(),
            path.into(),
        );
        let mut stage = self.stages.get(&key).cloned().unwrap_or_default();
        let mut totals = self.totals.clone();
        add(&mut stage, values.clone())?;
        add(&mut totals, values)?;
        Ok(Some(PendingUpdate { key, stage, totals }))
    }

    fn index_record(&mut self, record: &UsageRecord) -> Result<bool, AccountingError> {
        let Some(update) = self.validate_candidate(record)? else {
            return Ok(false);
        };
        self.stages.insert(update.key, update.stage);
        self.totals = update.totals;
        self.index
            .insert(record.usage.request_id.clone(), self.records.len());
        self.records.push(record.clone());
        Ok(true)
    }

    pub(crate) fn revision(&self) -> u64 {
        self.records.len() as u64
    }

    pub(crate) async fn load(store: Store) -> Result<Self, AccountingError> {
        tokio::task::spawn_blocking(move || Self::snapshot(store.as_ref()))
            .await
            .map_err(join_error)?
    }

    /// Read checkpoint and complete log records without updating projections.
    pub(crate) fn snapshot(store: &dyn StateStore) -> Result<Self, AccountingError> {
        let bytes = match store.read_blob(USAGE_CHECKPOINT) {
            Ok(bytes) => Some(bytes),
            Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        let checkpoint_exists = bytes.is_some();
        let mut journal: Self = match bytes {
            Some(bytes) => serde_json::from_slice(&bytes)?,
            None => Self::default(),
        };
        journal.checkpoint_exists = checkpoint_exists;
        journal.scan_offset = journal.log_offset;
        let records = std::mem::take(&mut journal.records);
        for record in records {
            journal.index_record(&record)?;
        }
        journal.fold_log_sync(store, None)?;
        Ok(journal)
    }

    fn fold_log_sync(
        &mut self,
        store: &dyn StateStore,
        durable_request: Option<&str>,
    ) -> Result<(), AccountingError> {
        let offset = self.scan_offset;
        let chunk = match store.read_stream(RUN_LOG, offset..u64::MAX) {
            Ok(chunk) => chunk,
            Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(())
            }
            Err(error) => return Err(error.into()),
        };
        let complete = chunk
            .bytes
            .iter()
            .rposition(|b| *b == b'\n')
            .map_or(0, |i| i + 1);
        let mut line_end = offset;
        for line in chunk.bytes[..complete].split_inclusive(|b| *b == b'\n') {
            line_end += line.len() as u64;
            let Some(parts) = crate::log_record::decode_usage_line(line)? else {
                continue;
            };
            let acknowledged = durable_request == Some(parts.usage.request_id.as_str());
            self.index_record(&UsageRecord {
                corr_id: parts.corr_id,
                usage: parts.usage,
            })?;
            if acknowledged {
                self.log_offset = line_end;
            }
        }
        self.scan_offset += complete as u64;
        Ok(())
    }

    /// Validate a candidate without accepting it before the append barrier succeeds.
    pub(crate) async fn prepare(
        &mut self,
        store: Store,
        event: &AccountingEvent,
    ) -> Result<(UsageRecord, Option<Vec<u8>>), AccountingError> {
        let usage = event
            .kind()
            .model_call_usage()
            .ok_or_else(|| AccountingError::Other("native usage event kind mismatch".into()))?;
        let record = UsageRecord {
            corr_id: event.corr_id().clone(),
            usage: usage.clone(),
        };
        let event = event.clone();
        let mut journal = std::mem::take(self);
        let (journal, result) = tokio::task::spawn_blocking(move || {
            let result = (|| {
                journal.fold_log_sync(store.as_ref(), None)?;
                let line = if journal.validate_candidate(&record)?.is_some() {
                    Some(crate::log_record::encode_usage_line(&event)?.into_bytes())
                } else {
                    None
                };
                Ok((record, line))
            })();
            (journal, result)
        })
        .await
        .map_err(join_error)?;
        *self = journal;
        result
    }

    pub(crate) async fn project(
        &mut self,
        store: Store,
        checkpoint: bool,
        durable_request: Option<&str>,
    ) -> Result<RunUsage, AccountingError> {
        self.project_with_outcome(store, checkpoint, durable_request)
            .await
            .map_err(AccountingError::from)
    }

    /// Fold visible records, acknowledging only the newly synced usage prefix.
    pub(super) async fn project_with_outcome(
        &mut self,
        store: Store,
        checkpoint: bool,
        durable_request: Option<&str>,
    ) -> Result<RunUsage, ProjectionError> {
        let durable_request = durable_request.map(str::to_owned);
        let folding_store = store.clone();
        let mut journal = std::mem::take(self);
        let (journal, result) = tokio::task::spawn_blocking(move || {
            let result = (|| {
                journal.fold_log_sync(folding_store.as_ref(), durable_request.as_deref())?;
                journal.project_sync(checkpoint)
            })();
            (journal, result)
        })
        .await
        .map_err(|error| ProjectionError::Fold(join_error(error)))?;
        *self = journal;
        let prepared = result.map_err(ProjectionError::Fold)?;
        let usage = Self::publish(&store, prepared)
            .await
            .map_err(ProjectionError::Publish)?;
        self.checkpoint_exists = true;
        Ok(usage)
    }

    async fn publish(
        store: &Store,
        prepared: PreparedProjection,
    ) -> Result<RunUsage, AccountingError> {
        let mut replacements = Vec::new();
        if let Some(checkpoint) = prepared.checkpoint {
            replacements.push(CheckpointReplacement::new(USAGE_CHECKPOINT, checkpoint));
        }
        replacements.push(CheckpointReplacement::new(USAGE_ROWS, prepared.rows));
        loop {
            let snapshot = Self::read_checkpoint(store).await?;
            let mut candidate = snapshot
                .decode_object()
                .map_err(|error| AccountingError::Other(error.to_string()))?;
            candidate.insert("token_usage".into(), prepared.totals.clone());
            candidate.insert("usage_revision".into(), Value::from(prepared.revision));
            let bytes = serde_json::to_vec(&candidate)?;
            let usage = RunUsage::from_tree(&candidate);
            match store
                .replace_checkpoint_with_replacements(
                    snapshot.version().clone(),
                    bytes,
                    replacements.clone(),
                )
                .await?
            {
                CheckpointWrite::Applied => return Ok(usage),
                CheckpointWrite::Conflict => continue,
            }
        }
    }

    async fn read_checkpoint(store: &Store) -> Result<CheckpointSnapshot, AccountingError> {
        let store = store.clone();
        tokio::task::spawn_blocking(move || store.read_checkpoint())
            .await
            .map_err(join_error)?
            .map_err(AccountingError::from)
    }

    fn project_sync(&self, checkpoint: bool) -> Result<PreparedProjection, AccountingError> {
        let mut rows = Vec::new();
        for ((run, execution, path), usage) in &self.stages {
            let mut row = serde_json::to_value(usage)?.as_object().unwrap().clone();
            row.insert("stage".into(), Value::String(path.clone()));
            row.insert("run_id".into(), Value::String(run.clone()));
            row.insert("stage_run_id".into(), Value::String(execution.clone()));
            serde_json::to_writer(&mut rows, &row)?;
            rows.push(b'\n');
        }
        let checkpoint = (checkpoint || !self.checkpoint_exists)
            .then(|| serde_json::to_vec(self))
            .transpose()?;
        let totals = serde_json::to_value(&self.totals)?;
        let revision = self.revision();
        Ok(PreparedProjection {
            checkpoint,
            rows,
            totals,
            revision,
        })
    }
}

fn join_error(error: tokio::task::JoinError) -> AccountingError {
    AccountingError::Other(error.to_string())
}

pub(crate) async fn recover(store: Store) -> Result<RunUsage, AccountingError> {
    NativeJournal::load(store.clone())
        .await?
        .project(store, true, None)
        .await
}
