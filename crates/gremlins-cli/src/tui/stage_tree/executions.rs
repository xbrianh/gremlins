//! Execution identities, first-boundary ordering, and deferred boundaries.

use super::{RowKey, StageRow, Status, MAX_PENDING_KEY_BYTES, MAX_PENDING_STATUSES};
use std::collections::{HashMap, HashSet};

pub(super) type Changed = bool;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Execution {
    pub path: String,
    pub stage_run_id: String,
    pub status: Status,
    timing: AttemptTiming,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct AttemptTiming {
    start: Option<u64>,
    end: Option<u64>,
    start_live: bool,
    end_live: bool,
}

#[derive(Clone, Copy)]
pub(super) struct RowInterval {
    pub start: Option<u64>,
    pub end: Option<u64>,
    pub running: bool,
}

impl Execution {
    pub fn new(path: String, stage_run_id: String, status: Status) -> Self {
        Self {
            path,
            stage_run_id,
            status,
            timing: AttemptTiming::default(),
        }
    }

    fn boundary(&mut self, boundary: Option<(bool, u64)>) {
        let Some((active, ts)) = boundary else { return };
        if active && !self.timing.end_live {
            self.timing.end = None;
        }
        let (timestamp, live) = if active {
            (&mut self.timing.start, &mut self.timing.start_live)
        } else {
            (&mut self.timing.end, &mut self.timing.end_live)
        };
        if !*live {
            *timestamp = Some(ts);
            *live = true;
        }
    }

    fn import_history(&mut self) {
        self.timing.start_live = false;
        self.timing.end_live = false;
    }

    fn visible(&self) -> (Status, Option<u64>, Option<u64>) {
        (self.status, self.timing.start, self.timing.end)
    }

    pub fn interval(&self) -> RowInterval {
        RowInterval {
            start: self.timing.start,
            end: self.timing.end,
            running: self.status == Status::Running,
        }
    }

    pub fn key(&self) -> RowKey {
        RowKey::Execution {
            path: self.path.clone(),
            stage_run_id: self.stage_run_id.clone(),
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct Selectable;

#[derive(Debug, Default)]
pub(super) struct TimingOnly;

pub(super) type Executions = ExecutionStore<Selectable>;
pub(super) type CompositeTimings = ExecutionStore<TimingOnly>;

#[derive(Debug, Default)]
pub(super) struct ExecutionStore<Role> {
    recorded: Vec<Execution>,
    pending: Vec<Execution>,
    live: HashSet<RowKey>,
    pending_live: HashSet<RowKey>,
    role: std::marker::PhantomData<Role>,
}

impl<Role> ExecutionStore<Role> {
    fn merge_history(existing: &mut Execution, history: &Execution, live: bool) -> Changed {
        let previous = existing.visible();
        existing.timing.start = existing.timing.start.or(history.timing.start);
        if !live {
            existing.status = history.status;
            existing.timing.end = existing.timing.end.or(history.timing.end);
        }
        existing.visible() != previous
    }

    pub fn entries(&self) -> impl Iterator<Item = &Execution> {
        self.recorded.iter()
    }

    pub fn promote(&mut self, entry: Execution, is_live: bool) {
        if is_live {
            self.live.insert(entry.key());
        }
        self.recorded.push(entry);
    }

    pub fn record(
        &mut self,
        path: String,
        id: String,
        status: Status,
        overwrite: bool,
        boundary: Option<(bool, u64)>,
    ) -> Changed {
        let mut execution = Execution::new(path, id, status);
        // Every accepted live frame protects its status from history, even if unchanged.
        self.live.insert(execution.key());
        if let Some(existing) = self.recorded.iter_mut().find(|entry| {
            entry.path == execution.path && entry.stage_run_id == execution.stage_run_id
        }) {
            return Self::update(existing, &execution, overwrite, boundary);
        }
        execution.boundary(boundary);
        self.recorded.push(execution);
        true
    }

    fn update(
        existing: &mut Execution,
        execution: &Execution,
        overwrite: bool,
        boundary: Option<(bool, u64)>,
    ) -> Changed {
        let previous = existing.visible();
        Self::merge_history(existing, execution, !overwrite);
        existing.boundary(boundary);
        existing.visible() != previous
    }

    pub fn buffer(
        &mut self,
        path: String,
        id: String,
        status: Status,
        overwrite: bool,
        boundary: Option<(bool, u64)>,
        other_pending: usize,
    ) -> bool {
        let execution = Execution::new(path, id, status);
        let key = execution.key();
        if self.buffer_entry(execution, overwrite, boundary, other_pending) {
            self.pending_live.insert(key);
            return true;
        }
        false
    }

    pub fn buffer_seed(&mut self, mut execution: Execution, other_pending: usize) {
        execution.import_history();
        let live = self.pending_live.contains(&execution.key());
        self.buffer_entry(execution, !live, None, other_pending);
    }

    fn buffer_entry(
        &mut self,
        mut execution: Execution,
        overwrite: bool,
        boundary: Option<(bool, u64)>,
        other_pending: usize,
    ) -> bool {
        if let Some(existing) = self.pending.iter_mut().find(|entry| {
            entry.path == execution.path && entry.stage_run_id == execution.stage_run_id
        }) {
            Self::update(existing, &execution, overwrite, boundary);
            return true;
        }
        if self.pending.len() + other_pending >= MAX_PENDING_STATUSES
            || execution
                .path
                .len()
                .saturating_add(execution.stage_run_id.len())
                > MAX_PENDING_KEY_BYTES
        {
            return false;
        }
        execution.boundary(boundary);
        self.pending.push(execution);
        true
    }

    pub fn pending(&self) -> &[Execution] {
        &self.pending
    }

    pub fn drain_pending(&mut self) -> std::vec::IntoIter<(Execution, bool)> {
        let live = std::mem::take(&mut self.pending_live);
        std::mem::take(&mut self.pending)
            .into_iter()
            .map(|entry| {
                let is_live = live.contains(&entry.key());
                (entry, is_live)
            })
            .collect::<Vec<_>>()
            .into_iter()
    }

    /// Merge persisted history without overriding live activity since the notice.
    pub fn refresh(
        &mut self,
        entries: impl IntoIterator<Item = Execution>,
        protected: &HashSet<RowKey>,
    ) -> Changed {
        self.seed_ordered(entries, Some(protected))
    }

    pub fn seed(&mut self, entries: impl IntoIterator<Item = Execution>) -> Changed {
        self.seed_ordered(entries, None)
    }

    fn merge_refresh(existing: &mut Execution, history: &Execution, live: bool) {
        existing.timing.start = existing.timing.start.or(history.timing.start);
        if !live {
            existing.timing.end = existing.timing.end.or(history.timing.end);
            // An incomplete snapshot must not reopen an already closed invocation.
            if existing.status != Status::Done {
                existing.status = history.status;
            }
        }
    }

    fn seed_ordered(
        &mut self,
        entries: impl IntoIterator<Item = Execution>,
        protection: Option<&HashSet<RowKey>>,
    ) -> Changed {
        let protected = protection.unwrap_or(&self.live);
        let merge = |existing: &mut Execution, history: &Execution, live: bool| {
            if protection.is_some() {
                Self::merge_refresh(existing, history, live);
            } else {
                Self::merge_history(existing, history, live);
            }
        };
        let previous = self.recorded.clone();
        let mut remaining: Vec<_> = std::mem::take(&mut self.recorded)
            .into_iter()
            .map(Some)
            .collect();
        let mut positions: HashMap<_, _> = remaining
            .iter()
            .enumerate()
            .map(|(index, entry)| (entry.as_ref().expect("recorded entry").key(), index))
            .collect();
        let mut seeded = HashMap::<RowKey, usize>::new();
        for mut entry in entries {
            entry.import_history();
            let key = entry.key();
            if let Some(&index) = seeded.get(&key) {
                // Keep the first position, but the last historical status wins.
                merge(&mut self.recorded[index], &entry, protected.contains(&key));
                continue;
            }
            if let Some(index) = positions.remove(&key) {
                let mut existing = remaining[index].take().expect("indexed recorded entry");
                merge(&mut existing, &entry, protected.contains(&key));
                entry = existing;
            }
            seeded.insert(key, self.recorded.len());
            self.recorded.push(entry);
        }
        self.recorded.extend(remaining.into_iter().flatten());
        self.recorded != previous
    }

    pub fn by_stage(&self) -> HashMap<&str, Vec<&Execution>> {
        let mut stages = HashMap::<&str, Vec<&Execution>>::new();
        for entry in &self.recorded {
            stages.entry(&entry.path).or_default().push(entry);
        }
        stages
    }
}

impl ExecutionStore<Selectable> {
    pub fn is_closed(&self, path: &str, id: &str) -> bool {
        self.closed()
            .any(|(p, execution)| p == path && execution == id)
    }

    pub fn closed(&self) -> impl Iterator<Item = (&str, &str)> {
        self.recorded
            .iter()
            .chain(&self.pending)
            .filter(|entry| entry.status == Status::Done)
            .map(|entry| (entry.path.as_str(), entry.stage_run_id.as_str()))
    }

    pub fn statuses(&self) -> impl Iterator<Item = (RowKey, Status)> + '_ {
        self.recorded
            .iter()
            .chain(&self.pending)
            .map(|entry| (entry.key(), entry.status))
    }

    #[cfg(test)]
    pub fn is_live(&self, key: &RowKey) -> bool {
        self.live.contains(key) || self.pending_live.contains(key)
    }

    pub fn rows_for(&self, parent: &StageRow) -> std::vec::IntoIter<StageRow> {
        let entries: Vec<_> = self
            .recorded
            .iter()
            .filter(|entry| matches!(&parent.key, RowKey::Stage(path) if path == &entry.path))
            .collect();
        if entries.len() < 2 {
            return Vec::new().into_iter();
        }
        entries
            .into_iter()
            .enumerate()
            .map(move |(ordinal, entry)| StageRow {
                key: entry.key(),
                connectors: Vec::new(),
                path: parent.path.clone(),
                name: format!("#{}", ordinal + 1),
                kind: parent.kind.clone(),
                depth: parent.depth + 1,
                status: entry.status,
            })
            .collect::<Vec<_>>()
            .into_iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn execution(id: &str, status: Status) -> Execution {
        Execution::new("work".into(), id.into(), status)
    }

    #[test]
    fn closed_covers_recorded_and_pending_exact_identities() {
        let mut executions = Executions::default();
        executions.record("work".into(), "live".into(), Status::Done, true, None);
        executions.record("work".into(), "running".into(), Status::Running, true, None);
        executions.buffer("work".into(), "pending".into(), Status::Done, true, None, 0);
        assert!(executions.is_closed("work", "live"));
        assert!(executions.is_closed("work", "pending"));
        assert!(!executions.is_closed("other", "live"));
        assert!(!executions.is_closed("work", "running"));
        assert!(!executions.is_closed("work", "missing"));
        assert_eq!(
            executions.closed().collect::<Vec<_>>(),
            vec![("work", "live"), ("work", "pending")]
        );
        executions.drain_pending().for_each(drop);
        assert!(!executions.is_closed("work", "pending"));
        executions.record("work".into(), "live".into(), Status::Running, true, None);
        assert!(executions.closed().next().is_none());
    }

    #[test]
    fn record_reports_only_actual_changes() {
        let mut executions = Executions::default();
        assert!(executions.record("work".into(), "a".into(), Status::Running, true, None));
        assert!(!executions.record("work".into(), "a".into(), Status::Running, true, None));
        assert!(!executions.record("work".into(), "a".into(), Status::Done, false, None));
        assert!(executions.record("work".into(), "a".into(), Status::Done, true, None));
        assert_eq!(
            executions.statuses().collect::<Vec<_>>(),
            vec![(execution("a", Status::Done).key(), Status::Done)]
        );
    }

    #[test]
    fn seed_orders_history_before_live_only_entries_and_is_idempotent() {
        let mut executions = Executions::default();
        executions.record("work".into(), "b".into(), Status::Running, true, None);
        executions.record("work".into(), "c".into(), Status::Running, true, None);
        let history = vec![
            execution("a", Status::Running),
            execution("b", Status::Done),
            execution("a", Status::Done),
            execution("b", Status::Done),
        ];
        assert!(executions.seed(history.clone()));
        assert_eq!(
            executions.statuses().collect::<Vec<_>>(),
            vec![
                (execution("a", Status::Done).key(), Status::Done),
                (execution("b", Status::Running).key(), Status::Running),
                (execution("c", Status::Running).key(), Status::Running),
            ]
        );
        assert!(!executions.seed(history));
    }
}
