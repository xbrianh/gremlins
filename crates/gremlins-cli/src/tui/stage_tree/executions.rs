//! Execution identities, first-boundary ordering, and deferred boundaries.

use super::{RowKey, StageRow, Status, MAX_PENDING_KEY_BYTES, MAX_PENDING_STATUSES};
use std::collections::{HashMap, HashSet};

pub(super) type Changed = bool;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Execution {
    pub path: String,
    pub stage_run_id: String,
    pub status: Status,
}

impl Execution {
    pub fn key(&self) -> RowKey {
        RowKey::Execution {
            path: self.path.clone(),
            stage_run_id: self.stage_run_id.clone(),
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct Executions {
    recorded: Vec<Execution>,
    pending: Vec<Execution>,
    live: HashSet<RowKey>,
    pending_live: HashSet<RowKey>,
}

impl Executions {
    pub fn record(&mut self, path: String, id: String, status: Status, overwrite: bool) -> Changed {
        let execution = Execution {
            path,
            stage_run_id: id,
            status,
        };
        // Every accepted live frame protects its status from history, even if unchanged.
        self.live.insert(execution.key());
        Self::update(&mut self.recorded, execution, overwrite)
    }

    fn update(entries: &mut Vec<Execution>, execution: Execution, overwrite: bool) -> Changed {
        if let Some(existing) = entries.iter_mut().find(|entry| {
            entry.path == execution.path && entry.stage_run_id == execution.stage_run_id
        }) {
            if overwrite && existing.status != execution.status {
                existing.status = execution.status;
                return true;
            }
            return false;
        }
        entries.push(execution);
        true
    }

    pub fn buffer(
        &mut self,
        path: String,
        id: String,
        status: Status,
        overwrite: bool,
        other_pending: usize,
    ) {
        let key = RowKey::Execution {
            path: path.clone(),
            stage_run_id: id.clone(),
        };
        if self.buffer_entry(
            Execution {
                path,
                stage_run_id: id,
                status,
            },
            overwrite,
            other_pending,
        ) {
            self.pending_live.insert(key);
        }
    }

    pub fn buffer_seed(&mut self, execution: Execution, other_pending: usize) {
        if !self.pending_live.contains(&execution.key()) {
            self.buffer_entry(execution, true, other_pending);
        }
    }

    fn buffer_entry(
        &mut self,
        execution: Execution,
        overwrite: bool,
        other_pending: usize,
    ) -> bool {
        let existing = self.pending.iter().any(|entry| {
            entry.path == execution.path && entry.stage_run_id == execution.stage_run_id
        });
        if existing
            || (self.pending.len() + other_pending < MAX_PENDING_STATUSES
                && execution
                    .path
                    .len()
                    .saturating_add(execution.stage_run_id.len())
                    <= MAX_PENDING_KEY_BYTES)
        {
            Self::update(&mut self.pending, execution, overwrite);
            return true;
        }
        false
    }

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

    pub fn seed(&mut self, entries: impl IntoIterator<Item = Execution>) -> Changed {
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
            let key = entry.key();
            if let Some(&index) = seeded.get(&key) {
                // Keep the first position, but the last historical status wins.
                if !self.live.contains(&key) {
                    self.recorded[index].status = entry.status;
                }
                continue;
            }
            if let Some(index) = positions.remove(&key) {
                let existing = remaining[index].take().expect("indexed recorded entry");
                if self.live.contains(&key) {
                    entry = existing;
                }
            }
            seeded.insert(key, self.recorded.len());
            self.recorded.push(entry);
        }
        self.recorded.extend(remaining.into_iter().flatten());
        self.recorded != previous
    }

    pub fn statuses(&self) -> impl Iterator<Item = (RowKey, Status)> + '_ {
        self.recorded
            .iter()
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
        Execution {
            path: "work".into(),
            stage_run_id: id.into(),
            status,
        }
    }

    #[test]
    fn closed_covers_recorded_and_pending_exact_identities() {
        let mut executions = Executions::default();
        executions.record("work".into(), "live".into(), Status::Done, true);
        executions.record("work".into(), "running".into(), Status::Running, true);
        executions.buffer("work".into(), "pending".into(), Status::Done, true, 0);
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
        executions.record("work".into(), "live".into(), Status::Running, true);
        assert!(executions.closed().next().is_none());
    }

    #[test]
    fn record_reports_only_actual_changes() {
        let mut executions = Executions::default();
        assert!(executions.record("work".into(), "a".into(), Status::Running, true));
        assert!(!executions.record("work".into(), "a".into(), Status::Running, true));
        assert!(!executions.record("work".into(), "a".into(), Status::Done, false));
        assert!(executions.record("work".into(), "a".into(), Status::Done, true));
        assert_eq!(
            executions.statuses().collect::<Vec<_>>(),
            vec![(execution("a", Status::Done).key(), Status::Done)]
        );
    }

    #[test]
    fn seed_orders_history_before_live_only_entries_and_is_idempotent() {
        let mut executions = Executions::default();
        executions.record("work".into(), "b".into(), Status::Running, true);
        executions.record("work".into(), "c".into(), Status::Running, true);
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
