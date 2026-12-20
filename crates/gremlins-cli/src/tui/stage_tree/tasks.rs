//! First-seen task identities with retained explicit and inferred terminal state.
use gremlins::events::TaskOutcome;
use std::collections::HashMap;

use super::executions::RowInterval;
use super::{RowKey, RowKind, StageRow, Status, MAX_PENDING_KEY_BYTES, MAX_PENDING_STATUSES};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Task {
    pub path: String,
    pub stage_run_id: String,
    pub task: String,
    pub kind: Option<String>,
    pub model: Option<String>,
    start: Option<u64>,
    finish: Option<(TaskOutcome, u64)>,
    pub inferred_stopped: bool,
}

impl Task {
    pub(super) fn observation(
        (path, execution, id): (&str, &str, &str),
        kind: Option<String>,
        model: Option<String>,
        outcome: Option<TaskOutcome>,
        inferred_stopped: bool,
        timestamp: u64,
    ) -> Self {
        Self {
            path: path.into(),
            stage_run_id: execution.into(),
            task: id.into(),
            kind,
            model,
            start: outcome.is_none().then_some(timestamp),
            finish: outcome.map(|outcome| (outcome, timestamp)),
            inferred_stopped,
        }
    }

    pub fn status(&self) -> Status {
        match self.finish.map(|(outcome, _)| outcome) {
            Some(TaskOutcome::Succeeded) => Status::Done,
            Some(TaskOutcome::Failed) => Status::Failed,
            Some(TaskOutcome::Cancelled) => Status::Stopped,
            None if self.inferred_stopped => Status::Stopped,
            None => Status::Running,
        }
    }

    fn row_name(&self) -> String {
        format!(
            "{} {}",
            self.kind.as_deref().unwrap_or("Task"),
            self.task.rsplit('.').next().unwrap_or(&self.task)
        )
    }

    fn pending_key_fits(&self) -> bool {
        self.path
            .len()
            .saturating_add(self.stage_run_id.len())
            .saturating_add(self.task.len())
            <= MAX_PENDING_KEY_BYTES
    }

    pub fn key(&self) -> RowKey {
        RowKey::Task {
            path: self.path.clone(),
            stage_run_id: self.stage_run_id.clone(),
            task: self.task.clone(),
        }
    }
}

// Nested maps allow lookup by borrowed strings without allocating a RowKey.
type IdentityIndex = HashMap<String, HashMap<String, HashMap<String, usize>>>;

#[derive(Debug, Default)]
pub(super) struct Tasks {
    entries: Vec<Task>,
    identities: IdentityIndex,
}

impl Tasks {
    fn position(&self, task: &Task) -> Option<usize> {
        self.identities
            .get(task.path.as_str())?
            .get(task.stage_run_id.as_str())?
            .get(task.task.as_str())
            .copied()
    }

    fn contains(&self, task: &Task) -> bool {
        self.position(task).is_some()
    }

    pub fn entries(&self) -> &[Task] {
        &self.entries
    }

    pub fn intervals(&self) -> impl Iterator<Item = (RowKey, RowInterval)> + '_ {
        self.entries.iter().map(|task| {
            (
                task.key(),
                RowInterval {
                    start: task.start,
                    end: task.finish.map(|(_, timestamp)| timestamp),
                    running: task.status() == Status::Running,
                },
            )
        })
    }

    pub fn model(&self, path: &str, execution: &str, task: &str) -> Option<&str> {
        let index = self.identities.get(path)?.get(execution)?.get(task)?;
        self.entries[*index].model.as_deref()
    }

    pub fn pending_len(&self) -> usize {
        self.entries.len()
    }

    pub fn drain_pending(&mut self) -> Vec<Task> {
        self.identities.clear();
        std::mem::take(&mut self.entries)
    }

    pub fn clear(&mut self) {
        self.entries.clear();
        self.identities.clear();
    }

    pub fn record(&mut self, task: Task) -> bool {
        if let Some(index) = self.position(&task) {
            let existing = &mut self.entries[index];
            let changed = (task.finish.is_some()
                && existing.finish.map(|(outcome, _)| outcome)
                    != task.finish.map(|(outcome, _)| outcome))
                || (!existing.inferred_stopped && task.inferred_stopped)
                || (existing.kind.is_none() && task.kind.is_some())
                || (task.model.is_some() && existing.model != task.model);
            existing.start = existing.start.into_iter().chain(task.start).min();
            if task.finish.is_some() {
                existing.finish = task.finish;
            }
            if task.model.is_some() {
                existing.model = task.model;
            }
            existing.inferred_stopped |= task.inferred_stopped;
            if existing.kind.is_none() {
                existing.kind = task.kind;
            }
            changed
        } else {
            self.identities
                .entry(task.path.clone())
                .or_default()
                .entry(task.stage_run_id.clone())
                .or_default()
                .insert(task.task.clone(), self.entries.len());
            self.entries.push(task);
            true
        }
    }

    pub fn buffer(&mut self, task: Task, other_pending: usize) -> bool {
        if self.contains(&task)
            || (self.pending_len().saturating_add(other_pending) < MAX_PENDING_STATUSES
                && task.pending_key_fits())
        {
            self.record(task)
        } else {
            false
        }
    }

    pub fn buffer_seed(&mut self, history: Vec<Task>, other_pending: usize) {
        let mut accepted = Self::default();
        let mut new_identities = 0;
        for task in history {
            let overlaps_live = self.contains(&task);
            let already_accepted = accepted.contains(&task);
            if overlaps_live
                || already_accepted
                || (task.pending_key_fits()
                    && self
                        .pending_len()
                        .saturating_add(other_pending)
                        .saturating_add(new_identities)
                        < MAX_PENDING_STATUSES)
            {
                if !overlaps_live && !already_accepted {
                    new_identities += 1;
                }
                accepted.record(task);
            }
        }
        self.seed(accepted.drain_pending());
    }

    pub fn seed(&mut self, history: Vec<Task>) {
        let live = std::mem::take(self);
        for mut task in history {
            if let Some(index) = live.position(&task) {
                let existing = &live.entries[index];
                task.start = task.start.into_iter().chain(existing.start).min();
                task.finish = existing.finish.or(task.finish);
                task.model = existing.model.clone().or(task.model);
                task.inferred_stopped |= existing.inferred_stopped;
                if task.kind.is_none() {
                    task.kind.clone_from(&existing.kind);
                }
            }
            self.record(task);
        }
        for task in live.entries {
            if !self.contains(&task) {
                self.record(task);
            }
        }
    }

    pub fn close(&mut self, path: &str, execution: &str) -> bool {
        let mut changed = false;
        for task in &mut self.entries {
            if task.path == path && task.stage_run_id == execution && !task.inferred_stopped {
                task.inferred_stopped = true;
                changed = true;
            }
        }
        changed
    }

    pub fn append_rows(
        &self,
        rows: &mut Vec<StageRow>,
        parent: &StageRow,
        execution: impl Fn(&str) -> bool,
    ) {
        let tasks: Vec<_> = self
            .entries
            .iter()
            .filter(|task| task.path == parent.path && execution(&task.stage_run_id))
            .collect();
        // The path is already fixed by the filter; execution remains part of
        // every identity so equal task IDs in different runs never attach.
        let identities: HashMap<(&str, &str), usize> = tasks
            .iter()
            .enumerate()
            .map(|(index, task)| ((task.stage_run_id.as_str(), task.task.as_str()), index))
            .collect();
        let mut children = vec![Vec::new(); tasks.len()];
        let mut roots = Vec::new();
        for (index, task) in tasks.iter().enumerate() {
            if let Some(ancestor) = nearest_parent(task, &identities) {
                children[ancestor].push(index);
            } else {
                roots.push(index);
            }
        }

        // Reverse pushes preserve first-seen sibling and root order in DFS.
        let mut pending: Vec<_> = roots
            .into_iter()
            .rev()
            .map(|index| (index, parent.depth + 1))
            .collect();
        while let Some((index, depth)) = pending.pop() {
            let task = tasks[index];
            rows.push(StageRow {
                key: task.key(),
                connectors: Vec::new(),
                path: task.path.clone(),
                name: task.row_name(),
                kind: RowKind::Task,
                depth,
                status: task.status(),
            });
            pending.extend(
                children[index]
                    .iter()
                    .rev()
                    .map(|&child| (child, depth + 1)),
            );
        }
    }
}

fn nearest_parent(task: &Task, identities: &HashMap<(&str, &str), usize>) -> Option<usize> {
    let mut id = parent_id(&task.task);
    while let Some(candidate) = id {
        if let Some(&ancestor) = identities.get(&(task.stage_run_id.as_str(), candidate)) {
            return Some(ancestor);
        }
        id = parent_id(candidate);
    }
    None
}

fn parent_id(task: &str) -> Option<&str> {
    task.rsplit_once('.')?
        .0
        .rsplit_once('.')
        .map(|(parent, _)| parent)
}

#[cfg(test)]
mod tests {
    use super::{Task, TaskOutcome, Tasks, MAX_PENDING_KEY_BYTES, MAX_PENDING_STATUSES};

    fn task(id: &str) -> Task {
        Task::observation(("stage", "run", id), None, None, None, false, 2)
    }

    // Preserve activity in expected merged records without fabricating a finish start.
    fn completed(activity: Task, outcome: TaskOutcome) -> Task {
        let finish = Task::observation(
            (&activity.path, &activity.stage_run_id, &activity.task),
            None,
            None,
            Some(outcome),
            false,
            8,
        );
        let mut tasks = Tasks::default();
        tasks.record(activity);
        tasks.record(finish);
        tasks.drain_pending().pop().unwrap()
    }

    #[test]
    fn live_model_updates_replace_known_values_but_missing_never_erases() {
        let mut tasks = Tasks::default();
        tasks.record(task("a"));
        let mut known = task("a");
        known.model = Some("first".into());
        assert!(tasks.record(known.clone()));
        assert!(!tasks.record(known.clone()));
        assert!(!tasks.record(task("a")));
        assert_eq!(tasks.entries(), &[known]);

        let mut updated = task("a");
        updated.model = Some("second".into());
        assert!(tasks.record(updated.clone()));
        assert!(!tasks.record(task("a")));
        assert_eq!(tasks.entries(), &[updated]);
    }

    #[test]
    fn seed_models_fill_missing_metadata_but_known_live_values_win() {
        for buffered in [false, true] {
            let mut tasks = Tasks::default();
            let mut live = task("known");
            live.model = Some("live".into());
            tasks.record(live.clone());
            tasks.record(task("missing"));
            let mut history = task("known");
            history.model = Some("history".into());
            let mut missing = task("missing");
            missing.model = Some("history".into());
            let history = vec![history, missing.clone(), task("known"), task("missing")];
            if buffered {
                tasks.buffer_seed(history, usize::MAX);
            } else {
                tasks.seed(history);
            }
            assert_eq!(tasks.entries(), &[live, missing]);
        }
    }

    #[test]
    fn explicit_outcomes_override_inference_and_stale_running() {
        for (outcome, status) in [
            (TaskOutcome::Succeeded, super::Status::Done),
            (TaskOutcome::Failed, super::Status::Failed),
            (TaskOutcome::Cancelled, super::Status::Stopped),
        ] {
            let mut tasks = Tasks::default();
            tasks.record(task("a"));
            tasks.close("stage", "run");
            assert_eq!(tasks.entries()[0].status(), super::Status::Stopped);
            let explicit = completed(task("a"), outcome);
            tasks.record(explicit);
            tasks.record(task("a"));
            assert_eq!(tasks.entries()[0].status(), status);
            tasks.seed(vec![task("a")]);
            assert_eq!(tasks.entries()[0].status(), status);
        }
    }

    #[test]
    fn buffering_shares_capacity_and_merges_duplicates_when_full() {
        let mut tasks = Tasks::default();
        let other_pending = MAX_PENDING_STATUSES - 2;
        assert!(tasks.buffer(task("a"), other_pending));
        assert!(!tasks.buffer(task("a"), other_pending));
        assert!(tasks.buffer(task("b"), other_pending));
        assert!(!tasks.buffer(task("c"), other_pending));
        let mut completed = completed(task("a"), TaskOutcome::Succeeded);
        completed.kind = Some("Build".into());
        assert!(tasks.buffer(completed.clone(), usize::MAX));
        assert!(!tasks.buffer(task("c"), usize::MAX));
        assert_eq!(tasks.entries(), &[completed, task("b")]);
        assert_eq!(tasks.pending_len(), 2);
    }

    #[test]
    fn buffering_bounds_combined_key_bytes_but_not_existing_identities() {
        for component in 0..3 {
            let mut tasks = Tasks::default();
            let mut boundary = task("a");
            let extra = MAX_PENDING_KEY_BYTES
                - boundary.path.len()
                - boundary.stage_run_id.len()
                - boundary.task.len();
            match component {
                0 => boundary.path.push_str(&"x".repeat(extra)),
                1 => boundary.stage_run_id.push_str(&"x".repeat(extra)),
                _ => boundary.task.push_str(&"x".repeat(extra)),
            }
            assert!(tasks.buffer(boundary.clone(), 0));
            let mut oversized = boundary.clone();
            oversized.task.push('x');
            assert!(!tasks.buffer(oversized.clone(), 0));
            tasks.record(oversized.clone());
            oversized = completed(oversized, TaskOutcome::Succeeded);
            assert!(tasks.buffer(oversized.clone(), MAX_PENDING_STATUSES));
            assert_eq!(tasks.entries(), &[boundary, oversized]);
        }
    }

    #[test]
    fn buffered_seed_counts_only_new_identities_and_preserves_outcomes() {
        let mut tasks = Tasks::default();
        let mut live = completed(task("live"), TaskOutcome::Succeeded);
        live.kind = Some("Build".into());
        tasks.record(live.clone());
        tasks.record(task("live-only"));
        let mut completed = completed(task("new"), TaskOutcome::Succeeded);
        completed.kind = Some("Exec".into());
        tasks.buffer_seed(
            vec![
                task("new"),
                task("live"),
                task("rejected"),
                completed.clone(),
                task("live"),
            ],
            MAX_PENDING_STATUSES - 3,
        );
        assert_eq!(
            tasks.entries(),
            &[completed, live.clone(), task("live-only")]
        );
        tasks.buffer_seed(
            vec![task("live-only"), task("rejected"), task("live")],
            MAX_PENDING_STATUSES,
        );
        assert_eq!(tasks.entries()[0], task("live-only"));
        assert_eq!(tasks.entries()[1], live);
        assert_eq!(tasks.pending_len(), 3);
    }

    #[test]
    fn buffered_seed_rejects_oversized_new_keys_but_keeps_live_duplicates() {
        let mut tasks = Tasks::default();
        let mut oversized = task(&"x".repeat(MAX_PENDING_KEY_BYTES));
        tasks.buffer_seed(vec![oversized.clone(), task("accepted")], 0);
        assert_eq!(tasks.entries(), &[task("accepted")]);
        tasks.record(oversized.clone());
        oversized = completed(oversized, TaskOutcome::Succeeded);
        tasks.buffer_seed(vec![oversized.clone(), oversized.clone()], usize::MAX);
        assert_eq!(tasks.entries(), &[oversized.clone(), task("accepted")]);
        assert_eq!(tasks.drain_pending().len(), 2);
        assert_eq!(tasks.pending_len(), 0);
        assert!(!tasks.contains(&oversized));
        assert!(tasks.buffer(task("fresh"), 0));
        tasks.clear();
        assert!(!tasks.contains(&task("fresh")));
        assert!(tasks.buffer(task("fresh"), 0));
        assert_eq!(tasks.entries(), &[task("fresh")]);
    }

    #[test]
    fn records_merge_without_reordering_and_keep_executions_separate() {
        let mut tasks = Tasks::default();
        assert!(tasks.record(task("a")));
        assert!(tasks.record(task("b")));
        assert!(!tasks.record(task("a")));
        let mut completed = completed(task("a"), TaskOutcome::Succeeded);
        completed.kind = Some("Build".into());
        assert!(tasks.record(completed.clone()));
        assert!(!tasks.record(task("a")));
        assert_eq!(tasks.entries[0], completed);
        assert_eq!(tasks.entries[1].task, "b");

        let mut other_run = task("a");
        other_run.stage_run_id = "other".into();
        assert!(!tasks.contains(&other_run));
        assert!(tasks.record(other_run));
        let mut other_path = task("a");
        other_path.path = "other".into();
        assert!(!tasks.contains(&other_path));
        assert!(tasks.record(other_path));
        assert_eq!(tasks.entries.len(), 4);
    }

    #[test]
    fn seed_preserves_history_order_and_live_outcomes() {
        let mut tasks = Tasks::default();
        let mut live = completed(task("a"), TaskOutcome::Succeeded);
        live.kind = Some("Build".into());
        tasks.record(live.clone());
        tasks.record(task("live-only"));
        tasks.seed(vec![task("b"), task("a"), task("b")]);
        assert_eq!(tasks.entries, vec![task("b"), live, task("live-only")]);
        assert!(tasks.contains(&task("a")));

        let entries = tasks.drain_pending();
        assert_eq!(entries.len(), 3);
        assert!(tasks.entries.is_empty());
        assert!(!tasks.contains(&task("a")));
        assert!(tasks.record(task("a")));
        tasks.clear();
        assert!(tasks.entries.is_empty());
        assert!(!tasks.contains(&task("a")));
        assert!(tasks.record(task("a")));
    }
}
