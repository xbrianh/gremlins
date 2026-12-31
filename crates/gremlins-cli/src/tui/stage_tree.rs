//! Pure, identity-keyed stage outline for one exact run.

#[cfg(test)]
mod model_tests;

mod executions;
mod models;
mod refresh;
mod tasks;
mod usage;
use gremlins::executor::gremlin::ParallelTry;
use tasks::{Task, Tasks};
pub(crate) mod view;

use super::render_context::Target;
use executions::{CompositeTimings, Execution, Executions};

use gremlins::definition::r#static::StaticDefinition;
use gremlins::events::{CorrId, EventKind, TaskOutcome};
use gremlins::executor::gremlin::RunUsage;
use gremlins::log_record::LogRecord;
use gremlins::stage_spec::node::StageSpec;
use gremlins_magic_bus::HIERARCHY_SEPARATOR;
use refresh::RefreshWindow;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::fmt;
use usage::UsageRefresh;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum StageKind {
    Agent,
    Exec,
    Sequence(String),
    Parallel(String),
}

impl StageKind {
    fn from_spec(spec: &StageSpec) -> Self {
        match spec {
            StageSpec::Agent { .. } => Self::Agent,
            StageSpec::Exec { .. } => Self::Exec,
            StageSpec::Sequence { attrs, .. } => Self::Sequence(attrs.stage_type.clone()),
            StageSpec::Parallel { attrs, .. } => Self::Parallel(attrs.stage_type.clone()),
        }
    }
}

impl fmt::Display for StageKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Agent => "agent",
            Self::Exec => "exec",
            Self::Sequence(label) | Self::Parallel(label) => label,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum RowKind {
    Run,
    Stage(StageKind),
    Child,
    Task,
}

impl RowKind {
    fn supports_children(&self) -> bool {
        matches!(
            self,
            Self::Stage(StageKind::Sequence(label) | StageKind::Parallel(label))
                if label == "parallel"
        )
    }
}

impl fmt::Display for RowKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Run => f.write_str("run"),
            Self::Stage(kind) => write!(f, "{kind}"),
            Self::Child => f.write_str("child"),
            Self::Task => f.write_str("task"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Status {
    Pending,
    Running,
    Done,
    Failed,
    Stopped,
}

impl Status {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Done => "done",
            Self::Failed => "failed",
            Self::Stopped => "stopped",
        }
    }
}

impl fmt::Display for Status {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

const MAX_PENDING_STATUSES: usize = 4096;
const MAX_PENDING_KEY_BYTES: usize = 4096;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum RowKey {
    Root,
    Stage(String),
    Execution {
        path: String,
        stage_run_id: String,
    },
    Child(String),
    Task {
        path: String,
        stage_run_id: String,
        task: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum RowUsageQuery {
    Scope(CorrId),
    Stage {
        run: String,
        path: String,
        descendants: Vec<CorrId>,
    },
}

pub(super) type RowScopes = Vec<(RowKey, RowUsageQuery)>;

impl RowKey {
    fn scope(&self, run_id: &str) -> CorrId {
        match self {
            Self::Root => CorrId::new().with_run(run_id),
            Self::Stage(path) => CorrId::new().with_run(run_id).with_stage(path.as_str()),
            Self::Execution { path, stage_run_id } => CorrId::new()
                .with_run(run_id)
                .with_stage(path.as_str())
                .with_stage_run_id(stage_run_id.as_str()),
            Self::Child(run) => CorrId::new().with_run(run.as_str()),
            Self::Task {
                path,
                stage_run_id,
                task,
            } => CorrId::new()
                .with_run(run_id)
                .with_stage(path.as_str())
                .with_stage_run_id(stage_run_id.as_str())
                .with_task(task.as_str()),
        }
    }
}

#[derive(Debug)]
struct PendingStatus {
    key: RowKey,
    status: Status,
    // A completion supersedes a start on this row, but not on its ancestors.
    last_start: Option<usize>,
    last_boundary: Option<usize>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StageRow {
    pub key: RowKey,
    /// Following-sibling flags for depths 1..=depth. Render ancestors as
    /// vertical lines/spaces and the final flag as a branch/elbow.
    pub connectors: Vec<bool>,
    pub path: String,
    pub name: String,
    pub kind: RowKind,
    pub depth: usize,
    pub status: Status,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct TreeStatuses {
    statuses: Vec<(RowKey, Status)>,
    executions: Vec<Execution>,
    composite_timings: Vec<Execution>,
    direct_timed: HashSet<RowKey>,
    tasks: Vec<Task>,
    models: models::StageModels,
}

#[cfg(test)]
impl TreeStatuses {
    pub(crate) fn flat_statuses(&self) -> Vec<(RowKey, Status)> {
        self.statuses
            .iter()
            .cloned()
            .chain(
                self.executions
                    .iter()
                    .map(|entry| (entry.key(), entry.status)),
            )
            .collect()
    }
}

#[cfg(test)]
impl From<Vec<(RowKey, Status)>> for TreeStatuses {
    fn from(statuses: Vec<(RowKey, Status)>) -> Self {
        let mut snapshot = Self::default();
        for (key, status) in statuses {
            match key {
                RowKey::Execution { path, stage_run_id } => {
                    snapshot
                        .executions
                        .push(Execution::new(path, stage_run_id, status));
                }
                key => snapshot.statuses.push((key, status)),
            }
        }
        snapshot
    }
}

#[derive(Clone, Copy)]
enum TimingSource {
    ExecutionCandidate,
    CompositeOnly,
}

enum TimingDestination {
    Execution { other_pending: usize },
    Composite { other_pending: usize },
    Discard,
}

#[derive(Debug)]
pub(crate) struct StageTree {
    pub run_id: String,
    pub rows: Vec<StageRow>,
    pub cursor: RowKey,
    warned_unknown_boundary: bool,
    loaded: bool,
    load_failed: bool,
    refresh_window: RefreshWindow,
    /// Rows whose last boundary effect was direct, not an inferred ancestor start.
    direct_timed: HashSet<RowKey>,
    pending: Vec<PendingStatus>,
    boundary_order: usize,
    reconnect_order: usize,
    executions: Executions,
    // Own invocation clocks only; never selectable executions or usage scopes.
    composite_timings: CompositeTimings,
    tasks: Tasks,
    models: models::StageModels,
    defer_execution_rows: bool,
    execution_rows_changed: bool,
    pending_task_closures: HashSet<(String, String)>,
    /// Persisted `parallel_tries`: (structural row path, local group, ordinal).
    tries: Vec<(String, String, u64)>,
    /// Keys updated by live frames; persisted seeds never overwrite them.
    live: HashSet<RowKey>,
    /// Child runs whose structural parent awaits fresher parallel metadata.
    unresolved: Vec<(String, Status)>,
    wants_tries: bool,
    tries_failed: bool,
    pub(crate) usage: UsageRefresh,
    usage_cache: view::UsageCache,
    cached_row_scopes: RowScopes,
}

impl StageTree {
    pub(crate) fn new(run_id: String) -> Self {
        Self {
            rows: vec![StageRow {
                key: RowKey::Root,
                connectors: Vec::new(),
                path: String::new(),
                name: run_id.clone(),
                kind: RowKind::Run,
                depth: 0,
                status: Status::Pending,
            }],
            run_id: run_id.clone(),
            cursor: RowKey::Root,
            warned_unknown_boundary: false,
            loaded: false,
            load_failed: false,
            refresh_window: RefreshWindow::default(),
            direct_timed: HashSet::new(),
            pending: Vec::new(),
            boundary_order: 0,
            reconnect_order: 0,
            executions: Executions::default(),
            composite_timings: CompositeTimings::default(),
            tasks: Tasks::default(),
            models: models::StageModels::default(),
            defer_execution_rows: false,
            execution_rows_changed: false,
            pending_task_closures: HashSet::new(),
            tries: Vec::new(),
            live: HashSet::new(),
            unresolved: Vec::new(),
            wants_tries: false,
            tries_failed: false,
            usage: UsageRefresh::default(),
            usage_cache: view::UsageCache::default(),
            cached_row_scopes: vec![(
                RowKey::Root,
                RowUsageQuery::Scope(CorrId::new().with_run(run_id.as_str())),
            )],
        }
    }

    /// Only rows identifying one conversation can be opened with Enter.
    pub(crate) fn cursor_target(&self) -> Option<Target> {
        let row = self.rows.iter().find(|row| row.key == self.cursor)?;
        self.row_target(&row.key)
    }

    fn row_target(&self, key: &RowKey) -> Option<Target> {
        let (path, stage_run_id) = match key {
            RowKey::Root => return Some(Target::from_run(self.run_id.as_str())),
            RowKey::Execution { path, stage_run_id } => (path.clone(), stage_run_id.clone()),
            RowKey::Stage(path) => {
                if !self.rows.iter().any(|row| {
                    row.key == *key
                        && matches!(row.kind, RowKind::Stage(StageKind::Agent | StageKind::Exec))
                }) {
                    return None;
                }
                let mut attempts = self.executions.statuses().filter_map(|(key, _)| match key {
                    RowKey::Execution {
                        path: recorded_path,
                        stage_run_id,
                    } if recorded_path == *path => Some(stage_run_id),
                    _ => None,
                });
                let stage_run_id = attempts.next()?;
                if attempts.next().is_some() {
                    return None;
                }
                (path.clone(), stage_run_id)
            }
            RowKey::Task { .. } | RowKey::Child(_) => return None,
        };
        Some(Target::invocation(self.run_id.as_str(), path, stage_run_id))
    }

    fn replay_pending(&mut self) {
        let mut boundaries = Vec::new();
        for update in std::mem::take(&mut self.pending) {
            if let (RowKey::Stage(path), Some(order)) = (&update.key, update.last_boundary) {
                if !self.rows.iter().any(|row| row.key == update.key) {
                    continue;
                }
                if let Some(start) = update.last_start.filter(|start| *start != order) {
                    boundaries.push((start, path.clone(), Status::Running));
                }
                boundaries.push((order, path.clone(), update.status));
            } else {
                self.apply_status(update.key, update.status, true);
            }
        }
        boundaries.sort_unstable_by_key(|(order, ..)| *order);
        for (order, path, status) in boundaries {
            self.apply_boundary_status(&path, status, order > self.reconnect_order);
        }
    }

    pub(crate) fn load(&mut self, definition: &StaticDefinition) {
        if self.loaded {
            return;
        }
        flatten(&mut self.rows, definition.stages(), "", 1);
        self.loaded = true;
        let pending_tasks = self.tasks.drain_pending();
        for task in pending_tasks {
            if self.contains_task_path(&task.path) {
                self.tasks.record(task);
            }
        }
        self.replay_pending();
        // Loading needs refreshed connectors and usage scopes even without executions.
        self.execution_rows_changed = true;
        self.batch_executions(|tree| {
            let pending = tree
                .composite_timings
                .drain_pending()
                .map(|(entry, live)| (entry, live, TimingSource::CompositeOnly))
                .chain(
                    tree.executions
                        .drain_pending()
                        .map(|(entry, live)| (entry, live, TimingSource::ExecutionCandidate)),
                );
            for (entry, is_live, source) in pending {
                match tree.timing_destination(&entry.path, &entry.stage_run_id, source) {
                    TimingDestination::Composite { .. } => {
                        tree.composite_timings.promote(entry, is_live);
                    }
                    TimingDestination::Execution { .. } => {
                        // Preserve completion tombstones for accepted attempts only.
                        if entry.status == Status::Done {
                            tree.close_execution_tasks(&entry.path, &entry.stage_run_id);
                        }
                        tree.executions.promote(entry, is_live);
                        tree.executions_changed();
                    }
                    TimingDestination::Discard => {}
                }
            }
        });
    }

    /// Usage queries in display order, including structurally attached children.
    pub(super) fn row_scopes(&self) -> RowScopes {
        self.rows
            .iter()
            .enumerate()
            .map(|(index, row)| {
                let query = match &row.key {
                    RowKey::Stage(path) => RowUsageQuery::Stage {
                        run: self.run_id.clone(),
                        path: path.clone(),
                        descendants: self.descendant_child_scopes(index).collect(),
                    },
                    _ => RowUsageQuery::Scope(row.key.scope(&self.run_id)),
                };
                (row.key.clone(), query)
            })
            .collect()
    }

    fn descendant_child_scopes(&self, index: usize) -> impl Iterator<Item = CorrId> + '_ {
        let depth = self.rows[index].depth;
        self.rows[index + 1..]
            .iter()
            .take_while(move |child| child.depth > depth)
            .filter(|child| matches!(child.key, RowKey::Child(_)))
            .map(|child| child.key.scope(&self.run_id))
    }

    /// Install a snapshot unless a newer ledger revision has already been applied.
    pub(crate) fn apply_usage(
        &mut self,
        revision: u64,
        totals: impl IntoIterator<Item = (RowKey, RunUsage)>,
    ) -> bool {
        if !self.usage.apply(revision, totals) {
            return false;
        }
        self.prune_task_totals();
        self.usage_cache.apply(&self.usage.totals, &self.rows);
        true
    }

    pub(crate) fn request_usage(&mut self) {
        self.usage.request();
    }

    pub(super) fn take_usage_request(&mut self) -> Option<RowScopes> {
        self.usage
            .take(self.loaded)
            .then(|| self.cached_row_scopes.clone())
    }

    pub(crate) fn finish_usage(&mut self) {
        self.usage.finish();
    }

    /// Install persisted parallel-group metadata and retry unresolved children.
    pub(crate) fn set_tries(&mut self, tries: Option<&Vec<ParallelTry>>) {
        self.tries = tries
            .into_iter()
            .flatten()
            .map(|entry| {
                (
                    entry.path.join(&HIERARCHY_SEPARATOR.to_string()),
                    entry.group.clone(),
                    entry.ordinal,
                )
            })
            .collect();
        self.wants_tries = false;
        for (run, status) in std::mem::take(&mut self.unresolved) {
            self.apply_status(RowKey::Child(run), status, true);
        }
    }

    pub(crate) fn refresh_tries(
        &mut self,
        result: Result<Option<Vec<ParallelTry>>, String>,
    ) -> Result<(), String> {
        match result {
            Ok(tries) => self.set_tries(tries.as_ref()),
            Err(error) => {
                self.tries_failed = true;
                self.wants_tries = false;
                return Err(error);
            }
        }
        Ok(())
    }

    /// True once per batch of children that could not be placed structurally.
    pub(crate) fn take_tries_request(&mut self) -> bool {
        std::mem::take(&mut self.wants_tries)
    }

    /// Non-pending statuses, for seeding a live tree from persisted history.
    pub(crate) fn statuses(&self) -> TreeStatuses {
        let statuses = self
            .rows
            .iter()
            .filter(|row| {
                matches!(row.key, RowKey::Stage(_) | RowKey::Child(_))
                    && row.status != Status::Pending
            })
            .map(|row| (row.key.clone(), row.status))
            .collect();
        TreeStatuses {
            statuses,
            direct_timed: self.direct_timed.clone(),
            executions: self
                .executions
                .entries()
                .chain(self.executions.pending())
                .cloned()
                .collect(),
            composite_timings: self
                .composite_timings
                .entries()
                .chain(self.composite_timings.pending())
                .cloned()
                .collect(),
            tasks: self.tasks.entries().to_vec(),
            models: self.models.clone(),
        }
    }

    /// Apply persisted statuses without overriding anything seen live.
    pub(crate) fn seed(&mut self, statuses: impl Into<TreeStatuses>) {
        let statuses = statuses.into();
        self.batch_executions(|tree| tree.seed_inner(statuses));
    }

    fn seed_inner(&mut self, statuses: TreeStatuses) {
        self.models.seed(statuses.models);
        let tasks: Vec<_> = statuses
            .tasks
            .into_iter()
            .filter(|task| !self.loaded || self.contains_task_path(&task.path))
            .collect();
        let mut reconcile: HashSet<_> = tasks
            .iter()
            .map(|task| (task.path.clone(), task.stage_run_id.clone()))
            .collect();
        if self.loaded {
            self.tasks.seed(tasks);
        } else {
            self.tasks
                .buffer_seed(tasks, self.pending_total() - self.tasks.pending_len());
        }
        self.executions_changed();
        for (key, status) in statuses.statuses {
            if !self.live.contains(&key) {
                self.apply_status(key, status, true);
            }
        }
        let mut entries = Vec::new();
        let mut composites = Vec::new();
        for entry in statuses.executions {
            reconcile.insert((entry.path.clone(), entry.stage_run_id.clone()));
            entries.extend(self.seed_timing(
                entry,
                TimingSource::ExecutionCandidate,
                &mut composites,
            ));
        }
        if self.executions.seed(entries) {
            self.executions_changed();
        }
        for entry in statuses.composite_timings {
            self.seed_timing(entry, TimingSource::CompositeOnly, &mut composites);
        }
        if !composites.is_empty() {
            self.composite_timings.seed(composites);
        }
        for (path, id) in reconcile {
            if self.executions.is_closed(&path, &id) {
                self.close_execution_tasks(&path, &id);
            }
        }
    }

    /// Start precedence at the notice, even when the definition is still pending.
    pub(crate) fn reconnect(&mut self) {
        if !self.load_failed {
            self.reconnect_order = self.boundary_order;
            self.refresh_window.supersede();
        }
    }

    pub(crate) fn take_refresh(&mut self) -> Option<u64> {
        self.refresh_window.take(self.loaded && !self.load_failed)
    }

    /// An empty scan target with the displayed structure, but no live state.
    pub(crate) fn boundary_scanner(&self) -> Self {
        let mut tree = Self::new(self.run_id.clone());
        tree.rows = self
            .rows
            .iter()
            .filter(|row| matches!(row.key, RowKey::Root | RowKey::Stage(_)))
            .cloned()
            .map(|mut row| {
                row.status = Status::Pending;
                row
            })
            .collect();
        tree.loaded = true;
        tree
    }

    pub(crate) fn boundary_history(&self) -> TreeStatuses {
        let mut history = self.statuses();
        history.statuses.extend(
            self.pending
                .iter()
                .map(|entry| (entry.key.clone(), entry.status)),
        );
        history
    }

    pub(crate) fn refresh(&mut self, generation: u64, history: Option<TreeStatuses>) {
        let protection = self.refresh_window.finish(generation);
        let (Some(protection), Some(history)) = (protection, history) else {
            return;
        };
        if self.load_failed {
            return;
        }
        self.batch_executions(|tree| {
            let mut executions = Vec::new();
            let mut composites = Vec::new();
            for (entries, source) in [
                (history.executions, TimingSource::ExecutionCandidate),
                (history.composite_timings, TimingSource::CompositeOnly),
            ] {
                for entry in entries {
                    match tree.timing_destination(&entry.path, &entry.stage_run_id, source) {
                        TimingDestination::Execution { .. } => executions.push(entry),
                        TimingDestination::Composite { .. } => composites.push(entry),
                        TimingDestination::Discard => {}
                    }
                }
            }
            tree.executions.refresh(executions, &protection);
            tree.composite_timings.refresh(composites, &protection);
            let closed: Vec<_> = tree
                .executions
                .closed()
                .map(|(path, id)| (path.to_owned(), id.to_owned()))
                .collect();
            for (path, id) in closed {
                tree.close_execution_tasks(&path, &id);
            }
            // Store order is invocation order: retained retries follow scanned attempts.
            let last_status: HashMap<_, _> = tree
                .executions
                .entries()
                .chain(tree.composite_timings.entries())
                .map(|entry| (RowKey::Stage(entry.path.clone()), entry.status))
                .collect();
            for (key, status) in history.statuses {
                if !matches!(key, RowKey::Stage(_)) || protection.contains(&key) {
                    continue;
                }
                if history.direct_timed.contains(&key) {
                    tree.apply_status(
                        key.clone(),
                        last_status.get(&key).copied().unwrap_or(status),
                        true,
                    );
                } else {
                    let closed = tree
                        .rows
                        .iter()
                        .any(|row| row.key == key && row.status == Status::Done);
                    if status == Status::Done || !closed {
                        tree.apply_status(key, status, true);
                    }
                }
            }
            tree.executions_changed();
        });
    }

    pub(crate) fn fail_load(&mut self) {
        self.load_failed = true;
        self.refresh_window = RefreshWindow::default();
        self.pending.clear();
        self.tasks.clear();
        self.pending_task_closures.clear();
        self.executions.drain_pending().for_each(drop);
        self.composite_timings.drain_pending().for_each(drop);
        self.loaded = true;
    }

    pub(crate) fn observe(&mut self, frame: &Value) {
        let Ok(record) = LogRecord::from_value(frame) else {
            return;
        };
        self.observe_record(&record);
    }

    pub(crate) fn observe_record(&mut self, record: &LogRecord) {
        let Some(run) = record.corr_id.run() else {
            return;
        };
        if run == self.run_id {
            if let EventKind::StageBoundary {
                stage,
                stage_run_id,
                stage_type,
                ..
            } = &record.event
            {
                if self.loaded
                    && !self.load_failed
                    && !stage.is_empty()
                    && !stage_run_id.is_empty()
                    && !stage_type.is_empty()
                    && !self
                        .rows
                        .iter()
                        .any(|row| matches!(&row.key, RowKey::Stage(path) if path == stage))
                {
                    if !self.warned_unknown_boundary {
                        log::warn!(
                            "Ignoring stage boundary absent from the loaded definition: run={} path={}",
                            self.run_id,
                            stage
                        );
                        self.warned_unknown_boundary = true;
                    }
                    return;
                }
            }
            self.models.observe(record);
            self.observe_boundary(&record.event, record.ts);
            self.observe_task(record);
        } else if is_descendant(run, &self.run_id) {
            self.observe_child(run, &record.event);
        }
    }

    fn contains_task_path(&self, path: &str) -> bool {
        self.rows.iter().any(|row| {
            matches!(&row.key, RowKey::Stage(p) if p == path)
                && row.kind == RowKind::Stage(StageKind::Agent)
        })
    }

    fn pending_total(&self) -> usize {
        self.pending.len()
            + self.executions.pending().len()
            + self.composite_timings.pending().len()
            + self.tasks.pending_len()
    }

    fn close_execution_tasks(&mut self, path: &str, id: &str) {
        if self.defer_execution_rows {
            self.pending_task_closures
                .insert((path.to_owned(), id.to_owned()));
        } else if self.tasks.close(path, id) {
            self.executions_changed();
        }
    }

    fn close_finished_tasks(&mut self) {
        for (path, id) in self.pending_task_closures.drain() {
            if self.tasks.close(&path, &id) {
                self.execution_rows_changed = true;
            }
        }
    }

    fn observe_task(&mut self, record: &LogRecord) {
        let (Some(path), Some(execution), Some(id)) = (
            record.corr_id.stage(),
            record.corr_id.stage_run_id(),
            record.corr_id.task(),
        ) else {
            return;
        };
        let outcome: Option<TaskOutcome> = match &record.event {
            EventKind::TaskFinished { outcome } => Some(*outcome),
            _ => None,
        };
        let task = Task::observation(
            (path, execution, id),
            record.task_kind.clone(),
            record.model.clone(),
            outcome,
            self.executions.is_closed(path, execution),
            record.ts,
        );
        if self.loaded {
            if self.contains_task_path(path) && self.tasks.record(task) {
                self.executions_changed();
            }
        } else {
            self.tasks
                .buffer(task, self.pending_total() - self.tasks.pending_len());
        }
    }

    fn observe_child(&mut self, run: &str, event: &EventKind) {
        let lifecycle = run_status(event);
        self.observe_status(
            RowKey::Child(run.into()),
            lifecycle.unwrap_or(Status::Running),
            lifecycle.is_some(),
            true,
        );
    }

    fn observe_boundary(&mut self, event: &EventKind, ts: u64) {
        if let EventKind::StageBoundary {
            stage,
            stage_run_id,
            stage_type,
            active,
        } = event
        {
            if stage.is_empty() || stage_run_id.is_empty() || stage_type.is_empty() {
                return;
            }
            let status = if *active {
                Status::Running
            } else {
                Status::Done
            };
            let source = if matches!(stage_type.as_str(), "agent" | "exec") {
                TimingSource::ExecutionCandidate
            } else {
                TimingSource::CompositeOnly
            };
            self.observe_timing(stage, stage_run_id, status, (*active, ts), source);
            if !active {
                self.close_execution_tasks(stage, stage_run_id);
            }
            if self.loaded {
                self.apply_boundary_status(stage, status, true);
            } else {
                self.boundary_order += 1;
                let order = self.boundary_order;
                if let Some(update) = self.buffer_status(RowKey::Stage(stage.clone()), status, true)
                {
                    update.status = status;
                    update.last_boundary = Some(order);
                    if *active {
                        update.last_start = update.last_boundary;
                    }
                }
            }
        }
    }

    fn apply_boundary_status(&mut self, stage: &str, status: Status, protect: bool) {
        if status == Status::Running {
            for (index, _) in stage.match_indices(HIERARCHY_SEPARATOR) {
                let key = RowKey::Stage(stage[..index].into());
                self.direct_timed.remove(&key);
                self.observe_status(key, Status::Running, true, protect);
            }
        }
        let key = RowKey::Stage(stage.into());
        self.direct_timed.insert(key.clone());
        self.observe_status(key, status, true, protect);
    }

    fn observe_status(&mut self, key: RowKey, status: Status, overwrite: bool, protect: bool) {
        self.apply_status(key.clone(), status, overwrite);
        if protect {
            self.refresh_window.protect(key.clone());
        }
        self.live.insert(key);
    }

    fn buffer_status(
        &mut self,
        key: RowKey,
        status: Status,
        overwrite: bool,
    ) -> Option<&mut PendingStatus> {
        if let Some(index) = self.pending.iter().position(|update| update.key == key) {
            let update = &mut self.pending[index];
            if overwrite && update.last_boundary.is_none() {
                update.status = status;
            }
            return Some(update);
        }
        let bytes = match &key {
            RowKey::Stage(path) | RowKey::Child(path) => path.len(),
            _ => return None,
        };
        if self.pending_total() >= MAX_PENDING_STATUSES || bytes > MAX_PENDING_KEY_BYTES {
            return None;
        }
        self.pending.push(PendingStatus {
            key,
            status,
            last_start: None,
            last_boundary: None,
        });
        self.pending.last_mut()
    }

    fn apply_status(&mut self, key: RowKey, status: Status, overwrite: bool) -> bool {
        debug_assert!(
            !matches!(key, RowKey::Execution { .. }),
            "execution statuses must go through Executions"
        );
        if !self.loaded {
            return self.buffer_status(key, status, overwrite).is_some();
        }
        if let Some(row) = self.rows.iter_mut().find(|row| row.key == key) {
            if overwrite || row.status == Status::Pending {
                row.status = status;
            }
        } else if let RowKey::Child(run) = &key {
            let Some(parent) = self.child_parent(run) else {
                if self.unresolved.len() < MAX_PENDING_STATUSES {
                    match self.unresolved.iter_mut().find(|(id, _)| id == run) {
                        Some(entry) if overwrite => entry.1 = status,
                        Some(_) => {}
                        None => self.unresolved.push((run.clone(), status)),
                    }
                }
                self.wants_tries = !self.tries_failed;
                return true;
            };
            {
                self.insert_child(
                    parent,
                    StageRow {
                        key: key.clone(),
                        connectors: Vec::new(),
                        path: run.clone(),
                        name: run.clone(),
                        kind: RowKind::Child,
                        depth: self.rows[parent].depth + 1,
                        status,
                    },
                );
            }
        }
        true
    }

    /// Build execution rows and their caches once for a history or pending batch.
    pub(crate) fn batch_executions(&mut self, apply: impl FnOnce(&mut Self)) {
        let was_deferred = std::mem::replace(&mut self.defer_execution_rows, true);
        apply(self);
        self.finish_execution_batch(was_deferred);
    }

    pub(crate) async fn batch_executions_async<T>(
        &mut self,
        apply: impl AsyncFnOnce(&mut Self) -> T,
    ) -> T {
        let was_deferred = std::mem::replace(&mut self.defer_execution_rows, true);
        let result = apply(self).await;
        self.finish_execution_batch(was_deferred);
        result
    }

    fn finish_execution_batch(&mut self, was_deferred: bool) {
        if !was_deferred {
            self.close_finished_tasks();
        }
        self.defer_execution_rows = was_deferred;
        if !was_deferred && std::mem::take(&mut self.execution_rows_changed) {
            self.structure_changed();
        }
    }

    fn timing_destination(&self, path: &str, id: &str, source: TimingSource) -> TimingDestination {
        let composite = if self.loaded {
            match self
                .rows
                .iter()
                .find(|row| matches!(&row.key, RowKey::Stage(p) if p == path))
                .map(|row| &row.kind)
            {
                Some(RowKind::Stage(StageKind::Sequence(_) | StageKind::Parallel(_))) => true,
                Some(RowKind::Stage(StageKind::Agent | StageKind::Exec))
                    if matches!(source, TimingSource::ExecutionCandidate) =>
                {
                    false
                }
                _ => return TimingDestination::Discard,
            }
        } else {
            // An identity stays in its first buffer until the definition is known.
            let matches = |entry: &Execution| entry.path == path && entry.stage_run_id == id;
            if self.composite_timings.pending().iter().any(matches) {
                true
            } else if self.executions.pending().iter().any(matches) {
                false
            } else {
                matches!(source, TimingSource::CompositeOnly)
            }
        };
        let destination_pending = if composite {
            self.composite_timings.pending().len()
        } else {
            self.executions.pending().len()
        };
        let other_pending = self.pending_total() - destination_pending;
        if composite {
            TimingDestination::Composite { other_pending }
        } else {
            TimingDestination::Execution { other_pending }
        }
    }

    fn seed_timing(
        &mut self,
        entry: Execution,
        source: TimingSource,
        composites: &mut Vec<Execution>,
    ) -> Option<Execution> {
        match self.timing_destination(&entry.path, &entry.stage_run_id, source) {
            TimingDestination::Composite { other_pending } => {
                if self.loaded {
                    composites.push(entry);
                } else {
                    self.composite_timings.buffer_seed(entry, other_pending);
                }
            }
            TimingDestination::Execution { other_pending } => {
                if self.loaded {
                    return Some(entry);
                } else {
                    self.executions.buffer_seed(entry, other_pending);
                }
            }
            TimingDestination::Discard => {}
        }
        None
    }

    fn observe_timing(
        &mut self,
        path: &str,
        id: &str,
        status: Status,
        boundary: (bool, u64),
        source: TimingSource,
    ) {
        let accepted = match self.timing_destination(path, id, source) {
            TimingDestination::Composite { other_pending } => {
                if self.loaded {
                    self.composite_timings.record(
                        path.into(),
                        id.into(),
                        status,
                        true,
                        Some(boundary),
                    );
                    true
                } else {
                    self.composite_timings.buffer(
                        path.into(),
                        id.into(),
                        status,
                        true,
                        Some(boundary),
                        other_pending,
                    )
                }
            }
            TimingDestination::Execution { other_pending } => {
                if self.loaded {
                    if self
                        .executions
                        .record(path.into(), id.into(), status, true, Some(boundary))
                    {
                        self.executions_changed();
                    }
                    true
                } else {
                    self.executions.buffer(
                        path.into(),
                        id.into(),
                        status,
                        true,
                        Some(boundary),
                        other_pending,
                    )
                }
            }
            TimingDestination::Discard => false,
        };
        if accepted {
            self.refresh_window.protect(RowKey::Execution {
                path: path.into(),
                stage_run_id: id.into(),
            });
        }
    }

    fn executions_changed(&mut self) {
        if self.defer_execution_rows {
            self.execution_rows_changed = true;
        } else {
            self.structure_changed();
        }
    }

    fn structure_changed(&mut self) {
        self.rebuild_execution_rows();
        self.rebuild_connectors();
        self.request_usage();
    }

    fn fallback_cursor_chain(&self) -> Vec<RowKey> {
        let index = self.cursor_index();
        let depth = self.rows[index].depth;
        self.rows[..index]
            .iter()
            .rev()
            .scan(depth, |depth, row| {
                if row.depth < *depth {
                    *depth = row.depth;
                    Some(Some(row.key.clone()))
                } else {
                    Some(None)
                }
            })
            .flatten()
            .collect()
    }

    fn rebuild_execution_rows(&mut self) {
        let fallback = self.fallback_cursor_chain();
        let rows = std::mem::take(&mut self.rows);
        for parent in rows
            .into_iter()
            .filter(|row| !matches!(row.key, RowKey::Execution { .. } | RowKey::Task { .. }))
        {
            let executions: Vec<_> = self.executions.rows_for(&parent).collect();
            self.rows.push(parent.clone());
            let displayed: std::collections::HashSet<_> = executions
                .iter()
                .filter_map(|row| match &row.key {
                    RowKey::Execution { stage_run_id, .. } => Some(stage_run_id.as_str()),
                    _ => None,
                })
                .collect();
            // A Task can precede its boundary, even after other executions are shown.
            self.tasks
                .append_rows(&mut self.rows, &parent, |id| !displayed.contains(id));
            for execution in &executions {
                self.rows.push(execution.clone());
                if let RowKey::Execution { stage_run_id, .. } = &execution.key {
                    self.tasks
                        .append_rows(&mut self.rows, execution, |id| id == stage_run_id);
                }
            }
        }
        if !self.rows.iter().any(|row| row.key == self.cursor) {
            self.cursor = fallback
                .into_iter()
                .find(|key| self.rows.iter().any(|row| &row.key == key))
                .unwrap_or(RowKey::Root);
        }
        self.prune_task_totals();
    }

    fn prune_task_totals(&mut self) {
        self.usage.totals.retain(|key, _| {
            !matches!(key, RowKey::Task { .. }) || self.rows.iter().any(|row| &row.key == key)
        });
    }

    // Rebuilt only on structural changes; rendering needs no suffix scans.
    fn rebuild_connectors(&mut self) {
        let mut following = Vec::new();
        let mut siblings = vec![false; self.rows.len()];
        for (index, row) in self.rows.iter().enumerate().rev() {
            while following.last().is_some_and(|depth| *depth > row.depth) {
                following.pop();
            }
            siblings[index] = following.last() == Some(&row.depth);
            following.push(row.depth);
        }
        let mut ancestors = Vec::new();
        for (row, sibling) in self.rows.iter_mut().zip(siblings) {
            ancestors.truncate(row.depth.saturating_sub(1));
            if row.depth > 0 {
                ancestors.push(sibling);
            }
            row.connectors.clone_from(&ancestors);
        }
        self.cached_row_scopes = self.row_scopes();
        self.usage_cache.refresh_widths(&self.rows);
    }

    pub(crate) fn covers_run(&self, run: &str) -> bool {
        run == self.run_id || is_descendant(run, &self.run_id)
    }

    // Persisted parallel tries disambiguate repeated local group names in
    // executor child IDs: `{parent}.{local group}.{ordinal}.{child}`.
    fn child_parent(&self, run: &str) -> Option<usize> {
        let suffix = descendant_suffix(run, &self.run_id)?;
        let parts: Vec<_> = suffix.split(HIERARCHY_SEPARATOR).collect();
        let [group, ordinal, child] = parts[..] else {
            return None;
        };
        let ordinal = ordinal.parse::<u64>().ok()?;
        if child.is_empty() {
            return None;
        }
        let candidates: Vec<usize> = (0..self.rows.len())
            .filter(|&index| {
                let row = &self.rows[index];
                matches!(row.key, RowKey::Stage(_))
                    && row.kind.supports_children()
                    && row.name == group
            })
            .collect();
        let tried = candidates.iter().copied().find(|&index| {
            self.tries.iter().any(|(path, name, try_ordinal)| {
                *path == self.rows[index].path && name == group && *try_ordinal == ordinal
            })
        });
        match (tried, candidates.as_slice()) {
            (Some(index), _) => Some(index),
            (None, [only]) => Some(*only),
            _ => None,
        }
    }

    fn insert_child(&mut self, parent: usize, row: StageRow) {
        let end = (parent + 1..self.rows.len())
            .find(|&index| self.rows[index].depth <= self.rows[parent].depth)
            .unwrap_or(self.rows.len());
        self.rows.insert(end, row);
        self.structure_changed();
    }

    pub(crate) fn current_stage(&self) -> Option<&str> {
        self.rows
            .iter()
            .filter(|row| matches!(row.key, RowKey::Stage(_)) && row.status == Status::Running)
            .max_by_key(|row| row.depth)
            .map(|row| row.path.as_str())
    }

    pub(crate) fn cursor_index(&self) -> usize {
        self.rows
            .iter()
            .position(|row| row.key == self.cursor)
            .unwrap_or(0)
    }

    pub(crate) fn move_cursor(&mut self, delta: i32) {
        if self.rows.is_empty() {
            return;
        }
        let index = self.cursor_index();
        let next = (index as i64 + i64::from(delta)).clamp(0, self.rows.len() as i64 - 1) as usize;
        self.cursor.clone_from(&self.rows[next].key);
    }
}

fn descendant_suffix<'a>(run: &'a str, parent: &str) -> Option<&'a str> {
    run.strip_prefix(parent)?.strip_prefix(HIERARCHY_SEPARATOR)
}

fn is_descendant(run: &str, parent: &str) -> bool {
    descendant_suffix(run, parent).is_some()
}

fn run_status(event: &EventKind) -> Option<Status> {
    match event {
        EventKind::RunStarted { .. } => Some(Status::Running),
        EventKind::RunCompleted { exit_code: 0 } => Some(Status::Done),
        EventKind::RunCompleted { .. } | EventKind::RunFailed { .. } => Some(Status::Failed),
        EventKind::RunStopped {} => Some(Status::Stopped),
        _ => None,
    }
}

fn flatten(rows: &mut Vec<StageRow>, stages: &[StageSpec], parent: &str, depth: usize) {
    for stage in stages {
        let name = stage.name();
        let kind = RowKind::Stage(StageKind::from_spec(stage));
        let path = if parent.is_empty() {
            name.into()
        } else {
            format!("{parent}{HIERARCHY_SEPARATOR}{name}")
        };
        rows.push(StageRow {
            key: RowKey::Stage(path.clone()),
            connectors: Vec::new(),
            path: path.clone(),
            name: name.into(),
            kind,
            depth,
            status: Status::Pending,
        });
        // Parallel branches execute in child runs, shown as child rows.
        if matches!(stage, StageSpec::Sequence { .. }) {
            flatten(rows, stage.body(), &path, depth + 1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::HashMap;

    fn task_record(id: &str, execution: &str, kind: Option<&str>, end: bool) -> LogRecord {
        LogRecord {
            ts: 0,
            seq: 1,
            corr_id: CorrId::new()
                .with_run("run")
                .with_stage("loop.work")
                .with_stage_run_id(execution)
                .with_task(id),
            model: None,
            task_kind: kind.map(str::to_owned),
            event: if end {
                EventKind::TaskFinished {
                    outcome: TaskOutcome::Succeeded,
                }
            } else {
                EventKind::LogLine {
                    level: gremlins::events::LogLevel::Info,
                    line: "task: begin".into(),
                }
            },
        }
    }

    fn task_entries(tree: &StageTree) -> Vec<(&str, usize)> {
        tree.rows
            .iter()
            .filter(|row| row.kind == RowKind::Task)
            .map(|row| (row.name.as_str(), row.depth))
            .collect()
    }

    #[test]
    fn tasks_are_nested_buffered_and_retained_after_completion() {
        for buffered in [false, true] {
            let mut tree = StageTree::new("run".into());
            if !buffered {
                tree.load(&repeated_definition());
            }
            tree.observe(&execution_boundary("loop.work", "a", true));
            for (id, kind) in [
                ("1.aaaa", Some("Scout")),
                ("1.aaaa.3.bbbb", None),
                ("2.cccc", None),
            ] {
                tree.observe_record(&task_record(id, "a", kind, false));
            }
            tree.load(&repeated_definition());
            assert_eq!(
                task_entries(&tree),
                vec![("Scout aaaa", 3), ("Task bbbb", 4), ("Task cccc", 3)]
            );
            let mut invalid = task_record("9.nope", "a", None, false);
            invalid.corr_id = CorrId::new()
                .with_run("run")
                .with_stage("loop.work")
                .with_task("9.nope");
            tree.observe_record(&invalid);
            invalid.corr_id = CorrId::new()
                .with_run("run")
                .with_stage("loop.check")
                .with_stage_run_id("a")
                .with_task("9.nope");
            tree.observe_record(&invalid);
            invalid.corr_id = CorrId::new()
                .with_run("run.child")
                .with_stage("loop.work")
                .with_stage_run_id("a")
                .with_task("9.nope");
            tree.observe_record(&invalid);
            assert_eq!(task_entries(&tree).len(), 3);
            tree.cursor = task_record("1.aaaa.3.bbbb", "a", None, false)
                .corr_id
                .task()
                .map(|task| RowKey::Task {
                    path: "loop.work".into(),
                    stage_run_id: "a".into(),
                    task: task.into(),
                })
                .unwrap();
            tree.observe_record(&task_record("1.aaaa.3.bbbb", "a", None, true));
            assert_eq!(
                tree.cursor,
                RowKey::Task {
                    path: "loop.work".into(),
                    stage_run_id: "a".into(),
                    task: "1.aaaa.3.bbbb".into()
                }
            );
            tree.observe_record(&task_record("1.aaaa.3.bbbb", "a", None, false));
            tree.observe_record(&task_record("1.aaaa.4.dddd", "a", None, false));
            tree.observe_record(&task_record("1.aaaa", "a", None, true));
            assert!(matches!(&tree.cursor, RowKey::Task { task, .. } if task == "1.aaaa.3.bbbb"));
            assert_eq!(
                task_entries(&tree),
                vec![
                    ("Scout aaaa", 3),
                    ("Task bbbb", 4),
                    ("Task dddd", 4),
                    ("Task cccc", 3)
                ]
            );
            tree.observe(&execution_boundary("loop.work", "b", true));
            tree.observe_record(&task_record("1.eeee", "b", None, false));
            assert_eq!(
                task_entries(&tree),
                vec![
                    ("Scout aaaa", 4),
                    ("Task bbbb", 5),
                    ("Task dddd", 5),
                    ("Task cccc", 4),
                    ("Task eeee", 4)
                ]
            );
            tree.observe(&execution_boundary("loop.work", "a", false));
            assert_eq!(task_entries(&tree).len(), 5);
            let mut seeded = StageTree::new("run".into());
            seeded.load(&repeated_definition());
            seeded.observe_record(&task_record("1.eeee", "b", None, true));
            seeded.seed(tree.statuses());
            assert_eq!(task_entries(&seeded).len(), 5);
        }
    }

    #[test]
    fn buffered_execution_completion_keeps_tasks_closed_after_load() {
        for is_live in [false, true] {
            let mut tree = StageTree::new("run".into());
            tree.observe_record(&task_record("1.aaaa", "a", None, false));
            if is_live {
                tree.observe(&execution_boundary("loop.work", "a", false));
            } else {
                // Exercise historical pending replay independently of seed reconciliation.
                tree.executions.buffer_seed(
                    Execution::new("loop.work".into(), "a".into(), Status::Done),
                    tree.tasks.pending_len(),
                );
            }
            tree.load(&repeated_definition());
            assert_eq!(task_entries(&tree), vec![("Task aaaa", 3)]);
            assert!(tree.tasks.entries()[0].inferred_stopped);
            // Even a repeated execution start cannot undo inferred completion.
            tree.observe(&execution_boundary("loop.work", "a", true));
            tree.observe_record(&task_record("1.aaaa", "a", None, false));
            assert_eq!(task_entries(&tree), vec![("Task aaaa", 3)]);
        }
    }

    #[test]
    fn nested_batches_reconcile_each_completion_only_at_outer_flush() {
        let mut tree = StageTree::new("run".into());
        tree.load(&repeated_definition());
        tree.observe_record(&task_record("1.aaaa", "a", None, false));
        tree.batch_executions(|tree| {
            tree.batch_executions(|tree| {
                tree.observe(&execution_boundary("loop.work", "a", false));
                tree.observe(&execution_boundary("loop.work", "a", false));
            });
            assert_eq!(tree.pending_task_closures.len(), 1);
            assert!(!tree.tasks.entries()[0].inferred_stopped);
            tree.batch_executions(|_| {});
            assert_eq!(tree.pending_task_closures.len(), 1);
            assert!(!tree.tasks.entries()[0].inferred_stopped);
        });
        assert!(tree.pending_task_closures.is_empty());
        assert!(tree.tasks.entries()[0].inferred_stopped);
        assert_eq!(task_entries(&tree), vec![("Task aaaa", 3)]);
        tree.batch_executions(|_| {});
        assert!(tree.pending_task_closures.is_empty());
    }

    #[test]
    fn task_history_completion_and_order_retain_terminal_rows_and_usage() {
        let mut history = StageTree::new("run".into());
        history.load(&repeated_definition());
        history.observe_record(&task_record("1.aaaa", "a", Some("Scout"), false));
        history.observe_record(&task_record("2.bbbb", "a", None, true));
        let mut live = StageTree::new("run".into());
        live.load(&repeated_definition());
        live.observe_record(&task_record("3.cccc", "a", None, false));
        live.observe_record(&task_record("2.bbbb", "a", None, false));
        live.seed(history.statuses());
        assert_eq!(
            task_entries(&live),
            vec![("Scout aaaa", 3), ("Task bbbb", 3), ("Task cccc", 3)]
        );
        live.observe_record(&task_record("1.aaaa", "a", None, true));
        let removed = task_record("1.aaaa", "a", None, false);
        let key = RowKey::Task {
            path: "loop.work".into(),
            stage_run_id: "a".into(),
            task: removed.corr_id.task().unwrap().into(),
        };
        live.apply_usage(1, [(key.clone(), RunUsage::default())]);
        assert!(live.usage.totals.contains_key(&key));
        live.seed(history.statuses());
        assert_eq!(
            task_entries(&live),
            vec![("Scout aaaa", 3), ("Task bbbb", 3), ("Task cccc", 3)]
        );
    }

    fn task_key(id: &str, execution: &str) -> RowKey {
        RowKey::Task {
            path: "loop.work".into(),
            stage_run_id: execution.into(),
            task: id.into(),
        }
    }

    fn task_status(tree: &StageTree, id: &str, execution: &str) -> Status {
        tree.rows
            .iter()
            .find(|row| row.key == task_key(id, execution))
            .unwrap()
            .status
    }

    #[test]
    fn refresh_closes_recovered_attempt_tasks_but_keeps_live_retry_running() {
        let mut tree = StageTree::new("run".into());
        tree.load(&repeated_definition());
        tree.observe(&execution_boundary("loop.work", "a", true));
        tree.observe_record(&task_record("1.aaaa", "a", None, false));
        assert_eq!(task_status(&tree, "1.aaaa", "a"), Status::Running);

        tree.reconnect();
        let generation = tree.take_refresh().unwrap();
        tree.observe(&execution_boundary("loop.work", "b", true));
        tree.observe_record(&task_record("1.aaaa", "b", None, false));

        let mut scanner = tree.boundary_scanner();
        scanner.observe(&execution_boundary("loop.work", "a", true));
        scanner.observe(&execution_boundary("loop.work", "a", false));
        tree.refresh(generation, Some(scanner.boundary_history()));

        assert_eq!(task_status(&tree, "1.aaaa", "a"), Status::Stopped);
        assert_eq!(task_status(&tree, "1.aaaa", "b"), Status::Running);
    }

    #[test]
    fn selected_nested_tasks_survive_parent_child_and_execution_completion() {
        let mut tree = StageTree::new("run".into());
        tree.load(&repeated_definition());
        tree.observe(&execution_boundary("loop.work", "a", true));
        for id in ["1.root", "1.root.2.parent", "1.root.2.parent.3.child"] {
            tree.observe_record(&task_record(id, "a", None, false));
        }
        let parent = "1.root.2.parent";
        let child = "1.root.2.parent.3.child";
        tree.cursor = task_key(parent, "a");
        tree.observe_record(&task_record(parent, "a", None, true));
        assert_eq!(tree.cursor, task_key(parent, "a"));
        assert_eq!(task_status(&tree, parent, "a"), Status::Done);
        assert_eq!(task_status(&tree, child, "a"), Status::Running);
        assert_eq!(
            task_entries(&tree),
            vec![("Task root", 3), ("Task parent", 4), ("Task child", 5)]
        );
        tree.cursor = task_key(child, "a");
        tree.observe_record(&task_record(child, "a", None, true));
        assert_eq!(tree.cursor, task_key(child, "a"));
        assert_eq!(task_status(&tree, child, "a"), Status::Done);
        tree.observe(&execution_boundary("loop.work", "a", false));
        assert_eq!(tree.cursor, task_key(child, "a"));
        assert_eq!(task_status(&tree, "1.root", "a"), Status::Stopped);
        assert_eq!(task_status(&tree, parent, "a"), Status::Done);
        assert_eq!(task_status(&tree, child, "a"), Status::Done);
        assert_eq!(task_entries(&tree).len(), 3);
    }

    #[test]
    fn repeated_task_ids_have_independent_execution_outcomes() {
        let mut tree = StageTree::new("run".into());
        tree.load(&repeated_definition());
        for execution in ["a", "b"] {
            tree.observe(&execution_boundary("loop.work", execution, true));
            tree.observe_record(&task_record("1.same", execution, None, false));
        }
        tree.cursor = task_key("1.same", "b");
        tree.observe_record(&task_record("1.same", "a", None, true));
        tree.observe(&execution_boundary("loop.work", "a", false));
        assert_eq!(task_status(&tree, "1.same", "a"), Status::Done);
        assert_eq!(task_status(&tree, "1.same", "b"), Status::Running);
        assert_eq!(tree.cursor, task_key("1.same", "b"));
        tree.observe(&execution_boundary("loop.work", "b", false));
        assert_eq!(task_status(&tree, "1.same", "b"), Status::Stopped);
        assert_eq!(
            task_entries(&tree),
            vec![("Task same", 4), ("Task same", 4)]
        );
    }

    #[test]
    fn closure_before_definition_retains_tasks_and_explicit_failure_wins() {
        for finish_before_load in [false, true] {
            let mut tree = StageTree::new("run".into());
            tree.observe(&execution_boundary("loop.work", "a", false));
            tree.observe_record(&task_record("1.failed", "a", None, false));
            tree.observe_record(&task_record("2.stopped", "a", None, false));
            let mut failed = task_record("1.failed", "a", None, true);
            failed.event = EventKind::TaskFinished {
                outcome: TaskOutcome::Failed,
            };
            if finish_before_load {
                tree.observe_record(&failed);
            }
            tree.load(&repeated_definition());
            if !finish_before_load {
                assert_eq!(task_status(&tree, "1.failed", "a"), Status::Stopped);
                tree.observe_record(&failed);
            }
            tree.observe_record(&task_record("1.failed", "a", None, false));
            assert_eq!(task_status(&tree, "1.failed", "a"), Status::Failed);
            assert_eq!(task_status(&tree, "2.stopped", "a"), Status::Stopped);
            assert_eq!(task_entries(&tree).len(), 2);
        }
    }

    #[test]
    fn live_explicit_task_outcome_beats_history() {
        for buffered in [false, true] {
            let mut history = StageTree::new("run".into());
            history.load(&repeated_definition());
            history.observe_record(&task_record("1.same", "a", None, true));
            history.observe(&execution_boundary("loop.work", "a", false));
            let mut live = StageTree::new("run".into());
            if !buffered {
                live.load(&repeated_definition());
            }
            let mut failed = task_record("1.same", "a", None, true);
            failed.event = EventKind::TaskFinished {
                outcome: TaskOutcome::Failed,
            };
            live.observe_record(&failed);
            live.seed(history.statuses());
            live.load(&repeated_definition());
            assert_eq!(task_status(&live, "1.same", "a"), Status::Failed);
            live.observe_record(&task_record("1.same", "a", None, false));
            live.seed(history.statuses());
            assert_eq!(task_status(&live, "1.same", "a"), Status::Failed);
        }
    }

    #[test]
    fn tasks_preceding_their_execution_boundary_stay_visible() {
        let mut tree = StageTree::new("run".into());
        tree.load(&repeated_definition());
        for id in ["a", "b"] {
            tree.observe(&execution_boundary("loop.work", id, true));
        }
        tree.observe_record(&task_record("1.parent.2.child", "c", None, false));
        tree.observe_record(&task_record("1.parent", "c", Some("Scout"), false));
        assert_eq!(
            task_entries(&tree),
            vec![("Scout parent", 3), ("Task child", 4)]
        );
        let selected = RowKey::Task {
            path: "loop.work".into(),
            stage_run_id: "c".into(),
            task: "1.parent.2.child".into(),
        };
        tree.cursor = selected.clone();
        tree.observe(&execution_boundary("loop.work", "c", true));
        assert_eq!(
            task_entries(&tree),
            vec![("Scout parent", 4), ("Task child", 5)]
        );
        assert_eq!(tree.cursor, selected);
        let parent_index = tree
            .rows
            .iter()
            .position(|row| row.name == "Scout parent")
            .unwrap();
        assert_eq!(
            tree.rows[parent_index - 1].key,
            execution_key("loop.work", "c")
        );
        assert!(tree.take_usage_request().is_some());
    }

    #[test]
    fn preload_history_overlap_consumes_only_one_pending_slot() {
        let mut tree = StageTree::new("run".into());
        for index in 0..MAX_PENDING_STATUSES - 1 {
            tree.observe_record(&task_record(&format!("1.{index}"), "a", None, false));
        }
        let mut history = StageTree::new("run".into());
        history.load(&repeated_definition());
        history.observe_record(&task_record("1.0", "a", Some("Scout"), false));
        history.observe_record(&task_record("2.last", "a", None, false));
        history.observe_record(&task_record("3.excess", "a", None, false));
        tree.seed(history.statuses());
        assert_eq!(tree.tasks.pending_len(), MAX_PENDING_STATUSES);
        assert_eq!(tree.tasks.entries()[0].task, "1.0");
        assert_eq!(tree.tasks.entries()[1].task, "2.last");
        assert!(!tree
            .tasks
            .entries()
            .iter()
            .any(|task| task.task == "3.excess"));
        tree.load(&repeated_definition());
        assert_eq!(task_entries(&tree).len(), MAX_PENDING_STATUSES);
        assert_eq!(task_entries(&tree)[..2], [("Scout 0", 3), ("Task last", 3)]);
    }

    #[test]
    fn task_pending_limits_are_shared_and_bound_keys() {
        let mut tree = StageTree::new("run".into());
        tree.observe(&execution_boundary("loop.work", "a", true));
        for index in 0..MAX_PENDING_STATUSES {
            tree.observe_record(&task_record(&format!("1.{index}"), "a", None, false));
        }
        assert_eq!(tree.pending_total(), MAX_PENDING_STATUSES);
        let count = tree.tasks.pending_len();
        tree.observe_record(&task_record("2.extra", "a", None, false));
        assert_eq!(tree.tasks.pending_len(), count);
        let mut tree = StageTree::new("run".into());
        tree.observe_record(&task_record(
            &"x".repeat(MAX_PENDING_KEY_BYTES),
            "a",
            None,
            false,
        ));
        assert!(tree.tasks.entries().is_empty());
    }

    fn execution_key(path: &str, id: &str) -> RowKey {
        RowKey::Execution {
            path: path.into(),
            stage_run_id: id.into(),
        }
    }

    fn repeated_definition() -> StaticDefinition {
        StaticDefinition::from_expanded_bytes(
            &serde_json::to_vec(&json!({
                "name": "repeat", "default_model": "openai/true",
                "stages": [{"name": "loop", "type": "sequence", "max-iterations": 3, "body": [
                    {"name": "work", "type": "agent", "prompt": ["work"]},
                    {"name": "check", "type": "exec", "options": {"cmds": ["true"]}}
                ]}]
            }))
            .unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn unknown_nested_boundary_cannot_reopen_completed_sequence_or_seed_models() {
        let mut tree = StageTree::new("run".into());
        tree.load(&repeated_definition());
        let mut completed = execution_boundary("loop", "sequence", false);
        completed["event"]["stage_type"] = json!("sequence");
        tree.observe(&completed);
        let rows = tree.rows.clone();
        let scopes = tree.row_scopes();
        let cursor = tree.cursor_index();
        let target = tree.cursor_target();
        assert_eq!(rows[1].status, Status::Done);
        let names: Vec<_> = tree
            .rows
            .iter()
            .map(|row| tree.display_name(row).into_owned())
            .collect();
        let mut unknown = execution_boundary("loop.missing", "unknown", true);
        unknown["model"] = json!("model://ignored");
        tree.observe(&unknown);
        assert_eq!(tree.rows, rows);
        assert_eq!(tree.row_scopes(), scopes);
        assert_eq!(tree.cursor_index(), cursor);
        assert_eq!(tree.cursor_target(), target);
        assert_eq!(
            tree.rows
                .iter()
                .map(|row| tree.display_name(row).into_owned())
                .collect::<Vec<_>>(),
            names
        );
    }

    fn execution_boundary(path: &str, id: &str, active: bool) -> Value {
        frame(
            "run",
            json!({"type": "stage_boundary", "stage": path,
            "stage_run_id": id, "stage_type": "agent", "active": active}),
        )
    }

    #[test]
    fn watch_enter_resolves_exact_tree_conversations() {
        use crate::tui::app::{ActiveRun, App, Target};

        let mut app = App::new("test-project".to_owned());
        app.active_runs
            .insert("run".into(), ActiveRun::new("running"));
        app.watch_selection = Some("run".into());
        app.watch_following = Some("run".into());
        let mut tree = StageTree::new("run".into());
        tree.load(&repeated_definition());
        app.watch_tree = Some(tree);
        for (path, id) in [("loop.work", "a"), ("loop.check", "sibling")] {
            let start = execution_boundary(path, id, true);
            app.observe_lifecycle_frame(&start);
            app.watch_tree.as_mut().unwrap().observe(&start);
        }
        app.watch_tree.as_mut().unwrap().cursor = RowKey::Stage("loop.work".into());
        let prior = app.watch_target().unwrap();
        assert_eq!(prior, Target::invocation("run", "loop.work", "a"));
        app.select_composer(prior.clone());

        for (id, active) in [("a", false), ("b", true)] {
            let boundary = execution_boundary("loop.work", id, active);
            app.observe_lifecycle_frame(&boundary);
            app.watch_tree.as_mut().unwrap().observe(&boundary);
        }
        assert_eq!(app.watch_target(), None);
        for id in ["a", "b"] {
            app.watch_tree.as_mut().unwrap().cursor = execution_key("loop.work", id);
            assert_eq!(
                app.watch_target(),
                Some(Target::invocation("run", "loop.work", id))
            );
            assert_eq!(app.selected_target, prior);
        }

        app.watch_selection = Some(
            app.live_executions
                .values()
                .find(|execution| execution.stage_run_id == "b")
                .unwrap()
                .key(),
        );
        app.watch_tree.as_mut().unwrap().cursor = RowKey::Root;
        assert_eq!(app.watch_target(), Some(Target::from_run("run")));

        let mut history = StageTree::new("run".into());
        history.load(&repeated_definition());
        history.observe(&execution_boundary("loop.work", "historical", false));
        let mut seeded = StageTree::new("run".into());
        seeded.load(&repeated_definition());
        seeded.seed(history.statuses());
        seeded.cursor = RowKey::Stage("loop.work".into());
        app.watch_tree = Some(seeded);
        assert_eq!(
            app.watch_target(),
            Some(Target::invocation("run", "loop.work", "historical"))
        );
    }

    #[test]
    fn repeated_executions_keep_status_scope_connectors_and_cursor() {
        let mut tree = StageTree::new("run".into());
        tree.load(&repeated_definition());
        tree.observe(&execution_boundary("loop.work", "a", true));
        tree.observe(&execution_boundary("loop.work", "a", false));
        assert!(!tree
            .rows
            .iter()
            .any(|row| matches!(row.key, RowKey::Execution { .. })));
        tree.take_usage_request().unwrap();
        tree.finish_usage();
        tree.observe(&execution_boundary("loop.work", "b", true));
        let rows: Vec<_> = tree
            .rows
            .iter()
            .filter(|row| matches!(row.key, RowKey::Execution { .. }))
            .collect();
        assert_eq!(rows.len(), 2);
        assert_eq!(
            (&rows[0].name, rows[0].status),
            (&"#1".to_owned(), Status::Done)
        );
        assert_eq!(
            (&rows[1].name, rows[1].status),
            (&"#2".to_owned(), Status::Running)
        );
        assert_eq!(rows[0].connectors, vec![false, true, true]);
        assert_eq!(rows[1].connectors, vec![false, true, false]);
        assert_eq!(rows[1].depth, 3);
        assert_eq!(rows[1].kind, RowKind::Stage(StageKind::Agent));
        let scopes = tree.take_usage_request().unwrap();
        assert_eq!(
            scopes
                .iter()
                .find(|(key, _)| *key == execution_key("loop.work", "b"))
                .unwrap()
                .1,
            RowUsageQuery::Scope(
                CorrId::new()
                    .with_run("run")
                    .with_stage("loop.work")
                    .with_stage_run_id("b")
            )
        );
        assert_eq!(
            scopes
                .iter()
                .find(|(key, _)| *key == RowKey::Stage("loop".into()))
                .unwrap()
                .1,
            RowUsageQuery::Stage {
                run: "run".into(),
                path: "loop".into(),
                descendants: vec![]
            }
        );
        tree.cursor = execution_key("loop.work", "a");
        tree.observe(&execution_boundary("loop.work", "c", true));
        assert_eq!(
            tree.rows[tree.cursor_index()].key,
            execution_key("loop.work", "a")
        );
        assert_eq!(tree.rows[tree.cursor_index() + 2].name, "#3");
        for path in ["loop", "missing", "loop.parallel.internal"] {
            for id in ["a", "b"] {
                tree.observe(&execution_boundary(path, id, true));
            }
        }
        assert_eq!(tree.executions.statuses().count(), 3);
        for id in ["a", "b"] {
            tree.observe(&execution_boundary("loop.check", id, true));
        }
        assert_eq!(
            tree.rows
                .iter()
                .find(|row| row.key == execution_key("loop.check", "b"))
                .unwrap()
                .kind,
            RowKind::Stage(StageKind::Exec)
        );
    }

    #[test]
    fn execution_history_merges_live_status_and_preserves_hidden_first_execution() {
        let mut history = StageTree::new("run".into());
        history.load(&repeated_definition());
        history.observe(&execution_boundary("loop.work", "a", false));
        let mut tree = StageTree::new("run".into());
        tree.load(&repeated_definition());
        tree.seed(history.statuses());
        assert_eq!(tree.executions.statuses().count(), 1);
        history.observe(&execution_boundary("loop.work", "b", false));
        tree.observe(&execution_boundary("loop.work", "b", true));
        tree.seed(history.statuses());
        assert_eq!(
            tree.executions
                .statuses()
                .map(|(key, _)| key)
                .collect::<Vec<_>>(),
            vec![
                execution_key("loop.work", "a"),
                execution_key("loop.work", "b")
            ]
        );
        assert_eq!(
            tree.executions.statuses().collect::<Vec<_>>()[1].1,
            Status::Running
        );
        tree.observe(&execution_boundary("loop.work", "b", false));
        assert_eq!(tree.executions.statuses().count(), 2);

        let mut late = StageTree::new("run".into());
        late.load(&repeated_definition());
        late.observe(&execution_boundary("loop.work", "b", true));
        late.seed(history.statuses());
        let executions = late.executions.statuses().collect::<Vec<_>>();
        assert_eq!(executions[0].0, execution_key("loop.work", "a"));
        assert_eq!(executions[1].0, execution_key("loop.work", "b"));
        assert_eq!(executions[1].1, Status::Running);
    }

    #[test]
    fn composite_boundaries_and_parallel_internal_stages_have_no_executions() {
        let mut tree = StageTree::new("run".into());
        tree.load(&definition());
        for path in ["outer", "outer.fork", "outer.fork.leaf", "unknown"] {
            for id in ["a", "b"] {
                tree.observe(&execution_boundary(path, id, true));
                tree.observe(&execution_boundary(path, id, false));
            }
        }
        assert!(tree.executions.statuses().next().is_none());
        assert!(!tree
            .rows
            .iter()
            .any(|row| matches!(row.key, RowKey::Execution { .. })));
    }

    #[test]
    fn execution_preload_seeds_preserve_order_and_live_provenance() {
        let mut tree = StageTree::new("run".into());
        tree.seed(vec![
            (execution_key("loop.work", "a"), Status::Running),
            (execution_key("loop.work", "b"), Status::Done),
            (execution_key("loop.work", "a"), Status::Done),
            (execution_key("loop", "invalid"), Status::Done),
            (execution_key("missing", "invalid"), Status::Done),
        ]);
        tree.observe(&execution_boundary("loop.work", "b", true));
        tree.seed(vec![(execution_key("loop.work", "b"), Status::Done)]);
        tree.load(&repeated_definition());
        assert_eq!(
            tree.executions.statuses().collect::<Vec<_>>(),
            vec![
                (execution_key("loop.work", "a"), Status::Done),
                (execution_key("loop.work", "b"), Status::Running),
            ]
        );
        let names: Vec<_> = tree
            .rows
            .iter()
            .filter(|row| matches!(row.key, RowKey::Execution { .. }))
            .map(|row| row.name.as_str())
            .collect();
        assert_eq!(names, vec!["#1", "#2"]);
        tree.seed(vec![
            (execution_key("loop.work", "a"), Status::Failed),
            (execution_key("loop.work", "b"), Status::Done),
        ]);
        assert_eq!(
            tree.executions.statuses().collect::<Vec<_>>(),
            vec![
                (execution_key("loop.work", "a"), Status::Failed),
                (execution_key("loop.work", "b"), Status::Running),
            ]
        );
    }

    #[test]
    fn execution_preload_seeds_share_pending_limits() {
        let mut tree = StageTree::new("run".into());
        tree.seed(
            (0..=MAX_PENDING_STATUSES)
                .map(|id| (execution_key("loop.work", &id.to_string()), Status::Done))
                .collect::<Vec<_>>(),
        );
        assert_eq!(tree.executions.pending().len(), MAX_PENDING_STATUSES);
        tree.load(&repeated_definition());
        assert_eq!(tree.executions.statuses().count(), MAX_PENDING_STATUSES);
        let mut tree = StageTree::new("run".into());
        tree.seed(vec![(
            execution_key("loop.work", &"x".repeat(MAX_PENDING_KEY_BYTES)),
            Status::Done,
        )]);
        assert!(tree.executions.pending().is_empty());
    }

    #[test]
    fn execution_pending_replays_in_first_boundary_order_and_respects_limits() {
        let mut tree = StageTree::new("run".into());
        for (id, active) in [("a", true), ("a", false), ("b", true)] {
            tree.observe(&execution_boundary("loop.work", id, active));
        }
        tree.load(&repeated_definition());
        let executions = tree.executions.statuses().collect::<Vec<_>>();
        assert_eq!(executions.len(), 2);
        assert_eq!(executions[0].1, Status::Done);
        let mut tree = StageTree::new("run".into());
        tree.observe(&execution_boundary(
            "loop.work",
            &"x".repeat(MAX_PENDING_KEY_BYTES),
            true,
        ));
        assert!(tree.executions.pending().is_empty());
        assert!(!tree.executions.is_live(&execution_key(
            "loop.work",
            &"x".repeat(MAX_PENDING_KEY_BYTES)
        )));
        for n in 0..MAX_PENDING_STATUSES + 10 {
            tree.observe(&execution_boundary("loop.work", &n.to_string(), true));
        }
        tree.observe(&execution_boundary("loop.work", "0", false));
        assert_eq!(
            tree.pending.len() + tree.executions.pending().len(),
            MAX_PENDING_STATUSES
        );
        let execution_count = tree.executions.pending().len();
        assert!(tree
            .executions
            .pending()
            .iter()
            .all(|entry| match entry.key() {
                RowKey::Execution { path, stage_run_id } =>
                    path.len() + stage_run_id.len() <= MAX_PENDING_KEY_BYTES,
                _ => false,
            }));
        let dropped = execution_key("loop.work", &MAX_PENDING_STATUSES.to_string());
        assert!(!tree.executions.is_live(&dropped));
        tree.load(&repeated_definition());
        let executions = tree.executions.statuses().collect::<Vec<_>>();
        assert_eq!(executions.len(), execution_count);
        assert_eq!(executions[0].1, Status::Done);
        tree.seed(vec![(dropped.clone(), Status::Done)]);
        assert!(tree.executions.statuses().any(|(key, _)| key == dropped));
    }

    #[test]
    fn composite_boundaries_share_pending_capacity_without_creating_executions() {
        let mut tree = StageTree::new("run".into());
        for n in 0..MAX_PENDING_STATUSES + 10 {
            for (path, kind) in [("loop", "sequence"), ("fork", "parallel")] {
                tree.observe(&frame(
                    "run",
                    json!({
                        "type": "stage_boundary", "stage": path,
                        "stage_run_id": n.to_string(), "stage_type": kind, "active": true
                    }),
                ));
            }
        }
        assert!(tree.executions.pending().is_empty());
        assert_eq!(tree.pending_total(), MAX_PENDING_STATUSES);
        tree.load(&repeated_definition());
        tree.observe(&execution_boundary("loop.work", "a", false));
        assert_eq!(tree.executions.statuses().count(), 1);
        for path in ["loop", "missing"] {
            tree.observe(&execution_boundary(path, "rejected", true));
            assert!(!tree.executions.is_live(&execution_key(path, "rejected")));
        }
        assert_eq!(tree.executions.statuses().count(), 1);
    }

    #[test]
    fn execution_batch_defers_rows_until_all_boundaries_are_replayed() {
        let mut tree = StageTree::new("run".into());
        tree.load(&repeated_definition());
        tree.batch_executions(|tree| {
            for id in ["a", "b", "c"] {
                tree.observe(&execution_boundary("loop.work", id, false));
            }
            assert!(!tree
                .rows
                .iter()
                .any(|row| matches!(row.key, RowKey::Execution { .. })));
        });
        let mut live = StageTree::new("run".into());
        live.load(&repeated_definition());
        for id in ["a", "b", "c"] {
            live.observe(&execution_boundary("loop.work", id, false));
        }
        assert_eq!(tree.rows, live.rows);
        assert_eq!(tree.cached_row_scopes, live.cached_row_scopes);
    }

    #[test]
    fn usage_scopes_follow_structure_and_typed_identities() {
        let mut tree = StageTree::new("root".into());
        tree.load(&definition());
        tree.observe(&boundary("root.fork.0.a", "work", true));
        tree.observe(&boundary("root.fork.0.b", "work", true));
        let scopes: HashMap<_, _> = tree.row_scopes().into_iter().collect();
        let root = CorrId::new().with_run("root");
        let child = CorrId::new().with_run("root.fork.0.a");
        assert_eq!(scopes[&RowKey::Root], RowUsageQuery::Scope(root.clone()));
        assert_eq!(
            scopes[&RowKey::Stage("outer".into())],
            RowUsageQuery::Stage {
                run: "root".into(),
                path: "outer".into(),
                descendants: vec![child.clone(), CorrId::new().with_run("root.fork.0.b")],
            }
        );
        assert_eq!(
            scopes[&RowKey::Stage("outer.fork".into())],
            RowUsageQuery::Stage {
                run: "root".into(),
                path: "outer.fork".into(),
                descendants: vec![child.clone(), CorrId::new().with_run("root.fork.0.b")],
            }
        );
        assert_eq!(
            scopes[&RowKey::Stage("outer.work".into())],
            RowUsageQuery::Stage {
                run: "root".into(),
                path: "outer.work".into(),
                descendants: vec![]
            }
        );
        assert_eq!(
            scopes[&RowKey::Stage("last".into())],
            RowUsageQuery::Stage {
                run: "root".into(),
                path: "last".into(),
                descendants: vec![]
            }
        );
        assert_eq!(
            scopes[&RowKey::Child("root.fork.0.a".into())],
            RowUsageQuery::Scope(child)
        );
        let mut collision = tree.rows[1].clone();
        collision.key = RowKey::Stage("root.fork.0.a".into());
        collision.path = "root.fork.0.a".into();
        collision.depth = 1;
        tree.rows.push(collision);
        let scopes: HashMap<_, _> = tree.row_scopes().into_iter().collect();
        assert_ne!(
            scopes[&RowKey::Stage("root.fork.0.a".into())],
            scopes[&RowKey::Child("root.fork.0.a".into())]
        );
    }

    #[test]
    fn child_insertion_requests_usage_but_completion_does_not() {
        let mut tree = StageTree::new("root".into());
        tree.load(&definition());
        assert!(tree.take_usage_request().is_some());
        tree.finish_usage();
        tree.observe(&boundary("root.fork.0.a", "work", true));
        assert!(tree.take_usage_request().is_some());
        tree.finish_usage();
        tree.observe(&frame(
            "root.fork.0.a",
            json!({"type":"run_completed", "exit_code":0}),
        ));
        assert!(tree.take_usage_request().is_none());
    }

    #[test]
    fn applying_usage_preserves_rows() {
        let mut tree = StageTree::new("root".into());
        tree.load(&definition());
        let rows = tree.rows.clone();
        assert!(tree.apply_usage(2, vec![(RowKey::Root, RunUsage::default())]));
        assert_eq!(tree.rows, rows);
    }

    fn definition() -> StaticDefinition {
        StaticDefinition::from_expanded_bytes(
            &serde_json::to_vec(&json!({
                "name": "test", "default_model": "openai/true",
                "stages": [{"name":"outer", "type":"sequence", "body":[
                    {"name":"work", "type":"exec", "options":{"cmds":["true"]}},
                    {"name":"fork", "type":"parallel", "body":[
                        {"name":"leaf", "type":"exec", "options":{"cmds":["true"]}}
                    ]}
                ]}, {"name":"last", "type":"exec", "options":{"cmds":["true"]}}]
            }))
            .unwrap(),
        )
        .unwrap()
    }
    #[test]
    fn composite_clocks_span_history_and_live_invocations() {
        use crate::tui::{
            app::{ActiveRun, App},
            screen_app::render_context,
        };
        use ratatui::{buffer::Buffer, layout::Rect};

        let record = |path: &str, id: &str, active: bool, seconds: u64| {
            let mut value = frame(
                "run",
                json!({
                    "type": "stage_boundary", "stage": path, "stage_run_id": id,
                    "stage_type": if path == "outer" { "sequence" } else { "parallel" },
                    "active": active
                }),
            );
            value["ts"] = json!(seconds * 1000);
            LogRecord::from_value(&value).unwrap()
        };
        let mut history = StageTree::new("run".into());
        history.load(&definition());
        history.observe_record(&record("outer", "outer", true, 0));
        history.observe_record(&record("outer.fork", "a", true, 4));
        let mut tree = StageTree::new("run".into());
        tree.observe_record(&record("outer.fork", "a", false, 10));
        tree.seed(history.statuses());
        tree.load(&definition());
        tree.observe_record(&record("outer.fork", "b", true, 15));

        let mut app = App::new("test-project".to_owned());
        app.active_runs.insert(
            "run".into(),
            ActiveRun {
                status: "running".into(),
                ..Default::default()
            },
        );
        let paint = |tree: &StageTree, seconds: i64| {
            let mut ctx = render_context(&app, "0", None, |_| false);
            ctx.watch_tree = Some(tree);
            ctx.now = chrono::DateTime::from_timestamp(seconds, 0).unwrap();
            let area = Rect::new(0, 0, 120, tree.rows.len() as u16 + 1);
            let mut buf = Buffer::empty(area);
            view::render(area, &mut buf, &ctx);
            let line = |y| -> String { (0..area.width).map(|x| buf[(x, y)].symbol()).collect() };
            assert!(line(0).contains('◷'));
            ["outer", "outer.fork"].map(|path| {
                let index = tree
                    .rows
                    .iter()
                    .position(|row| row.key == RowKey::Stage(path.into()))
                    .unwrap();
                line(index as u16 + 1)
            })
        };
        for (now, outer, fork) in [(20, "20s", "16s"), (21, "21s", "17s")] {
            let lines = paint(&tree, now);
            assert!(lines[0].contains(outer), "{}", lines[0]);
            assert!(lines[1].contains(fork), "{}", lines[1]);
        }
        tree.observe_record(&record("outer.fork", "b", false, 22));
        tree.observe_record(&record("outer", "outer", false, 30));
        let lines = paint(&tree, 90);
        assert!(lines[0].contains("30s"));
        assert!(lines[1].contains("18s"));
    }

    fn frame(run: &str, event: Value) -> Value {
        json!({"ts":1,"seq":1,"corr_id":format!("r:{run}"),"event":event})
    }
    fn boundary(run: &str, stage: &str, active: bool) -> Value {
        frame(
            run,
            json!({"type":"stage_boundary", "stage":stage,"stage_run_id":"inv","stage_type":"exec","active":active}),
        )
    }
    fn status(tree: &StageTree, path: &str) -> Status {
        tree.rows
            .iter()
            .find(|row| row.path == path)
            .unwrap()
            .status
    }

    #[test]
    fn inspect_plan_investigate_publish_flatten_and_lifecycle() {
        let definition = StaticDefinition::from_expanded_bytes(
            &serde_json::to_vec(&json!({
                "name": "test", "default_model": "openai/true",
                "stages": [
                    {"name":"inspect", "type":"sequence", "body":[
                        {"name":"plan", "type":"agent", "options":{"prompt":"Plan"}},
                        {"name":"investigate", "type":"agent", "options":{"prompt":"Investigate"}}
                    ]},
                    {"name":"publish", "type":"agent", "options":{"prompt":"Publish"}}
                ]
            }))
            .unwrap(),
        )
        .unwrap();
        let mut tree = StageTree::new("A".into());
        tree.observe(&boundary("A", "inspect.plan", true));
        tree.load(&definition);
        assert_eq!(
            tree.rows
                .iter()
                .map(|r| (r.path.as_str(), r.kind.clone(), r.depth))
                .collect::<Vec<_>>(),
            [
                ("", RowKind::Run, 0),
                (
                    "inspect",
                    RowKind::Stage(StageKind::Sequence("sequence".into())),
                    1
                ),
                ("inspect.plan", RowKind::Stage(StageKind::Agent), 2),
                ("inspect.investigate", RowKind::Stage(StageKind::Agent), 2),
                ("publish", RowKind::Stage(StageKind::Agent), 1)
            ]
        );
        assert_eq!(tree.current_stage(), Some("inspect.plan"));
        tree.observe(&boundary("A", "inspect.plan", false));
        tree.observe(&boundary("A", "inspect.investigate", true));
        assert_eq!(status(&tree, "inspect.plan"), Status::Done);
        assert_eq!(status(&tree, "inspect"), Status::Running);
        assert_eq!(status(&tree, "publish"), Status::Pending);
        assert_eq!(tree.current_stage(), Some("inspect.investigate"));
        tree.observe(&boundary("B", "inspect.investigate", false));
        assert_eq!(status(&tree, "inspect.investigate"), Status::Running);
        tree.observe(&boundary("A", "inspect.investigate", false));
        tree.observe(&boundary("A", "inspect", false));
        tree.observe(&boundary("A", "publish", true));
        assert_eq!(tree.current_stage(), Some("publish"));
        tree.observe(&boundary("A", "publish", false));
        tree.observe(&frame("A", json!({"type":"run_completed", "exit_code":0})));
        assert!(tree.rows.iter().skip(1).all(|r| r.status == Status::Done));
        assert_eq!(status(&tree, ""), Status::Pending);
        assert_eq!(tree.current_stage(), None);
    }

    #[test]
    fn load_failure_stops_buffering() {
        let mut tree = StageTree::new("A".into());
        tree.observe(&boundary("A", "outer.work", true));
        tree.fail_load();
        assert!(tree.pending.is_empty());
        tree.observe(&boundary("A", "outer.work", false));
        assert!(tree.pending.is_empty());
        assert_eq!(tree.rows.len(), 1);
    }

    #[test]
    fn flattened_definition_is_preorder_with_structural_paths() {
        let mut tree = StageTree::new("A".into());
        assert_eq!(tree.rows[0].status, Status::Pending);
        tree.load(&definition());
        assert_eq!(
            tree.rows
                .iter()
                .map(|r| (r.path.as_str(), r.depth))
                .collect::<Vec<_>>(),
            [
                ("", 0),
                ("outer", 1),
                ("outer.work", 2),
                ("outer.fork", 2),
                ("last", 1)
            ]
        );
        assert_eq!(
            tree.rows[3].kind,
            RowKind::Stage(StageKind::Parallel("parallel".into()))
        );
    }

    #[test]
    fn lifecycle_is_exact_and_replayed_before_load() {
        let mut tree = StageTree::new("A".into());
        tree.observe(&boundary("A", "outer.work", true));
        tree.load(&definition());
        assert_eq!(tree.current_stage(), Some("outer.work"));
        assert_eq!(status(&tree, "outer"), Status::Running);
        tree.observe(&boundary("B", "outer.work", false));
        assert_eq!(status(&tree, "outer.work"), Status::Running);
        tree.observe(&boundary("A", "outer.work", false));
        assert_eq!(status(&tree, "outer.work"), Status::Done);
        tree.observe(&boundary("A", "outer", false));
        assert_eq!(tree.current_stage(), None);
    }

    #[test]
    fn direct_children_use_all_records_but_reject_grandchildren() {
        let mut tree = StageTree::new("A".into());
        let child = "A.fork.1.kid";
        tree.observe(&boundary(child, "work", true));
        tree.load(&definition());
        assert_eq!(status(&tree, child), Status::Running);
        assert_eq!(
            tree.rows.iter().find(|row| row.path == child).unwrap().name,
            child
        );
        assert_eq!(status(&tree, "outer.work"), Status::Pending);
        for run in [
            "A.fork.1.kid.inner.1.grand",
            "A.fork.1",
            "A.fork.no.kid",
            "AB.fork.1.kid",
        ] {
            tree.observe(&boundary(run, "work", true));
        }
        assert_eq!(
            tree.rows
                .iter()
                .filter(|r| r.kind == RowKind::Child)
                .count(),
            1
        );
        tree.observe(&frame(child, json!({"type":"run_completed","exit_code":0})));
        tree.observe(&boundary(child, "work", false));
        assert_eq!(status(&tree, child), Status::Done);
    }

    #[test]
    fn preload_unknown_start_preserves_live_and_seeded_completion() {
        for live_completion in [true, false] {
            let mut tree = StageTree::new("A".into());
            if live_completion {
                tree.observe(&boundary("A", "outer", false));
            }
            tree.observe(&boundary("A", "outer.missing", true));
            tree.load(&definition());
            tree.seed(vec![(RowKey::Stage("outer".into()), Status::Done)]);
            assert_eq!(status(&tree, "outer"), Status::Done);
        }
    }

    #[test]
    fn pending_coalesces_and_preserves_boundary_ancestor_order() {
        let mut tree = StageTree::new("A".into());
        tree.observe(&boundary("A", "outer.work", true));
        tree.observe(&boundary("A", "outer", false));
        tree.observe(&boundary("A", "outer.work", false));
        for _ in 0..10_000 {
            tree.observe(&frame(
                "A.fork.1.kid",
                json!({"type":"run_completed", "exit_code":0}),
            ));
            tree.observe(&boundary("A.fork.1.kid", "work", true));
        }
        assert_eq!(tree.pending.len(), 3);
        tree.load(&definition());
        assert_eq!(status(&tree, "outer"), Status::Done);
        assert_eq!(status(&tree, "outer.work"), Status::Done);
        assert_eq!(status(&tree, "A.fork.1.kid"), Status::Done);

        let mut tree = StageTree::new("A".into());
        tree.observe(&boundary("A", "outer", false));
        tree.observe(&boundary("A", "outer.work", true));
        tree.load(&definition());
        assert_eq!(status(&tree, "outer"), Status::Running);
    }

    #[test]
    fn pending_has_count_and_key_byte_limits() {
        let mut tree = StageTree::new("A".into());
        tree.observe(&boundary("A", "last", true));
        for index in 0..MAX_PENDING_STATUSES + 10 {
            tree.observe(&boundary("A", &format!("unknown{index}"), true));
        }
        tree.observe(&boundary("A", "last", false));
        tree.observe(&boundary("A", &"x".repeat(MAX_PENDING_KEY_BYTES + 1), true));
        assert_eq!(
            tree.pending.len() + tree.executions.pending().len(),
            MAX_PENDING_STATUSES
        );
        assert!(tree.pending.iter().all(|entry| match &entry.key {
            RowKey::Stage(path) | RowKey::Child(path) => path.len() <= MAX_PENDING_KEY_BYTES,
            RowKey::Root | RowKey::Execution { .. } | RowKey::Task { .. } => false,
        }));
        tree.load(&definition());
        assert_eq!(status(&tree, "last"), Status::Done);
    }

    #[test]
    fn typed_keys_disambiguate_stage_and_child_paths() {
        let mut tree = StageTree::new("A".into());
        tree.load(&definition());
        let path = "A.fork.1.kid";
        tree.rows.push(StageRow {
            key: RowKey::Stage(path.into()),
            path: path.into(),
            name: "collision".into(),
            kind: RowKind::Stage(StageKind::Exec),
            depth: 1,
            status: Status::Pending,
            connectors: Vec::new(),
        });
        tree.cursor = RowKey::Stage(path.into());
        tree.observe(&frame(path, json!({"type":"run_completed", "exit_code":0})));
        assert_eq!(
            tree.rows
                .iter()
                .find(|row| row.key == RowKey::Stage(path.into()))
                .unwrap()
                .status,
            Status::Pending
        );
        assert_eq!(
            tree.rows
                .iter()
                .find(|row| row.key == RowKey::Child(path.into()))
                .unwrap()
                .status,
            Status::Done
        );
        tree.move_cursor(0);
        assert_eq!(tree.cursor, RowKey::Stage(path.into()));
        assert_ne!(RowKey::Root, RowKey::Stage(String::new()));
    }

    #[test]
    fn connectors_follow_structure_not_status() {
        let mut tree = StageTree::new("A".into());
        tree.load(&definition());
        assert_eq!(
            tree.rows
                .iter()
                .map(|row| row.connectors.clone())
                .collect::<Vec<_>>(),
            vec![
                vec![],
                vec![true],
                vec![true, true],
                vec![true, false],
                vec![false],
            ]
        );
        tree.observe(&boundary("A.fork.1.kid", "work", true));
        let kid = tree
            .rows
            .iter()
            .find(|row| row.path == "A.fork.1.kid")
            .unwrap();
        assert_eq!(kid.connectors, vec![true, false, false]);
        let flags: Vec<_> = tree.rows.iter().map(|row| row.connectors.clone()).collect();
        tree.observe(&boundary("A", "outer.work", true));
        assert_eq!(
            flags,
            tree.rows
                .iter()
                .map(|row| row.connectors.clone())
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn child_attachment_preserves_exact_composite_label_rule() {
        for (kind, eligible) in [
            (StageKind::Parallel("parallel".into()), true),
            (StageKind::Parallel("custom-fork".into()), false),
            (StageKind::Sequence("parallel".into()), true),
            (StageKind::Sequence("repeat".into()), false),
            (StageKind::Exec, false),
        ] {
            let mut tree = StageTree::new("A".into());
            tree.load(&definition());
            tree.rows[3].kind = RowKind::Stage(kind.clone());
            let child = "A.fork.1.kid";
            tree.observe(&boundary(child, "work", true));
            assert_eq!(
                tree.rows
                    .iter()
                    .any(|row| row.key == RowKey::Child(child.into())),
                eligible,
                "{kind:?}"
            );
        }
    }

    #[test]
    fn executor_child_ids_resolve_repeated_groups_via_persisted_tries() {
        let definition = StaticDefinition::from_expanded_bytes(
            &serde_json::to_vec(&json!({
                "name": "test", "default_model": "openai/true",
                "stages": [
                    {"name":"a", "type":"sequence", "body":[
                        {"name":"fork", "type":"parallel", "body":[
                            {"name":"x", "type":"exec", "options":{"cmds":["true"]}}]}]},
                    {"name":"b", "type":"sequence", "body":[
                        {"name":"fork", "type":"parallel", "body":[
                            {"name":"y", "type":"exec", "options":{"cmds":["true"]}}]}]}
                ]
            }))
            .unwrap(),
        )
        .unwrap();
        let mut tree = StageTree::new("A".into());
        tree.load(&definition);
        // Ambiguous without metadata: deferred and requests fresher tries.
        tree.observe(&boundary("A.fork.2.x", "x", true));
        assert!(!tree.rows.iter().any(|row| row.kind == RowKind::Child));
        assert!(tree.take_tries_request());
        tree.set_tries(Some(&vec![
            ParallelTry {
                path: vec!["a".into(), "fork".into()],
                group: "fork".into(),
                ordinal: 1,
            },
            ParallelTry {
                path: vec!["b".into(), "fork".into()],
                group: "fork".into(),
                ordinal: 2,
            },
        ]));
        let paths: Vec<_> = tree.rows.iter().map(|row| row.path.as_str()).collect();
        assert_eq!(paths, ["", "a", "a.fork", "b", "b.fork", "A.fork.2.x"]);
        tree.observe(&boundary("A.fork.1.y", "x", true));
        let paths: Vec<_> = tree.rows.iter().map(|row| row.path.as_str()).collect();
        assert_eq!(
            paths,
            ["", "a", "a.fork", "A.fork.1.y", "b", "b.fork", "A.fork.2.x"]
        );
    }

    #[test]
    fn persisted_seed_never_overrides_live_updates() {
        let mut tree = StageTree::new("A".into());
        tree.load(&definition());
        tree.observe(&boundary("A", "last", true));
        tree.seed(vec![
            (RowKey::Stage("outer.work".into()), Status::Done),
            (RowKey::Stage("last".into()), Status::Done),
        ]);
        assert_eq!(status(&tree, "outer.work"), Status::Done);
        assert_eq!(status(&tree, "last"), Status::Running);
    }

    #[test]
    fn display_preserves_labels() {
        for (kind, label) in [
            (StageKind::Agent, "agent"),
            (StageKind::Exec, "exec"),
            (StageKind::Sequence("sequence".into()), "sequence"),
            (StageKind::Sequence("repeat".into()), "repeat"),
            (StageKind::Parallel("parallel".into()), "parallel"),
            (StageKind::Parallel("custom-fork".into()), "custom-fork"),
        ] {
            assert_eq!(kind.to_string(), label);
            assert_eq!(RowKind::Stage(kind).to_string(), label);
        }
        assert_eq!(RowKind::Run.to_string(), "run");
        assert_eq!(RowKind::Child.to_string(), "child");
        for (status, label) in [
            (Status::Pending, "pending"),
            (Status::Running, "running"),
            (Status::Done, "done"),
            (Status::Failed, "failed"),
            (Status::Stopped, "stopped"),
        ] {
            assert_eq!(status.as_str(), label);
            assert_eq!(status.to_string(), label);
        }
    }

    #[test]
    fn covers_only_exact_run_and_separator_anchored_descendants() {
        let tree = StageTree::new("root".into());
        for run in ["root", "root.fork.0.child", "root.fork.0.child.nested"] {
            assert!(tree.covers_run(run), "{run}");
        }
        for run in ["", "roo", "roots", "roots.fork.0.child", "other.root"] {
            assert!(!tree.covers_run(run), "{run}");
        }
    }

    #[test]
    fn composite_labels_preserved() {
        let mut stages = definition().stages().to_vec();
        let StageSpec::Sequence { attrs, body, .. } = &mut stages[0] else {
            panic!("expected sequence");
        };
        attrs.stage_type = "repeat".into();
        let StageSpec::Parallel { attrs, .. } = &mut body[1] else {
            panic!("expected parallel");
        };
        attrs.stage_type = "custom-fork".into();
        let mut tree = StageTree::new("A".into());
        flatten(&mut tree.rows, &stages, "", 1);
        assert_eq!(
            tree.rows[1].kind,
            RowKind::Stage(StageKind::Sequence("repeat".into()))
        );
        assert_eq!(tree.rows[2].kind, RowKind::Stage(StageKind::Exec));
        assert_eq!(
            tree.rows[3].kind,
            RowKind::Stage(StageKind::Parallel("custom-fork".into()))
        );
    }

    #[test]
    fn cursor_missing_identity_and_empty_rows_fall_back_to_zero() {
        let mut tree = StageTree::new("A".into());
        tree.load(&definition());
        tree.cursor = RowKey::Stage("missing".into());
        assert_eq!(tree.cursor_index(), 0);
        tree.rows.clear();
        assert_eq!(tree.cursor_index(), 0);
    }

    #[test]
    fn cursor_is_identity_based_across_child_insertion() {
        let mut tree = StageTree::new("A".into());
        tree.load(&definition());
        tree.move_cursor(i32::MAX);
        assert_eq!(tree.cursor, RowKey::Stage("last".into()));
        tree.observe(&boundary("A.fork.2.kid", "work", true));
        assert_eq!(tree.cursor, RowKey::Stage("last".into()));
        tree.move_cursor(-1);
        assert_eq!(tree.cursor, RowKey::Child("A.fork.2.kid".into()));

        tree.move_cursor(i32::MIN);
        assert_eq!(tree.cursor, RowKey::Root);
    }
}
