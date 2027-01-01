//! Store-backed queries; none of these operations need a daemon connection.
use std::{io::IsTerminal, panic::AssertUnwindSafe};

use futures::FutureExt;
use gremlins::executor::gremlin::{GremlinView, ParallelTry, RunUsage};
use serde_json::Value;
use tokio::sync::mpsc;

use super::{
    app::App,
    commands::StoreQuery,
    render_context::Target,
    stage_tree::{RowKey, RowScopes, RowUsageQuery},
};

use crate::{
    display,
    presentation::{self, Usage},
};

#[derive(Debug, Clone)]
pub(super) enum RunSnapshot {
    Readable(Box<RunSnapshotStatus>),
    Unreadable { id: String, error: String },
}

#[derive(Debug, Clone)]
pub(super) struct RunSnapshotStatus {
    pub view: gremlins::executor::gremlin::GremlinStatus,
    pub launch_cmd: String,
}

impl RunSnapshot {
    pub fn id(&self) -> &str {
        match self {
            Self::Readable(status) => &status.view.id,
            Self::Unreadable { id, .. } => id,
        }
    }

    fn compare(&self, other: &Self) -> std::cmp::Ordering {
        match (self, other) {
            (Self::Readable(a), Self::Readable(b)) => a
                .view
                .started_at
                .cmp(&b.view.started_at)
                .then(a.view.id.cmp(&b.view.id)),
            (Self::Readable(_), Self::Unreadable { .. }) => std::cmp::Ordering::Less,
            (Self::Unreadable { .. }, Self::Readable(_)) => std::cmp::Ordering::Greater,
            (Self::Unreadable { id: a, .. }, Self::Unreadable { id: b, .. }) => a.cmp(b),
        }
    }
}

async fn fetch_run_snapshots() -> Result<Vec<RunSnapshot>, gremlins_state::contracts::StateError> {
    let entries = gremlins::executor::gremlin::list_runs(None).await?;
    Ok(
        futures::future::join_all(entries.into_iter().map(|entry| async move {
            let id = entry.id().to_owned();
            match GremlinView::from(&id).await {
                Ok(run) => {
                    let view = run.status_view();
                    RunSnapshot::Readable(Box::new(RunSnapshotStatus {
                        launch_cmd: view.launch_command_display(),
                        view,
                    }))
                }
                Err(error) => RunSnapshot::Unreadable {
                    id,
                    error: error.to_string(),
                },
            }
        }))
        .await,
    )
}

#[derive(Debug)]
pub(super) enum ResultEvent {
    Snapshot {
        generation: u64,
        runs: Vec<RunSnapshot>,
    },
    SnapshotError {
        generation: u64,
        message: String,
    },
    ActiveInvocations {
        request: super::watch_seed::Request,
        executions: Option<Vec<super::render_context::LiveExecution>>,
    },
    WatchDefinition {
        subscription: u64,
        id: String,
        definition: Result<Box<gremlins::definition::StaticDefinition>, String>,
        /// Persisted parallel tries and lifecycle statuses from the full log,
        /// independent of any output-tail limit.
        history: WatchHistory,
    },
    WatchBoundaries {
        subscription: u64,
        id: String,
        generation: u64,
        result: Result<super::stage_tree::TreeStatuses, String>,
    },
    WatchUsage {
        subscription: u64,
        id: String,
        result: Result<WatchUsage, String>,
    },
    WatchTries {
        subscription: u64,
        id: String,
        result: Result<Option<Vec<ParallelTry>>, String>,
    },
    Output {
        target: Target,
        lines: Vec<String>,
    },
}

#[derive(Debug)]
pub(super) struct WatchUsage {
    pub revision: u64,
    pub totals: std::collections::HashMap<RowKey, RunUsage>,
}

pub(super) fn fetch_watch_usage(
    sender: &mpsc::UnboundedSender<ResultEvent>,
    subscription: u64,
    id: String,
    scopes: RowScopes,
) {
    let sender = sender.clone();
    tokio::spawn(async move {
        let result = store_read("watch usage", async {
            let view = GremlinView::from(&id)
                .await
                .map_err(|error| error.to_string())?;
            read_watch_usage(&view, scopes).await
        })
        .await
        .and_then(|result| result);
        let _ = sender.send(ResultEvent::WatchUsage {
            subscription,
            id,
            result,
        });
    });
}

pub(super) async fn read_watch_usage(
    view: &GremlinView,
    scopes: RowScopes,
) -> Result<WatchUsage, String> {
    let ledger = view
        .usage_ledger()
        .await
        .map_err(|error| error.to_string())?;
    Ok(WatchUsage {
        revision: ledger.revision(),
        totals: scopes
            .into_iter()
            .map(|(key, query)| {
                let usage = match query {
                    RowUsageQuery::Stage {
                        run,
                        path,
                        descendants,
                    } => ledger.totals_for_stage(&run, &path, &descendants),
                    RowUsageQuery::Scope(scope) => ledger.totals(&[scope]),
                };
                (key, usage)
            })
            .collect(),
    })
}

#[derive(Debug, Default)]
pub(crate) struct WatchHistory {
    pub tries: Option<Vec<ParallelTry>>,
    pub statuses: super::stage_tree::TreeStatuses,
}

#[derive(Clone, Copy)]
enum ScanScope {
    History,
    Reconnect,
}

/// Stream lifecycle candidates, batching all observed executions once.
async fn scan_watch_records(
    run: &str,
    blob: Option<impl crate::daemon_client::RangeSource>,
    tree: &mut super::stage_tree::StageTree,
    scope: ScanScope,
) -> Result<(), String> {
    let Some(blob) = blob else {
        return Ok(());
    };
    tree.batch_executions_async(async |tree| {
        crate::daemon_client::LineFollower::scan(blob, |line| {
            let Ok(record) = gremlins::log_record::LogRecord::decode(&line) else {
                return;
            };
            use gremlins::events::EventKind;
            let relevant = match scope {
                ScanScope::History => {
                    record.corr_id.task().is_some()
                        || matches!(
                            &record.event,
                            EventKind::StageBoundary { .. }
                                | EventKind::RunStarted { .. }
                                | EventKind::RunCompleted { .. }
                                | EventKind::RunFailed { .. }
                                | EventKind::RunStopped {}
                        )
                }
                ScanScope::Reconnect => {
                    matches!(&record.event, EventKind::StageBoundary { .. })
                        && record.corr_id.run() == Some(run)
                }
            };
            if !relevant {
                return;
            }
            tree.observe_record(&record);
        })
        .await
        .map(|_| ())
        .map_err(|error| error.to_string())
    })
    .await
}

/// Replay lifecycle records from the whole persisted log by streaming,
/// retaining per-row lifecycle state, including execution timestamps and task/model metadata.
async fn watch_history(
    view: &GremlinView,
    definition: &gremlins::definition::StaticDefinition,
) -> WatchHistory {
    let tries = view.parallel_tries().await.ok().flatten();
    let blob = view.open_log().await.ok().flatten();
    let mut tree = super::stage_tree::StageTree::new(view.id().to_string());
    tree.load(definition);
    tree.set_tries(tries.as_ref());
    let run = view.id().to_string();
    let _ = scan_watch_records(&run, blob, &mut tree, ScanScope::History).await;
    WatchHistory {
        tries,
        statuses: tree.statuses(),
    }
}

/// Reconnect scans only the followed run's stage boundaries, never chat or Task history.
pub(super) fn fetch_watch_boundaries(
    sender: &mpsc::UnboundedSender<ResultEvent>,
    subscription: u64,
    id: String,
    generation: u64,
    mut tree: super::stage_tree::StageTree,
) -> tokio::task::AbortHandle {
    let sender = sender.clone();
    tokio::spawn(async move {
        let run = id.clone();
        let result = store_read("watch boundaries", async {
            let view = GremlinView::from(&run)
                .await
                .map_err(|error| error.to_string())?;
            let blob = view.open_log().await.map_err(|error| error.to_string())?;
            scan_watch_records(&run, blob, &mut tree, ScanScope::Reconnect).await?;
            Ok(tree.boundary_history())
        })
        .await
        .and_then(|result| result);
        let _ = sender.send(ResultEvent::WatchBoundaries {
            subscription,
            id,
            generation,
            result,
        });
    })
    .abort_handle()
}

pub(super) fn fetch_watch_tries(
    sender: &mpsc::UnboundedSender<ResultEvent>,
    subscription: u64,
    id: String,
) {
    let sender = sender.clone();
    tokio::spawn(async move {
        let result = store_read("parallel tries", async {
            GremlinView::from(&id)
                .await
                .map_err(|error| error.to_string())?
                .parallel_tries()
                .await
                .map_err(|error| error.to_string())
        })
        .await
        .and_then(|result| result);
        let _ = sender.send(ResultEvent::WatchTries {
            subscription,
            id,
            result,
        });
    });
}

pub(super) fn fetch_watch_definition(
    sender: &mpsc::UnboundedSender<ResultEvent>,
    subscription: u64,
    id: String,
) -> tokio::task::AbortHandle {
    let sender = sender.clone();
    tokio::spawn(async move {
        let read = store_read("watch definition", async {
            let view = GremlinView::from(&id)
                .await
                .map_err(|error| error.to_string())?;
            let definition = view
                .definition_snapshot()
                .await
                .map_err(|error| error.to_string())?;
            let history = watch_history(&view, &definition).await;
            Ok::<_, String>((Box::new(definition), history))
        })
        .await
        .and_then(|result| result);
        let (definition, history) = match read {
            Ok((definition, history)) => (Ok(definition), history),
            Err(error) => (Err(error), WatchHistory::default()),
        };
        let _ = sender.send(ResultEvent::WatchDefinition {
            subscription,
            id,
            definition,
            history,
        });
    })
    .abort_handle()
}

#[derive(Default)]
enum SnapshotPhase {
    #[default]
    StartupPending,
    FirstRefreshPending,
    Initialized,
}

#[derive(Default)]
pub(super) struct StatusReads {
    generation: u64,
    in_flight: Option<u64>,
    pending: bool,
    phase: SnapshotPhase,
}

impl StatusReads {
    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn start(&mut self, sender: &mpsc::UnboundedSender<ResultEvent>) {
        self.in_flight = Some(self.generation);
        fetch_runs(sender, self.generation);
    }

    pub fn refresh(&mut self, sender: &mpsc::UnboundedSender<ResultEvent>) {
        if let Some(generation) = self.request() {
            fetch_runs(sender, generation);
        }
    }

    fn request(&mut self) -> Option<u64> {
        if matches!(self.phase, SnapshotPhase::StartupPending) {
            self.phase = SnapshotPhase::FirstRefreshPending;
        }
        self.generation = self.generation.wrapping_add(1);
        if self.in_flight.is_some() {
            self.pending = true;
            None
        } else {
            self.in_flight = Some(self.generation);
            Some(self.generation)
        }
    }

    pub fn apply_snapshot(
        &mut self,
        app: &mut App,
        generation: u64,
        runs: &[RunSnapshot],
    ) -> Vec<String> {
        if generation != self.generation {
            return Vec::new();
        }
        if !matches!(self.phase, SnapshotPhase::Initialized) {
            for run in runs {
                match run {
                    RunSnapshot::Readable(status) => app.upsert_run_from_listing(&status.view),
                    RunSnapshot::Unreadable { id, error } => app.mark_run_listing_error(id, error),
                }
            }
            let startup = matches!(self.phase, SnapshotPhase::StartupPending);
            self.phase = SnapshotPhase::Initialized;
            if startup {
                return Vec::new();
            }
        }
        reconcile_store_snapshot(app, runs)
    }

    pub fn complete(&mut self, generation: u64, sender: &mpsc::UnboundedSender<ResultEvent>) {
        if let Some(next) = self.finish(generation) {
            fetch_runs(sender, next);
        }
    }

    fn finish(&mut self, generation: u64) -> Option<u64> {
        if self.in_flight != Some(generation) {
            return None;
        }
        self.in_flight = None;
        if std::mem::take(&mut self.pending) {
            self.in_flight = Some(self.generation);
            Some(self.generation)
        } else {
            None
        }
    }
}

pub(super) fn fetch_runs(sender: &mpsc::UnboundedSender<ResultEvent>, generation: u64) {
    let sender = sender.clone();
    tokio::spawn(async move {
        let event = match store_read("listing runs", fetch_run_snapshots())
            .await
            .and_then(|result| result.map_err(|error| format!("error: listing runs: {error}")))
        {
            Ok(runs) => ResultEvent::Snapshot { generation, runs },
            Err(message) => ResultEvent::SnapshotError {
                generation,
                message,
            },
        };
        let _ = sender.send(event);
    });
}

/// Reconcile a current resync.
/// Return removed IDs so the caller can release their watch subscriptions.
pub(super) fn reconcile_store_snapshot(app: &mut App, runs: &[RunSnapshot]) -> Vec<String> {
    let ids: std::collections::HashSet<&str> = runs.iter().map(RunSnapshot::id).collect();
    let removed: Vec<String> = app
        .active_runs
        .keys()
        .filter(|id| !ids.contains(id.as_str()))
        .cloned()
        .collect();
    for id in &removed {
        app.on_run_removed(id);
    }
    for run in runs {
        match run {
            RunSnapshot::Readable(status) => app.refresh_run_from_listing(&status.view),
            RunSnapshot::Unreadable { id, error } => app.mark_run_listing_error(id, error),
        }
    }
    app.ensure_watch_selection();
    removed
}

/// Keep store-read panics visible without treating a failed read as an empty store.
pub(super) async fn store_read<T>(
    context: &str,
    read: impl std::future::Future<Output = T>,
) -> Result<T, String> {
    AssertUnwindSafe(read)
        .catch_unwind()
        .await
        .map_err(|panic| {
            let detail = panic
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| panic.downcast_ref::<&str>().copied())
                .unwrap_or("unknown panic");
            format!("error: {context}: store read panicked: {detail}")
        })
}

pub(super) fn run(sender: &mpsc::UnboundedSender<ResultEvent>, target: Target, query: StoreQuery) {
    match query {
        StoreQuery::List => {
            let sender = sender.clone();
            tokio::spawn(async move {
                let lines = store_read("/ls", fetch_run_snapshots())
                    .await
                    .and_then(|result| result.map_err(|error| format!("error: /ls: {error}")))
                    .map(|mut runs| format_listings(&mut runs))
                    .unwrap_or_else(|error| vec![error]);
                let _ = sender.send(ResultEvent::Output { target, lines });
            });
        }
        StoreQuery::Info { id } => {
            let sender = sender.clone();
            tokio::spawn(async move {
                let lines = store_read("/info", async {
                    match GremlinView::from(&id).await {
                        Ok(gremlin) => {
                            let info = Value::Object(gremlin.status_view().info_json());
                            vec![serde_json::to_string_pretty(&info)
                                .unwrap_or_else(|_| format!("{info:#?}"))]
                        }
                        Err(error) => vec![format!("error: gremlin {id}: {error}")],
                    }
                })
                .await
                .unwrap_or_else(|error| vec![error]);
                let _ = sender.send(ResultEvent::Output { target, lines });
            });
        }
    }
}

/// Render typed store listings for the transcript.
pub(super) fn format_listings(runs: &mut [RunSnapshot]) -> Vec<String> {
    format_listings_with_width(runs, transcript_width())
}

const TRANSCRIPT_MARGIN: usize = 1;

fn transcript_width() -> Option<usize> {
    if std::io::stdout().is_terminal() {
        crossterm::terminal::size()
            .ok()
            .map(|(cols, _)| (cols as usize).saturating_sub(TRANSCRIPT_MARGIN))
    } else {
        None
    }
}

/// `width` is the usable transcript width, excluding its one-cell margin.
fn format_listings_with_width(runs: &mut [RunSnapshot], width: Option<usize>) -> Vec<String> {
    let now = chrono::Utc::now();
    runs.sort_by(RunSnapshot::compare);
    let mut rows: Vec<Vec<String>> = runs
        .iter()
        .map(|run| {
            let status = match run {
                RunSnapshot::Readable(status) => status,
                RunSnapshot::Unreadable { id, error } => {
                    return presentation::listing_error_row(id, error)
                }
            };
            let view = &status.view;
            let usage = Usage::from(view.usage);
            presentation::listing_row(
                view,
                view.project_root.to_string_lossy().into_owned(),
                status.launch_cmd.clone(),
                &usage,
                now,
            )
        })
        .collect();
    display::render_table(
        &presentation::LIST_COLUMNS,
        &mut rows,
        width,
        display::FinalColumn::Pad,
    )
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use gremlins::executor::gremlin::RunUsage;
    use std::{collections::HashMap, ffi::OsString, sync::MutexGuard, time::Duration};

    #[tokio::test(flavor = "current_thread")]
    async fn watch_history_scans_persisted_stage_boundaries_and_nested_tasks() {
        use super::super::stage_tree::{StageTree, Status};
        use gremlins::{
            definition::StaticDefinition,
            events::{EventKind, LogLevel, TaskOutcome},
            log_record::LogRecord,
        };
        use gremlins_magic_bus::CorrId;

        let _sandbox = Sandbox::new();
        gremlins::config::init_global().unwrap();
        let definition = StaticDefinition::from_expanded_bytes(
            br#"{"default_model": "openai/true", "stages": [
                {"name": "work", "type": "agent", "prompt": ["Work"]}]}"#,
        )
        .unwrap();
        let id = "watch-abcd".to_owned();
        let record = |event, task: Option<&str>, kind: Option<&str>, model: Option<&str>| {
            let mut corr_id = CorrId::new()
                .with_run(id.as_str())
                .with_stage("work")
                .with_stage_run_id("invocation");
            if let Some(task) = task {
                corr_id = corr_id.with_task(task);
            }
            LogRecord {
                ts: 0,
                seq: 1,
                corr_id,
                model: model.map(str::to_owned),
                task_kind: kind.map(str::to_owned),
                event,
            }
        };
        let boundary = |active| EventKind::StageBoundary {
            stage: "work".into(),
            stage_run_id: "invocation".into(),
            stage_type: "agent".into(),
            active,
        };
        let begin = || EventKind::LogLine {
            level: LogLevel::Info,
            line: "task: begin".into(),
        };
        let noon = chrono::DateTime::parse_from_rfc3339("2026-01-01T12:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let timestamp = |seconds: i64| (noon.timestamp_millis() + seconds * 1000) as u64;
        let mut records = [
            record(boundary(true), None, None, Some("model://openai/stage")),
            record(
                begin(),
                Some("1.aaaa"),
                Some("Scout"),
                Some("model://openrouter/vendor/scout?temperature=0"),
            ),
            record(begin(), Some("1.aaaa.2.bbbb"), Some("Fork"), None),
            record(
                EventKind::TaskFinished {
                    outcome: TaskOutcome::Failed,
                },
                Some("1.aaaa.2.bbbb"),
                None,
                None,
            ),
            record(
                EventKind::TaskFinished {
                    outcome: TaskOutcome::Succeeded,
                },
                Some("1.aaaa"),
                None,
                None,
            ),
            record(boundary(false), None, None, None),
        ];
        for (record, seconds) in records.iter_mut().zip([0, 1, 2, 3, 4, 94]) {
            record.ts = timestamp(seconds);
        }
        let lines: Vec<_> = records
            .iter()
            .map(|record| serde_json::to_string(record).unwrap())
            .collect();
        gremlins::store_test_support::persist_watch_history(&definition, &lines);

        let view = GremlinView::from(&id).await.unwrap();
        let history = watch_history(&view, &view.definition_snapshot().await.unwrap()).await;
        assert!(history.statuses.flat_statuses().contains(&(
            RowKey::Execution {
                path: "work".into(),
                stage_run_id: "invocation".into(),
            },
            Status::Done,
        )));
        // A live close can arrive before the definition and history. History must
        // fill the missing start without discarding the already observed end.
        let mut seeded = StageTree::new(id.clone());
        seeded.observe_record(records.last().unwrap());
        seeded.load(&definition);
        seeded.seed(history.statuses.clone());
        let task_row = |task: &str| {
            seeded
                .rows
                .iter()
                .find(|row| {
                    row.key
                        == RowKey::Task {
                            path: "work".into(),
                            stage_run_id: "invocation".into(),
                            task: task.into(),
                        }
                })
                .unwrap()
        };
        let scout = task_row("1.aaaa");
        let fork = task_row("1.aaaa.2.bbbb");
        assert_eq!(scout.status, Status::Done);
        assert_eq!(fork.status, Status::Failed);
        assert_eq!(scout.name, "Scout aaaa");
        assert_eq!(fork.name, "Fork bbbb");
        assert_eq!(fork.depth, scout.depth + 1);

        // Assert the actual name cells, not merely the retained kinds/statuses.
        let app = super::super::app::App::new("test-project".to_owned());
        let mut ctx = super::super::screen_app::render_context(&app, "0", None, |_| false);
        ctx.watch_tree = Some(&seeded);
        ctx.now = noon + chrono::Duration::seconds(123);
        // Leave room for full model labels, usage columns and the pinned header.
        let area = ratatui::layout::Rect::new(0, 0, 240, seeded.rows.len() as u16 + 1);
        let mut buffer = ratatui::buffer::Buffer::empty(area);
        super::super::stage_tree::view::render(area, &mut buffer, &ctx);
        let name_width = ("Run / stage".len() as u16..area.width)
            .find(|&x| buffer[(x, 0)].symbol() != " ")
            .expect("duration header follows the name column")
            - ("1m34s".len() as u16 - 1);
        for (key, expected) in [
            (RowKey::Stage("work".into()), "work (openai/stage)"),
            (
                scout.key.clone(),
                "Scout aaaa (openrouter/vendor/scout?temperature=0)",
            ),
            (fork.key.clone(), "Fork bbbb"),
        ] {
            let y = seeded.rows.iter().position(|row| row.key == key).unwrap() as u16 + 1;
            let line: String = (0..name_width).map(|x| buffer[(x, y)].symbol()).collect();
            // Drop only tree connectors, cursor spacing and the agent glyph.
            let name = line
                .trim_start_matches([' ', '│', '├', '└', '─', '▶'])
                .trim_start_matches(super::super::motif::glyph::KIND_AGENT)
                .trim_start();
            assert_eq!(name.trim_end(), expected, "{line}");
        }

        // Read the rendered duration cells, including the pinned header, rather
        // than reproducing duration arithmetic from the storage representation.
        let render = |tree: &StageTree, app: &App, seconds, width, height| {
            let area = ratatui::layout::Rect::new(0, 0, width, height);
            let mut buffer = ratatui::buffer::Buffer::empty(area);
            let mut ctx = super::super::screen_app::render_context(app, "0", None, |_| false);
            ctx.watch_tree = Some(tree);
            ctx.now = noon + chrono::Duration::seconds(seconds);
            let keys = super::super::stage_tree::view::render_window(area, &mut buffer, &ctx, None);
            let text = |y| -> String { (0..width).map(|x| buffer[(x, y)].symbol()).collect() };
            let header = text(0);
            let duration_end = (0..width)
                .find(|&x| buffer[(x, 0)].symbol() == crate::presentation::DURATION_HEADER)
                .expect("duration survives before usage columns");
            let cells: HashMap<_, _> = keys
                .into_iter()
                .enumerate()
                .map(|(i, key)| {
                    let prefix: String = (0..=duration_end)
                        .map(|x| buffer[(x, i as u16 + 1)].symbol())
                        .collect();
                    (key, prefix.split_whitespace().last().unwrap().to_owned())
                })
                .collect();
            (cells, header, duration_end)
        };
        let stage = RowKey::Stage("work".into());
        let execution = |name: &str| RowKey::Execution {
            path: "work".into(),
            stage_run_id: name.into(),
        };
        let height = seeded.rows.len() as u16 + 3;
        for now in [123, 124] {
            let (cells, _, _) = render(&seeded, &app, now, 240, height);
            assert_eq!(cells[&RowKey::Root], "-");
            assert_eq!(cells[&stage], "1m34s");
            assert_eq!(cells[&scout.key], "3s");
            assert_eq!(cells[&fork.key], "1s");
        }

        let live_boundary = |name: &str, active, seconds| {
            let mut frame = record(
                EventKind::StageBoundary {
                    stage: "work".into(),
                    stage_run_id: name.into(),
                    stage_type: "agent".into(),
                    active,
                },
                None,
                None,
                None,
            );
            frame.corr_id = CorrId::new()
                .with_run(id.as_str())
                .with_stage("work")
                .with_stage_run_id(name);
            frame.ts = timestamp(seconds);
            frame
        };
        let mut running = App::new("test-project".to_owned());
        running.on_run_started(id.clone(), String::new(), String::new());
        running.show_runs();
        running.watch_following = Some(id.clone());
        // Tasks keep their own activity interval before and after numbered
        // execution rows appear. History can improve a start without a boundary.
        let activity = |execution: &str, event, seconds| {
            let mut frame = record(event, Some("1.shared"), Some("Scout"), None);
            frame.corr_id = CorrId::new()
                .with_run(id.as_str())
                .with_stage("work")
                .with_stage_run_id(execution)
                .with_task("1.shared");
            frame.ts = timestamp(seconds);
            frame
        };
        let task_key = |execution: &str| RowKey::Task {
            path: "work".into(),
            stage_run_id: execution.into(),
            task: "1.shared".into(),
        };
        let mut tasks = StageTree::new(id.clone());
        tasks.observe_record(&activity("a", begin(), 5));
        tasks.load(&definition);
        let mut task_history = StageTree::new(id.clone());
        task_history.observe_record(&activity("a", begin(), 2));
        tasks.seed(task_history.statuses());
        for (now, expected) in [(9, "7s"), (10, "8s")] {
            let (cells, _, _) = render(&tasks, &running, now, 240, 20);
            assert_eq!(cells[&task_key("a")], expected);
            assert_eq!(cells[&stage], "-");
        }
        assert_eq!(render(&tasks, &app, 10, 240, 20).0[&task_key("a")], "-");
        tasks.observe_record(&activity(
            "a",
            EventKind::TaskFinished {
                outcome: TaskOutcome::Cancelled,
            },
            12,
        ));
        task_history.observe_record(&activity(
            "a",
            EventKind::TaskFinished {
                outcome: TaskOutcome::Succeeded,
            },
            8,
        ));
        tasks.seed(task_history.statuses());
        assert_eq!(
            render(&tasks, &running, 30, 240, 20).0[&task_key("a")],
            "10s"
        );
        tasks.observe_record(&live_boundary("a", true, 0));
        tasks.observe_record(&live_boundary("a", false, 13));
        tasks.observe_record(&live_boundary("b", true, 14));
        tasks.observe_record(&activity("b", begin(), 15));
        tasks.observe_record(&live_boundary("b", false, 20));
        let (cells, _, _) = render(&tasks, &running, 30, 240, 20);
        assert_eq!(cells[&task_key("a")], "10s");
        assert_eq!(cells[&task_key("b")], "-");
        assert_eq!(cells[&execution("a")], "13s");
        assert_eq!(cells[&execution("b")], "6s");
        tasks.observe_record(&activity(
            "b",
            EventKind::TaskFinished {
                outcome: TaskOutcome::Failed,
            },
            19,
        ));
        assert_eq!(render(&tasks, &app, 30, 240, 20).0[&task_key("b")], "4s");
        // Correcting only the end must paint immediately, without a row rebuild.
        tasks.observe_record(&activity(
            "b",
            EventKind::TaskFinished {
                outcome: TaskOutcome::Failed,
            },
            21,
        ));
        assert_eq!(render(&tasks, &app, 30, 240, 20).0[&task_key("b")], "6s");
        tasks.observe_record(&activity(
            "finish-only",
            EventKind::TaskFinished {
                outcome: TaskOutcome::Succeeded,
            },
            22,
        ));
        assert_eq!(
            render(&tasks, &running, 30, 240, 20).0[&task_key("finish-only")],
            "-"
        );
        // A Task, not its parent span, may be the widest offscreen value.
        tasks.observe_record(&activity(
            "b",
            EventKind::TaskFinished {
                outcome: TaskOutcome::Failed,
            },
            15 + 123 * 86400,
        ));
        let (_, full_header, full_column) = render(&tasks, &app, 30, 240, 20);
        let (top, top_header, top_column) = render(&tasks, &app, 30, 240, 2);
        assert!(!top.contains_key(&task_key("b")));
        assert_eq!((full_header, full_column), (top_header, top_column));
        let (cells, _, _) = render(&tasks, &app, 30, 240, 20);
        assert_eq!(cells[&task_key("b")], "123d00h");
        assert_eq!(cells[&stage], "20s");

        seeded.observe_record(&live_boundary("b", true, 120));
        for (now, span, expected) in [(123, "2m03s", "3s"), (124, "2m04s", "4s")] {
            let (cells, _, _) = render(&seeded, &running, now, 240, height);
            assert_eq!(cells[&stage], span);
            assert_eq!(cells[&execution("invocation")], "1m34s");
            assert_eq!(cells[&execution("b")], expected);
        }
        seeded.observe_record(&live_boundary("b", false, 125));
        for now in [125, 600] {
            let (cells, _, _) = render(&seeded, &running, now, 240, height);
            assert_eq!(cells[&stage], "2m05s");
            assert_eq!(cells[&execution("b")], "5s");
            assert_eq!(cells[&execution("invocation")], "1m34s");
        }

        // An overlapping stale historical close must not stop a live start.
        // No subsequent log frame is required for the duration to advance.
        let exec_definition = StaticDefinition::from_expanded_bytes(
            br#"{"default_model": "openai/true", "stages": [{"name": "work", "type": "exec", "options": {"cmds": ["true"]}}]}"#,
        )
        .unwrap();
        let mut silent = StageTree::new(id.clone());
        let mut exec_start = records[0].clone();
        if let EventKind::StageBoundary { stage_type, .. } = &mut exec_start.event {
            *stage_type = "exec".into();
        }
        silent.observe_record(&exec_start);
        silent.seed(history.statuses.clone());
        silent.load(&exec_definition);
        for (now, expected) in [(123, "2m03s"), (124, "2m04s")] {
            let (cells, _, _) = render(&silent, &running, now, 240, height);
            assert_eq!(cells[&stage], expected);
        }
        running.on_run_stopped(id.clone());
        for now in [125, 600] {
            let (cells, _, _) = render(&silent, &running, now, 240, height);
            assert_eq!(cells[&stage], "-");
        }

        // A long completed attempt sizes duration even when it is offscreen.
        seeded.observe_record(&live_boundary("long", true, 200));
        seeded.observe_record(&live_boundary("long", false, 200 + 123 * 86400));
        seeded.cursor = RowKey::Root;
        let (_, full_header, full_column) = render(&seeded, &app, 600, 240, 30);
        let (top, top_header, top_column) = render(&seeded, &app, 600, 240, 3);
        assert!(!top.contains_key(&execution("long")));
        assert_eq!(top[&RowKey::Root], "-");
        assert_eq!(full_header, top_header);
        assert_eq!(full_column, top_column);
        seeded.cursor = execution("long");
        let (bottom, bottom_header, bottom_column) = render(&seeded, &app, 600, 240, 3);
        assert_eq!(bottom[&execution("long")], "123d00h");
        assert_eq!(top_header, bottom_header);
        assert_eq!(top_column, bottom_column);
        let (narrow, header, _) = render(&seeded, &app, 600, 20, 3);
        assert_eq!(narrow[&execution("long")], "123d00h");
        for usage in crate::presentation::USAGE_HEADERS {
            assert!(!header.contains(usage), "{header}");
        }

        // Exercise the existing view toggle without a terminal or key loop.
        use super::super::{screen::RunsView, widgets::LiveAreaWidget};
        let mut view = RunsView::new();
        let mut app = App::new("test-project".to_owned());
        let legend_area = ratatui::layout::Rect::new(0, 0, 240, 30);
        for watch in [false, true] {
            app.watch_following = watch.then(|| id.clone());
            let mut ctx = super::super::screen_app::render_context(&app, "0", None, |_| false);
            ctx.watch_tree = Some(&seeded);
            ctx.now = noon + chrono::Duration::seconds(600);
            for open in [false, true, false] {
                view.legend_open = open;
                let mut buffer = ratatui::buffer::Buffer::empty(legend_area);
                LiveAreaWidget::render(&mut view, legend_area, &mut buffer, &ctx);
                let text: String = (0..legend_area.height)
                    .flat_map(|y| (0..legend_area.width).map(move |x| (x, y)))
                    .map(|position| buffer[position].symbol())
                    .collect();
                let label = if watch {
                    "root: whole run; stage: span incl. gaps; attempt: elapsed"
                } else {
                    crate::presentation::DURATION_LABEL
                };
                assert_eq!(text.contains(label), open, "watch={watch}, open={open}");
            }
        }
    }

    fn listing_view(listing: &mut RunSnapshot) -> &mut gremlins::executor::gremlin::GremlinStatus {
        let RunSnapshot::Readable(status) = listing else {
            panic!("expected readable listing");
        };
        &mut status.view
    }

    async fn listing_fixture(resp: &serde_json::Value) -> Vec<super::RunSnapshot> {
        use gremlins::definition::StaticDefinition;
        use gremlins::executor::gremlin::{Gremlin, GremlinConfig, RunUsage};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fixture.json");
        std::fs::write(&path, r#"{"default_model": "openai/true", "stages": []}"#).unwrap();
        let definition =
            StaticDefinition::from_expanded_bytes(&std::fs::read(&path).unwrap()).unwrap();
        let gremlin = Gremlin::init(
            "fixture",
            &path,
            &definition,
            &HashMap::new(),
            None,
            &GremlinConfig {
                ephemeral: true,
                ..Default::default()
            },
            std::sync::Arc::new(gremlins::config::Config::default()),
            "test",
        )
        .await
        .unwrap();
        let mut listings = Vec::new();
        for entry in resp["gremlins"].as_array().unwrap() {
            let mut view = if let Some(ended_at) = entry["ended_at"].as_str() {
                let _sandbox = Sandbox::new();
                gremlins::store_test_support::persist_ended_listing(
                    entry["status"].as_str().unwrap(),
                    entry["started_at"].as_str().unwrap(),
                    ended_at,
                );
                gremlins::executor::gremlin::GremlinView::from("fixture-ended")
                    .await
                    .unwrap()
                    .status_view()
            } else {
                gremlin.status_view().await.unwrap()
            };
            let text = |key: &str| entry[key].as_str().unwrap_or("").to_owned();
            view.id = text("id");
            view.status = text("status");
            view.stage = text("stage");
            view.started_at = text("started_at");
            view.project_root = text("project").into();
            view.usage = RunUsage {
                revision: entry["revision"].as_u64().unwrap_or_default(),
                prompt_tokens: entry["prompt_tokens"].as_u64(),
                completion_tokens: entry["completion_tokens"].as_u64(),
                reasoning_tokens: entry["reasoning_tokens"].as_u64(),
                cached_input_tokens: entry["cached_input_tokens"].as_u64(),
                cache_creation_input_tokens: entry["cache_creation_input_tokens"].as_u64(),
                turns: entry["turns"].as_u64(),
            };
            listings.push(super::RunSnapshot::Readable(Box::new(RunSnapshotStatus {
                view,
                launch_cmd: text("launch"),
            })));
        }
        listings
    }

    #[tokio::test]
    async fn reconciled_duration_ticks_in_overview_and_tree_then_freezes_at_recorded_end() {
        use super::super::{
            screen::RunsView, screen_app::render_context, stage_tree::StageTree,
            widgets::LiveAreaWidget,
        };
        use ratatui::{buffer::Buffer, layout::Rect};

        let mut app = App::new("test-project".to_owned());
        let running = listing_fixture(&serde_json::json!({"gremlins": [{
            "id": "clock-run", "status": "running", "revision": 7,
            "started_at": "2026-01-01T12:00:00Z", "prompt_tokens": 12000
        }]}))
        .await;
        reconcile_store_snapshot(&mut app, &running);
        assert!(!app.watch_clock_running());
        app.show_runs();
        assert!(app.watch_clock_running());
        app.watch_following = Some("clock-run".into());
        assert!(app.watch_clock_running());
        app.watch_following = Some("missing".into());
        assert!(!app.watch_clock_running());
        app.watch_following = None;
        let tree = StageTree::new("clock-run".into());
        let mut overview = RunsView::new();
        let area = Rect::new(0, 0, 240, 8);
        let mut assert_duration = |app: &App, now: &str, expected: &str| {
            let mut ctx = render_context(app, "1", None, |_| false);
            ctx.now = chrono::DateTime::parse_from_rfc3339(now)
                .unwrap()
                .with_timezone(&chrono::Utc);
            let mut buffer = Buffer::empty(area);
            LiveAreaWidget::render(&mut overview, area, &mut buffer, &ctx);
            let row_text = |buffer: &Buffer, y| -> String {
                (0..area.width).map(|x| buffer[(x, y)].symbol()).collect()
            };
            let overview_row = (0..area.height)
                .map(|y| row_text(&buffer, y))
                .find(|row| row.contains("clock-run"))
                .expect("overview run row");
            assert!(
                overview_row.split_whitespace().any(|cell| cell == expected),
                "overview at {now}: {overview_row}"
            );

            ctx.watch_tree = Some(&tree);
            let mut buffer = Buffer::empty(area);
            super::super::stage_tree::view::render(area, &mut buffer, &ctx);
            let root = row_text(&buffer, 1);
            assert!(root.contains("clock-run"), "{root}");
            assert!(
                root.split_whitespace().any(|cell| cell == expected),
                "tree root at {now}: {root}"
            );
        };
        assert_duration(&app, "2026-01-01T12:01:34Z", "1m34s");
        assert_duration(&app, "2026-01-01T12:01:35Z", "1m35s");

        // Lifecycle metadata must refresh even when usage has not advanced.
        let done = listing_fixture(&serde_json::json!({"gremlins": [{
            "id": "clock-run", "status": "done", "revision": 7,
            "started_at": "2026-01-01T12:00:00Z",
            "ended_at": "2026-01-01T12:01:36Z", "prompt_tokens": 12000
        }]}))
        .await;
        reconcile_store_snapshot(&mut app, &done);
        assert_eq!(app.active_runs["clock-run"].status, "done");
        assert_eq!(app.active_runs["clock-run"].usage_revision, Some(7));
        assert_duration(&app, "2026-01-01T12:05:00Z", "1m36s");

        for (status, terminal) in [
            ("done", App::on_run_completed as fn(&mut App, String)),
            ("failed", App::on_run_failed),
            ("stopped", App::on_run_stopped),
        ] {
            let mut terminal_listing = done.clone();
            listing_view(&mut terminal_listing[0]).status = status.into();
            for listing_first in [false, true] {
                reconcile_store_snapshot(&mut app, &running);
                if listing_first {
                    reconcile_store_snapshot(&mut app, &terminal_listing);
                }
                terminal(&mut app, "clock-run".into());
                assert!(!app.watch_clock_running());
                app.watch_following = Some("clock-run".into());
                app.on_run_started("other".into(), String::new(), String::new());
                assert!(!app.watch_clock_running());
                app.watch_following = Some("missing".into());
                assert!(!app.watch_clock_running());
                app.on_run_removed("other");
                app.watch_following = None;
                assert_duration(
                    &app,
                    "2026-01-01T12:05:00Z",
                    if listing_first { "1m36s" } else { "-" },
                );
                if !listing_first {
                    reconcile_store_snapshot(&mut app, &terminal_listing);
                }
                assert_duration(&app, "2026-01-01T12:06:00Z", "1m36s");
            }
        }
    }

    #[tokio::test]
    async fn recreated_chat_rejects_stale_listings_before_home_and_watch_can_regress() {
        for initial in [true, false] {
            let mut app = App::new("test-project".to_owned());
            app.set_chat_run_id("chat".into());
            let mut current = listing_fixture(&serde_json::json!({"gremlins":[{
                "id":"chat", "status":"running", "revision":7,
                "prompt_tokens":12000, "completion_tokens":600, "reasoning_tokens":200
            }]}))
            .await;
            app.upsert_run_from_listing(listing_view(&mut current[0]));
            reconcile_store_snapshot(&mut app, &[]);
            assert!(!app.active_runs.contains_key("chat"));
            for revision in [0, 6] {
                let stale = listing_fixture(&serde_json::json!({"gremlins":[{
                    "id":"chat", "status":"done", "revision":revision,
                    "prompt_tokens":1, "completion_tokens":1, "reasoning_tokens":1
                }]}))
                .await;
                if initial {
                    StatusReads::default().apply_snapshot(&mut app, 0, &stale);
                } else {
                    reconcile_store_snapshot(&mut app, &stale);
                }
                let run = &app.active_runs["chat"];
                assert_eq!(run.status, "done");
                assert_eq!(run.usage_revision, Some(7));
                assert_eq!(run.prompt_tokens, Some(12000));
                assert_eq!(run.completion_tokens, Some(600));
                assert_eq!(run.reasoning_tokens, Some(200));
                assert_eq!(run.cached_input_tokens, None);
                assert_eq!(run.cache_creation_input_tokens, None);
                assert_eq!(run.turns, None);
                app.on_run_removed("chat");
            }
            let mut newer = current.clone();
            listing_view(&mut newer[0]).usage.revision = 8;
            listing_view(&mut newer[0]).usage.prompt_tokens = Some(15000);
            reconcile_store_snapshot(&mut app, &newer);
            assert_eq!(app.active_runs["chat"].prompt_tokens, Some(15000));
        }
    }

    #[tokio::test]
    async fn store_snapshot_rejects_stale_and_prunes_equal_count_replacements() {
        let old =
            listing_fixture(&serde_json::json!({"gremlins":[{"id":"old","status":"running"}]}))
                .await;
        let new =
            listing_fixture(&serde_json::json!({"gremlins":[{"id":"new","status":"done"}]})).await;
        let mut app = App::new("test-project".to_owned());
        let mut reads = StatusReads::default();
        assert!(reads.apply_snapshot(&mut app, 0, &old).is_empty());
        app.watch_selection = Some("old".into());
        let generation = reads.request().unwrap();
        assert!(reads.apply_snapshot(&mut app, 0, &new).is_empty());
        assert!(app.active_runs.contains_key("old"));
        assert!(!app.active_runs.contains_key("new"));
        assert_eq!(reads.apply_snapshot(&mut app, generation, &new), ["old"]);
        assert!(!app.active_runs.contains_key("old"));
        assert_eq!(app.active_runs["new"].status, "done");
        assert_ne!(app.watch_selection.as_deref(), Some("old"));
        reads.request();
        assert_eq!(
            reads.apply_snapshot(&mut app, reads.generation(), &[]),
            ["new"]
        );
    }

    #[tokio::test]
    async fn second_request_invalidates_in_flight_store_snapshot() {
        let mut reads = StatusReads::default();
        let mut app = App::new("test-project".to_owned());
        let initial = listing_fixture(&serde_json::json!({"gremlins":[{
            "id":"new-run", "status":"running"
        }]}))
        .await;
        reads.apply_snapshot(&mut app, reads.generation(), &initial);
        let generation = reads.request().unwrap();

        assert_eq!(reads.request(), None);
        assert_ne!(generation, reads.generation());
        let stale = listing_fixture(&serde_json::json!({"gremlins":[]})).await;
        reads.apply_snapshot(&mut app, generation, &stale);
        assert!(app.active_runs.contains_key("new-run"));
    }

    #[tokio::test]
    async fn initial_and_refresh_listings_own_totals_for_every_status() {
        for status in ["running", "orphan", "done", "failed", "stopped"] {
            let mut app = App::new("test-project".to_owned());
            let mut runs = listing_fixture(&serde_json::json!({"gremlins":[{
                "id":"run", "status":status, "prompt_tokens":12800,
                "completion_tokens":200, "turns":16
            }]}))
            .await;
            let mut reads = StatusReads::default();
            reads.apply_snapshot(&mut app, 0, &runs);
            assert_eq!(app.active_runs["run"].prompt_tokens, Some(12800));
            app.on_token_usage("run".into(), Some(800), Some(100));
            assert_eq!(app.active_runs["run"].prompt_tokens, Some(12800));
            listing_view(&mut runs[0]).usage.prompt_tokens = Some(13600);
            let generation = reads.request().unwrap();
            reads.apply_snapshot(&mut app, generation, &runs);
            let run = &app.active_runs["run"];
            assert_eq!(run.status, status);
            assert_eq!(run.prompt_tokens, Some(13600));
            assert_eq!(run.completion_tokens, Some(200));
            assert_eq!(run.turns, Some(16));
            assert_eq!(run.last_prompt_tokens, Some(800));
            assert_eq!(run.last_cached_input_tokens, Some(100));
        }
    }

    #[tokio::test]
    async fn stale_initial_snapshot_is_replaced_before_initializing_metadata() {
        let runs = listing_fixture(&serde_json::json!({"gremlins":[{
            "id":"done", "status":"done", "prompt_tokens":100, "turns":3
        }]}))
        .await;
        let mut app = App::new("test-project".to_owned());
        app.on_run_started("live".into(), "pipeline".into(), "work".into());
        app.watch_following = Some("live".into());
        let mut reads = StatusReads::default();
        let generation = reads.request().unwrap();
        assert!(reads.apply_snapshot(&mut app, 0, &runs).is_empty());
        assert_eq!(app.active_runs.len(), 1);
        assert_eq!(app.watch_following.as_deref(), Some("live"));
        assert!(!app.active_runs.contains_key("done"));
        assert_eq!(reads.apply_snapshot(&mut app, generation, &runs), ["live"]);
        assert_eq!(app.active_runs.len(), 1);
        assert_eq!(app.watch_following, None);
        let done = &app.active_runs["done"];
        assert_eq!(done.prompt_tokens, Some(100));
        assert_eq!(done.turns, Some(3));
        assert_eq!(done.last_prompt_tokens, None);
    }

    #[tokio::test]
    async fn late_initial_snapshot_cannot_resurrect_pruned_runs_or_overwrite_repairs() {
        let stale = listing_fixture(&serde_json::json!({"gremlins":[
            {"id":"removed", "status":"running"},
            {"id":"kept", "status":"running", "prompt_tokens":1}
        ]}))
        .await;
        let fresh = listing_fixture(&serde_json::json!({"gremlins":[
            {"id":"kept", "status":"done", "prompt_tokens":100}
        ]}))
        .await;
        let mut app = App::new("test-project".to_owned());
        app.on_run_started("removed".into(), "pipeline".into(), "work".into());
        let mut reads = StatusReads::default();
        let generation = reads.request().unwrap();
        assert_eq!(
            reads.apply_snapshot(&mut app, generation, &fresh),
            ["removed"]
        );
        assert!(reads.apply_snapshot(&mut app, 0, &stale).is_empty());
        assert!(!app.active_runs.contains_key("removed"));
        assert_eq!(app.active_runs["kept"].status, "done");
        assert_eq!(app.active_runs["kept"].prompt_tokens, Some(100));
    }

    #[tokio::test]
    async fn store_resync_preserves_live_metadata_and_nonterminal_usage() {
        for status in ["running", "orphan", "done", "failed", "stopped"] {
            let runs = listing_fixture(&serde_json::json!({"gremlins":[{
                "id":"run", "status":status, "stage":"disk-stage",
                "project":"/disk", "prompt_tokens":100, "turns":3
            }]}))
            .await;
            let mut app = App::new("test-project".to_owned());
            app.on_run_started("run".into(), "live-definition".into(), "live-stage".into());
            let run = app.active_runs.get_mut("run").unwrap();
            run.project_root = Some("/live".into());
            run.sub_stage = "live-substage".into();
            run.prompt_tokens = Some(7);
            run.turns = Some(1);
            super::reconcile_store_snapshot(&mut app, &runs);
            let run = &app.active_runs["run"];
            assert_eq!(run.status, status);
            assert_eq!(run.stage, "live-stage");
            assert_eq!(run.sub_stage, "live-substage");
            assert_eq!(run.definition, "live-definition");
            assert_eq!(run.project_root, Some("/live".into()));
            assert_eq!(run.prompt_tokens, Some(100));
            assert_eq!(run.turns, Some(3));
        }
    }

    #[tokio::test]
    async fn terminal_snapshot_usage_cases() {
        for status in ["done", "failed", "stopped"] {
            for (case, missing) in [
                ("repairs_terminal_usage", false),
                ("clears_missing_counters", true),
            ] {
                let mut runs = listing_fixture(&if missing {
                    serde_json::json!({"gremlins":[{"id":"run", "status":status}]})
                } else {
                    serde_json::json!({"gremlins":[{
                        "id":"run", "status":status, "prompt_tokens":1000,
                        "completion_tokens":0, "reasoning_tokens":7,
                        "cached_input_tokens":400, "cache_creation_input_tokens":20,
                        "turns":3
                    }]})
                })
                .await;
                let mut app = App::new("test-project".to_owned());
                if missing {
                    app.on_run_started("run".into(), "pipeline".into(), "work".into());
                    app.on_token_usage("run".into(), Some(80), Some(30));
                    assert!(
                        super::reconcile_store_snapshot(&mut app, &runs).is_empty(),
                        "{case}/{status}"
                    );
                } else {
                    app.upsert_run_from_listing(listing_view(&mut runs[0]));
                    let run = app.active_runs.get_mut("run").unwrap();
                    run.last_prompt_tokens = Some(80);
                    run.last_cached_input_tokens = Some(30);
                    run.prompt_tokens = Some(1);
                    super::reconcile_store_snapshot(&mut app, &runs);
                }
                let run = &app.active_runs["run"];
                assert_eq!(run.status, status, "{case}/{status}");
                assert_eq!(
                    (
                        run.prompt_tokens,
                        run.completion_tokens,
                        run.reasoning_tokens,
                        run.cached_input_tokens,
                        run.cache_creation_input_tokens,
                        run.turns
                    ),
                    if missing {
                        (None, None, None, None, None, Some(0))
                    } else {
                        (Some(1000), Some(0), Some(7), Some(400), Some(20), Some(3))
                    },
                    "{case}/{status}"
                );
                assert_eq!(run.last_prompt_tokens, Some(80), "{case}/{status}");
                assert_eq!(run.last_cached_input_tokens, Some(30), "{case}/{status}");
            }
        }
    }

    #[tokio::test]
    async fn panicking_reads_return_useful_errors() {
        for context in ["listing runs", "/ls", "/info"] {
            let error = store_read(context, async { panic!("broken store") })
                .await
                .unwrap_err();
            assert_eq!(
                error,
                format!("error: {context}: store read panicked: broken store")
            );
        }
        assert_eq!(store_read("listing runs", async { 42 }).await, Ok(42));
    }

    struct Sandbox {
        _lock: MutexGuard<'static, ()>,
        _dir: tempfile::TempDir,
        previous: Option<OsString>,
    }

    impl Sandbox {
        fn new() -> Self {
            let lock = super::super::test_support::CONFIG_ENV_LOCK.lock().unwrap();
            let dir = tempfile::tempdir().unwrap();
            let previous = std::env::var_os("GREMLINS_SANDBOX_ROOT");
            std::env::set_var("GREMLINS_SANDBOX_ROOT", dir.path());
            gremlins::config::clear_global();
            Self {
                _lock: lock,
                _dir: dir,
                previous,
            }
        }

        fn run(&self, id: &str, status: &str, date: &str, usage: RunUsage) {
            gremlins::store_test_support::persist_run(id, status, date, usage);
        }
    }

    impl Drop for Sandbox {
        fn drop(&mut self) {
            match &self.previous {
                Some(value) => std::env::set_var("GREMLINS_SANDBOX_ROOT", value),
                None => std::env::remove_var("GREMLINS_SANDBOX_ROOT"),
            }
            gremlins::config::clear_global();
        }
    }

    async fn receive(receiver: &mut mpsc::UnboundedReceiver<ResultEvent>) -> ResultEvent {
        tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn initial_snapshot_contains_done_and_orphan_without_daemon() {
        let sandbox = Sandbox::new();
        sandbox.run(
            "gr-done",
            "done",
            "2025-01-01",
            RunUsage {
                prompt_tokens: Some(100),
                completion_tokens: Some(20),
                reasoning_tokens: Some(3),
                cached_input_tokens: Some(40),
                cache_creation_input_tokens: Some(5),
                turns: Some(2),
                ..Default::default()
            },
        );
        sandbox.run("gr-orphan", "running", "2025-01-02", RunUsage::default());
        let (sender, mut receiver) = mpsc::unbounded_channel();
        fetch_runs(&sender, 0);
        let ResultEvent::Snapshot { generation, runs } = receive(&mut receiver).await else {
            panic!("expected snapshot")
        };
        assert_eq!(generation, 0);
        let mut app = super::super::App::new("test-project".to_owned());
        StatusReads::default().apply_snapshot(&mut app, generation, &runs);
        assert_eq!(app.active_runs.len(), 2);
        assert_eq!(app.active_runs["gr-orphan"].status, "orphan");
        let done = &app.active_runs["gr-done"];
        assert_eq!(done.prompt_tokens, Some(100));
        assert_eq!(done.completion_tokens, Some(20));
        assert_eq!(done.reasoning_tokens, Some(3));
        assert_eq!(done.cached_input_tokens, Some(40));
        assert_eq!(done.cache_creation_input_tokens, Some(5));
        assert_eq!(done.turns, Some(2));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn persisted_resync_prunes_repairs_and_rejects_stale_results() {
        let sandbox = Sandbox::new();
        sandbox.run(
            "A",
            "done",
            "2025-01-01",
            RunUsage {
                prompt_tokens: Some(101),
                completion_tokens: Some(22),
                reasoning_tokens: Some(3),
                cached_input_tokens: Some(40),
                cache_creation_input_tokens: Some(5),
                turns: Some(6),
                ..Default::default()
            },
        );
        let mut app = super::super::App::new("test-project".to_owned());
        for id in ["A", "B"] {
            app.on_run_started(id.into(), "test".into(), "work".into());
        }
        let (sender, mut receiver) = mpsc::unbounded_channel();
        let mut reads = StatusReads::default();
        reads.refresh(&sender);
        let ResultEvent::Snapshot { generation, runs } = receive(&mut receiver).await else {
            panic!("expected snapshot")
        };
        assert_eq!(reads.apply_snapshot(&mut app, generation, &runs), ["B"]);
        let run = &app.active_runs["A"];
        assert_eq!(run.status, "done");
        assert_eq!(run.prompt_tokens, Some(101));
        assert_eq!(run.completion_tokens, Some(22));
        assert_eq!(run.reasoning_tokens, Some(3));
        assert_eq!(run.cached_input_tokens, Some(40));
        assert_eq!(run.cache_creation_input_tokens, Some(5));
        assert_eq!(run.turns, Some(6));
        reads.complete(generation, &sender);
        reads.refresh(&sender);
        reads.refresh(&sender);
        let ResultEvent::Snapshot { generation, runs } = receive(&mut receiver).await else {
            panic!("expected snapshot")
        };
        app.update_run_status("A", "running");
        app.on_run_started("B".into(), "test".into(), "work".into());
        assert!(reads.apply_snapshot(&mut app, generation, &runs).is_empty());
        assert_eq!(app.active_runs.len(), 2);
        assert_eq!(app.active_runs["A"].status, "running");
        assert_eq!(app.active_runs["A"].prompt_tokens, Some(101));
        assert_eq!(app.active_runs["B"].status, "running");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ls_renders_shared_columns_usage_duration_and_date_order() {
        let sandbox = Sandbox::new();
        sandbox.run("gr-new", "done", "2025-02-01", RunUsage::default());
        sandbox.run(
            "gr-old",
            "done",
            "2025-01-01",
            RunUsage {
                prompt_tokens: Some(60000),
                completion_tokens: Some(2000),
                reasoning_tokens: Some(500),
                cached_input_tokens: Some(40000),
                cache_creation_input_tokens: Some(10000),
                turns: Some(3),
                ..Default::default()
            },
        );
        sandbox.run(
            "gr-zero",
            "done",
            "2025-03-01",
            RunUsage {
                prompt_tokens: Some(0),
                completion_tokens: Some(10),
                cached_input_tokens: Some(0),
                cache_creation_input_tokens: Some(0),
                reasoning_tokens: Some(0),
                turns: Some(0),
                ..Default::default()
            },
        );
        sandbox.run(
            "gr-missing-reads",
            "done",
            "2025-04-01",
            RunUsage {
                prompt_tokens: Some(42000),
                ..Default::default()
            },
        );
        gremlins::store_test_support::rewrite_shared_listing_columns();
        let mut runs = fetch_run_snapshots().await.unwrap();
        runs.reverse(); // Formatting, not discovery, must impose date order.
        let expected = [
            "ID                STATUS  STAGE   DATE                  PROJECT        ◷    ↑   ↓    ∴    %   Σ↑  ↻  LAUNCH                                                  ",
            "gr-old            done    finish  2025-01-01T00:00:00Z  /tmp/项目  1h02m  20k  2k  500  67%  60k  3  gremlins launch a-very-long-definition.json --model test",
            "gr-new            done    finish  2025-02-01            /tmp/项目      -    -   -    -    -    -  -  gremlins launch a-very-long-definition.json --model test",
            "gr-zero           done    finish  2025-03-01            /tmp/项目      -    0  10    0    -    0  0  gremlins launch a-very-long-definition.json --model test",
            "gr-missing-reads  done    finish  2025-04-01            /tmp/项目      -    -   -    -    -  42k  -  gremlins launch a-very-long-definition.json --model test",
        ];
        assert_eq!(format_listings_with_width(&mut runs, None), expected);
        let narrow = [
            "ID                STATUS  STAGE   DATE                  PROJECT        ◷    ↑   ↓    ∴    %   Σ↑  ↻  LAUNCH              ",
            "gr-old            done    finish  2025-01-01T00:00:00Z  /tmp/项目  1h02m  20k  2k  500  67%  60k  3  gremlins launch a-v…",
            "gr-new            done    finish  2025-02-01            /tmp/项目      -    -   -    -    -    -  -  gremlins launch a-v…",
            "gr-zero           done    finish  2025-03-01            /tmp/项目      -    0  10    0    -    0  0  gremlins launch a-v…",
            "gr-missing-reads  done    finish  2025-04-01            /tmp/项目      -    -   -    -    -  42k  -  gremlins launch a-v…",
        ];
        assert_eq!(format_listings_with_width(&mut runs, Some(121)), narrow);
        assert_eq!(format_listings(&mut []).len(), 1);
        assert!(format_listings(&mut [])[0].starts_with("ID"));
        let (sender, mut receiver) = mpsc::unbounded_channel();
        let target = Target::from_run("receipt-owner");
        run(&sender, target.clone(), StoreQuery::List);
        let ResultEvent::Output {
            target: actual,
            lines,
        } = receive(&mut receiver).await
        else {
            panic!("expected output")
        };
        assert_eq!(actual, target);
        assert_eq!(lines, format_listings(&mut runs));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ls_and_info_display_active_nested_stage() {
        let sandbox = Sandbox::new();
        sandbox.run("gr-nested", "running", "2025-01-01", RunUsage::default());
        gremlins::store_test_support::rewrite_active_nested_listing();

        let (sender, mut receiver) = mpsc::unbounded_channel();
        let target = Target::from_run("receipt-owner");
        run(&sender, target.clone(), StoreQuery::List);
        let ResultEvent::Output { lines, .. } = receive(&mut receiver).await else {
            panic!("expected listing")
        };
        assert_eq!(lines[1].split_whitespace().nth(2), Some("work"));

        run(
            &sender,
            target,
            StoreQuery::Info {
                id: "gr-nested".into(),
            },
        );
        let ResultEvent::Output { lines, .. } = receive(&mut receiver).await else {
            panic!("expected info")
        };
        let info: serde_json::Value = serde_json::from_str(&lines.join("\n")).unwrap();
        assert_eq!(info["stage"], "work");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn info_reads_persisted_state_and_reports_missing_without_socket() {
        let sandbox = Sandbox::new();
        sandbox.run("gr-info", "done", "2025-01-01", RunUsage::default());
        let info = GremlinView::from("gr-info")
            .await
            .unwrap()
            .status_view()
            .info_json();
        assert!(info.contains_key("log_file"));
        assert!(info.contains_key("bail_info"));
        let expected = serde_json::to_string_pretty(&info).unwrap();
        let missing_error = GremlinView::from("gr-missing").await.err().unwrap();
        let (sender, mut receiver) = mpsc::unbounded_channel();
        let target = Target::from_run("receipt-owner");
        for (id, expected) in [
            ("gr-info", expected),
            (
                "gr-missing",
                format!("error: gremlin gr-missing: {missing_error}"),
            ),
        ] {
            run(
                &sender,
                target.clone(),
                StoreQuery::Info { id: id.to_owned() },
            );
            let ResultEvent::Output {
                target: actual,
                lines,
            } = receive(&mut receiver).await
            else {
                panic!("expected output")
            };
            assert_eq!(actual, target);
            assert_eq!(lines, [expected]);
        }
    }
}
