//! The selected tree row owns a persisted log reader, independently of live status.
use crate::daemon_client::LogFollow;
use gremlins::events::CorrId;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use tokio::sync::mpsc;

use super::{
    app::App,
    screen::LiveArea,
    stage_tree::RowKey,
    stream_pane::{watch_record_visible, StreamPane},
};

#[derive(Clone, Debug, PartialEq, Eq)]
struct Selection {
    run: String,
    row: RowKey,
}

impl Selection {
    #[cfg(test)]
    fn start(&self, body_height: usize) -> Result<(LogFollow, Vec<String>), String> {
        self.start_cancellable(body_height, Arc::new(AtomicBool::new(false)))
    }

    fn start_cancellable(
        &self,
        body_height: usize,
        cancelled: Arc<AtomicBool>,
    ) -> Result<(LogFollow, Vec<String>), String> {
        let (filter, exact_run) = match &self.row {
            // Typed filters keep stage names with `:` or `\\` correctly escaped.
            // Exact-run admission happens during the streaming scan, before the
            // bounded tail, so child records cannot crowd out the stage's own.
            RowKey::Stage(path) => (
                CorrId::new()
                    .with_run(self.run.as_str())
                    .with_stage(path.as_str()),
                true,
            ),
            RowKey::Task {
                path,
                stage_run_id,
                task,
            } => (
                CorrId::new()
                    .with_run(self.run.as_str())
                    .with_stage(path.as_str())
                    .with_stage_run_id(stage_run_id.as_str())
                    .with_task(task.as_str()),
                true,
            ),
            RowKey::Child(id) => (CorrId::new().with_run(id.as_str()), false),
            RowKey::Execution { path, stage_run_id } => (
                CorrId::new()
                    .with_run(self.run.as_str())
                    .with_stage(path.as_str())
                    .with_stage_run_id(stage_run_id.as_str()),
                true,
            ),
            RowKey::Root => {
                return LogFollow::start_watch_cancellable(
                    &self.run,
                    body_height,
                    None,
                    false,
                    watch_record_visible,
                    enough_watch_rows,
                    cancelled,
                );
            }
        };
        LogFollow::start_watch_cancellable(
            &self.run,
            body_height,
            Some(filter),
            exact_run,
            watch_record_visible,
            enough_watch_rows,
            cancelled,
        )
    }
}

// The oldest fragment needs a safety row. Done fallback also depends on
// earlier invocation state, so provisional fallback rows cannot stop the scan.
fn enough_watch_rows(lines: &[String], height: usize) -> bool {
    use gremlins::{events::EventKind, log_record::LogRecord};
    let mut known = std::collections::HashSet::new();
    let mut pane = StreamPane::default();
    for line in lines {
        if let Ok(record) = LogRecord::decode(line) {
            let invocation = super::protocol::stream_identity_from_record(&record);
            match &record.event {
                EventKind::StreamChunk { text } if !text.is_empty() => {
                    known.insert(invocation);
                }
                EventKind::StreamReset => {
                    known.insert(invocation);
                }
                EventKind::Done { text, summary, .. }
                    if (!text.is_empty() || !summary.is_empty())
                        && !known.contains(&invocation) =>
                {
                    return false;
                }
                _ => {}
            }
        }
        pane.push_stream_line(line.clone());
    }
    pane.log_lines().len() > height
}

pub(super) struct ResultEvent {
    generation: u64,
    result: Result<(LogFollow, Vec<String>), String>,
}

#[derive(Default)]
pub(super) struct WatchLog {
    selection: Option<Selection>,
    previewing: bool,
    generation: u64,
    follow: Option<LogFollow>,
    body_height: usize,
    cancelled: Arc<AtomicBool>,
    pending: bool,
    sender: Option<mpsc::UnboundedSender<ResultEvent>>,
}

impl WatchLog {
    pub(super) fn reconcile(
        &mut self,
        app: &App,
        sender: &mpsc::UnboundedSender<ResultEvent>,
        live: &mut LiveArea<impl ratatui::backend::Backend>,
    ) {
        let body_height = super::screen_app::watch_body_height(live, app);
        let selection = if app.watch_following.is_some() {
            app.watch_tree.as_ref().map(|tree| Selection {
                run: tree.run_id.clone(),
                row: tree.cursor.clone(),
            })
        } else if body_height > 0 {
            app.watch_selection.as_ref().map(|run| Selection {
                run: run.clone(),
                row: RowKey::Root,
            })
        } else {
            None
        };
        let previewing = app.watch_following.is_none() && selection.is_some();
        if self.selection == selection
            && self.previewing == previewing
            && (selection.is_none() || body_height <= self.body_height)
        {
            return;
        }
        self.previewing = previewing;
        self.restart(selection, sender, live, app);
    }

    pub(super) fn reconnected(
        &mut self,
        app: &App,
        sender: &mpsc::UnboundedSender<ResultEvent>,
        live: &mut LiveArea<impl ratatui::backend::Backend>,
    ) {
        if self.selection.is_some() {
            self.restart(self.selection.clone(), sender, live, app);
        }
    }

    fn restart(
        &mut self,
        selection: Option<Selection>,
        sender: &mpsc::UnboundedSender<ResultEvent>,
        live: &mut LiveArea<impl ratatui::backend::Backend>,
        app: &App,
    ) {
        self.cancelled.store(true, Ordering::Relaxed);
        self.cancelled = Arc::new(AtomicBool::new(false));
        self.pending = false;
        self.sender = Some(sender.clone());
        self.generation += 1;
        self.follow = None;
        self.selection = selection.clone();
        live.clear_watch_stream();
        self.body_height = super::screen_app::watch_body_height(live, app);
        if selection.is_some() {
            // Never show the previous row's output under the new row's header.
            live.clear_watch_stream();
            live.push_watch_line("loading…".into());
        }
        if let Some(selection) = selection {
            let body_height = self.body_height;
            let cancelled = self.cancelled.clone();
            self.launch(move || selection.start_cancellable(body_height, cancelled));
        }
    }

    // Both initial scans and retries own the reader off-thread. Keep the timer
    // alive while they run, but never queue a second job for this generation.
    fn launch(
        &mut self,
        work: impl FnOnce() -> Result<(LogFollow, Vec<String>), String> + Send + 'static,
    ) {
        if self.pending {
            return;
        }
        let Some(sender) = self.sender.clone() else {
            return;
        };
        self.pending = true;
        let generation = self.generation;
        tokio::task::spawn_blocking(move || {
            let result = work();
            let _ = sender.send(ResultEvent { generation, result });
        });
    }

    pub(super) fn is_active(&self) -> bool {
        self.pending || self.follow.is_some()
    }

    pub(super) fn apply<B: ratatui::backend::Backend>(
        &mut self,
        event: ResultEvent,
        live: &mut LiveArea<B>,
    ) {
        if event.generation != self.generation || self.selection.is_none() {
            return;
        }
        live.clear_watch_stream();
        match event.result {
            Ok((follow, lines)) => {
                self.pending = false;
                self.follow = (!follow.is_ended()).then_some(follow);
                live.seed_watch_lines(lines, self.body_height);
            }
            Err(error) => {
                self.pending = false;
                self.follow = None;
                live.push_watch_line(format!("error: {error}"));
            }
        }
    }

    fn push<B: ratatui::backend::Backend>(&self, lines: Vec<String>, live: &mut LiveArea<B>) {
        if self.selection.is_some() {
            for line in lines {
                live.push_watch_line(line);
            }
        }
    }

    pub(super) fn tick<B: ratatui::backend::Backend>(&mut self, live: &mut LiveArea<B>) {
        if self.pending {
            return;
        }
        if self
            .follow
            .as_ref()
            .is_some_and(|follow| !follow.has_reader())
        {
            let follow = self.follow.take().unwrap();
            if !follow.is_ended() {
                self.launch(move || follow.retry_watch());
            }
            return;
        }
        if let Some(follow) = &mut self.follow {
            let tick = follow.tick();
            self.push(tick.lines, live);
            match tick.end {
                Some(crate::daemon_client::End::Error(error)) => {
                    live.push_watch_line(format!("error: {error}"));
                    self.follow = None;
                }
                // Terminal: release the reader so the tick timer can stop; keep the pane.
                Some(_) => self.follow = None,
                None => {}
            }
        }
    }
}

impl Drop for WatchLog {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tui::stream_pane::WATCH_STREAM_MAX_LINES;
    use crate::tui::{screen_app, stage_tree::StageTree};
    use gremlins::log_record::LogRecord;
    use ratatui::backend::TestBackend;
    use serde_json::json;
    use std::{fs, io::Write, process::Command, time::Duration};

    const CHILD: &str = "GREMLINS_WATCH_LOG_CHILD";
    const CHILD_RUN: &str = "R.verify.1.left";
    type TestArea = LiveArea<TestBackend>;

    fn sandbox(name: &str, test: impl FnOnce()) {
        if std::env::var_os(CHILD).is_some() {
            gremlins::config::init_global().unwrap();
            test();
            fs::write(std::env::var_os(CHILD).unwrap(), b"completed").unwrap();
            return;
        }
        let root = tempfile::tempdir().unwrap();
        let completed = root.path().join("completed");
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &format!("tui::watch_log::tests::{name}"),
                "--nocapture",
            ])
            .env(CHILD, &completed)
            .env("GREMLINS_SANDBOX_ROOT", root.path())
            .output()
            .unwrap();
        assert!(
            output.status.success() && completed.is_file(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn record(run: &str, stage: &str, text: &str) -> String {
        let value = json!({"ts":1,"seq":1,"corr_id":format!("r:{run}:s:{stage}"),
            "event":{"type":"log_line","level":"info","line":text}});
        serde_json::to_string(&LogRecord::decode(&value.to_string()).unwrap()).unwrap()
    }

    fn log_fixture(records: &[String]) -> std::path::PathBuf {
        let dir = gremlins::config::state_root().join("R-0001");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("state.json"), r#"{"id":"R"}"#).unwrap();
        let path = dir.join("log");
        fs::write(&path, format!("{}\n", records.join("\n"))).unwrap();
        path
    }

    fn selection(row: RowKey) -> Selection {
        Selection {
            run: "R".into(),
            row,
        }
    }

    fn fixture() -> (App, TestArea) {
        let mut app = App::new();
        app.on_run_started("R".into(), "saved".into(), String::new());
        app.show_runs();
        app.watch_selection = Some("R".into());
        app.watch_following = Some("R".into());
        app.watch_tree = Some(StageTree::new("R".into()));
        let mut live = LiveArea::with_backend(TestBackend::new(160, 45), 160, 45);
        live.show_runs();
        (app, live)
    }

    fn rendered(app: &App, live: &mut TestArea) -> String {
        screen_app::compose(live, app, None).unwrap();
        live.backend()
            .buffer()
            .content
            .iter()
            .map(|cell| cell.symbol())
            .collect()
    }

    #[test]
    fn enough_counts_formatted_rows_with_oldest_fragment_safety() {
        let chunk = |text: &str| {
            json!({"ts":1,"seq":1,"corr_id":"r:R:s:inspect",
                "event":{"type":"stream_chunk","text":text}})
            .to_string()
        };
        let mut lines = vec![chunk("oldest"), chunk(" fragment"), chunk("\nnewest")];
        assert!(!enough_watch_rows(&lines, 2));
        assert!(enough_watch_rows(&lines, 1));
        lines.push(chunk("\nthird\nfourth"));
        assert!(enough_watch_rows(&lines, 3));
        assert!(!enough_watch_rows(&lines, 4));
        assert!(!enough_watch_rows(&[chunk("\n  \n")], 0));
    }

    #[test]
    fn sandbox_selection_scopes_history_before_tail() {
        sandbox("sandbox_selection_scopes_history_before_tail", || {
            let early = [
                record("R", "inspect", "parent-inspect"),
                record("R", "inspect.plan", "parent-plan"),
                record("R", "inspect.investigate", "parent-investigate"),
                record(CHILD_RUN, "inspect.plan", "child-plan"),
                record(CHILD_RUN, "publish", "child-publish"),
                record("R", "inspection", "not-inspect"),
            ];
            let mut records = early.to_vec();
            records.extend(
                (0..WATCH_STREAM_MAX_LINES + 5)
                    .map(|i| record("R", "publish", &format!("publish-{i}"))),
            );
            log_fixture(&records);
            for (row, expected) in [
                (
                    RowKey::Stage("inspect".into()),
                    vec![early[0].clone(), early[1].clone(), early[2].clone()],
                ),
                (RowKey::Stage("inspect.plan".into()), vec![early[1].clone()]),
                (RowKey::Child(CHILD_RUN.into()), early[3..5].to_vec()),
                (RowKey::Root, records.clone()),
            ] {
                let selection = selection(row);
                let (_, admitted) = selection.start(2010).unwrap();
                assert_eq!(admitted, expected, "{:?}", selection.row);
            }
            // Exact-run admission precedes the tail cap: child records cannot crowd out R's.
            let mut crowded = vec![early[1].clone()];
            crowded.extend((0..WATCH_STREAM_MAX_LINES).map(|_| early[3].clone()));
            log_fixture(&crowded);
            let selected = selection(RowKey::Stage("inspect.plan".into()));
            let (_, lines) = selected.start(2010).unwrap();
            assert_eq!(lines, vec![early[1].clone()]);
            // Stage names with correlation metacharacters are escaped, not parsed.
            let odd = serde_json::to_string(
                &LogRecord::decode(
                    &json!({"ts":1,"seq":1,
                        "corr_id":CorrId::new().with_run("R").with_stage("build:debug\\x").to_string(),
                        "event":{"type":"log_line","level":"info","line":"odd"}})
                    .to_string(),
                )
                .unwrap(),
            )
            .unwrap();
            log_fixture(&[odd.clone(), early[0].clone()]);
            let (_, lines) = selection(RowKey::Stage("build:debug\\x".into()))
                .start(2010)
                .unwrap();
            assert_eq!(lines, vec![odd]);

            // Independent runs isolate identical stage and invocation identities.
            let source = "R.branch-a";
            let invocation = |run: &str, stage: &str, attempt: &str, text: &str| {
                serde_json::to_string(
                    &LogRecord::decode(
                        &json!({"ts":1,"seq":1,
                            "corr_id":CorrId::new().with_run(run).with_stage(stage)
                                .with_stage_run_id(attempt).to_string(),
                            "event":{"type":"log_line","level":"info","line":text}})
                        .to_string(),
                    )
                    .unwrap(),
                )
                .unwrap()
            };
            let own = invocation(source, "build:debug\\x", "attempt", "branch-a-output");
            let source_dir = gremlins::config::state_root().join("R.branch-a-0001");
            fs::create_dir_all(&source_dir).unwrap();
            fs::write(source_dir.join("state.json"), r#"{"id":"R.branch-a"}"#).unwrap();
            let mut source_records = vec![own.clone()];
            source_records.extend(
                (0..WATCH_STREAM_MAX_LINES).map(|_| {
                    invocation("R.branch-b", "build:debug\\x", "attempt", "branch-b-output")
                }),
            );
            source_records.push(invocation(
                source,
                "build:debug\\x",
                "other",
                "other-attempt",
            ));
            source_records.push(invocation(source, "publish", "attempt", "other-stage"));
            fs::write(
                source_dir.join("log"),
                format!("{}\n", source_records.join("\n")),
            )
            .unwrap();
            let (_, lines) = Selection {
                run: source.into(),
                row: RowKey::Execution {
                    path: "build:debug\\x".into(),
                    stage_run_id: "attempt".into(),
                },
            }
            .start(2010)
            .unwrap();
            assert_eq!(lines, vec![own]);
        });
    }

    #[test]
    fn sandbox_task_selection_scopes_history_and_follow() {
        sandbox("sandbox_task_selection_scopes_history_and_follow", || {
            let execution = CorrId::new()
                .with_run("R")
                .with_stage("inspect:debug\\x")
                .with_stage_run_id("invocation:1\\x");
            let scope = execution.clone().with_task("review:code\\x");
            let record = |corr: CorrId, text: &str| {
                let value = json!({"ts":1,"seq":1,"corr_id":corr.to_string(),
                    "event":{"type":"log_line","level":"info","line":text}});
                serde_json::to_string(&LogRecord::decode(&value.to_string()).unwrap()).unwrap()
            };
            let matching = [
                execution.clone(),
                scope.clone(),
                scope.clone().with_task("review:code\\x.child"),
                scope.clone().with_task("review:code\\xy"),
                scope.clone().with_task("review:code\\x.child.grandchild"),
                scope.clone().with_task("review:code\\x.sibling"),
            ];
            let nonmatching = [
                scope
                    .clone()
                    .with_task("review:code\\x.child")
                    .with_stage_run_id("invocation:2\\x"),
                scope.clone().with_stage("other"),
                scope.clone().with_run(CHILD_RUN),
                CorrId::new().with_run("R").with_stage("inspect:debug\\x"),
            ];
            let history: Vec<_> = matching
                .iter()
                .enumerate()
                .map(|(i, corr)| record(corr.clone(), &format!("history-{i}")))
                .collect();
            let excluded: Vec<_> = nonmatching
                .iter()
                .enumerate()
                .map(|(i, corr)| record(corr.clone(), &format!("excluded-history-{i}")))
                .collect();
            let mut records = history.clone();
            records.extend(
                (0..WATCH_STREAM_MAX_LINES + 5).map(|i| excluded[i % excluded.len()].clone()),
            );
            let path = log_fixture(&records);
            let (mut execution_follow, execution_lines) = selection(RowKey::Execution {
                path: "inspect:debug\\x".into(),
                stage_run_id: "invocation:1\\x".into(),
            })
            .start(2010)
            .unwrap();
            assert_eq!(execution_lines, history);
            let selected = selection(RowKey::Task {
                path: "inspect:debug\\x".into(),
                stage_run_id: "invocation:1\\x".into(),
                task: "review:code\\x".into(),
            });
            let (mut follow, lines) = selected.start(2010).unwrap();
            let parent_history = [history[1..3].to_vec(), history[4..].to_vec()].concat();
            assert_eq!(lines, parent_history);

            let mut tree = StageTree::new("R".into());
            tree.load(
                &gremlins::definition::r#static::StaticDefinition::deserialize_owned(
                    &serde_json::to_vec(&json!({
                        "name": "tasks",
                        "default_model": "openai/true",
                        "stages": [{"name": "inspect:debug\\x", "type": "agent",
                            "prompt": ["inspect"]}]
                    }))
                    .unwrap(),
                )
                .unwrap(),
            );
            for line in &history {
                tree.observe_record(&LogRecord::decode(line).unwrap());
            }
            let child = RowKey::Task {
                path: "inspect:debug\\x".into(),
                stage_run_id: "invocation:1\\x".into(),
                task: "review:code\\x.child".into(),
            };
            assert!(tree.rows.iter().any(|row| row.key == child));
            tree.cursor = child.clone();
            let mut completed =
                LogRecord::decode(&record(scope.clone(), "parent-completed")).unwrap();
            completed.event = gremlins::events::EventKind::TaskFinished {
                outcome: gremlins::events::TaskOutcome::Succeeded,
            };
            tree.observe_record(&completed);
            assert_eq!(
                tree.rows
                    .iter()
                    .find(|row| row.key == selected.row)
                    .unwrap()
                    .status,
                crate::tui::stage_tree::Status::Done,
            );
            assert_eq!(tree.cursor, child);
            completed.corr_id = scope.clone().with_task("review:code\\x.child");
            tree.observe_record(&completed);
            assert_eq!(tree.cursor, child);
            tree.observe(&json!({
                "ts": 1, "seq": 1, "corr_id": execution.to_string(),
                "event": {"type": "stage_boundary", "stage": "inspect:debug\\x",
                    "stage_run_id": "invocation:1\\x", "stage_type": "agent",
                    "active": false}
            }));
            assert_eq!(tree.cursor, child);
            assert_eq!(tree.rows[tree.cursor_index()].key, child);
            assert_eq!(
                tree.rows[tree.cursor_index()].status,
                crate::tui::stage_tree::Status::Done,
            );
            let (mut child_follow, child_lines) =
                selection(tree.cursor.clone()).start(2010).unwrap();
            assert_eq!(child_lines, vec![history[2].clone(), history[4].clone()]);
            let mut writer = fs::OpenOptions::new().append(true).open(path).unwrap();
            let mut appended = Vec::new();
            for (i, (matching, nonmatching)) in
                matching.iter().zip(nonmatching.iter().cycle()).enumerate()
            {
                let line = record(matching.clone(), &format!("follow-{i}"));
                writeln!(writer, "{line}").unwrap();
                appended.push(line);
                let excluded = record(nonmatching.clone(), &format!("excluded-follow-{i}"));
                writeln!(writer, "{excluded}").unwrap();
            }
            assert_eq!(execution_follow.tick().lines, appended);
            assert!(execution_follow.tick().lines.is_empty());
            let parent_appended = [appended[1..3].to_vec(), appended[4..].to_vec()].concat();
            assert_eq!(follow.tick().lines, parent_appended);
            assert!(follow.tick().lines.is_empty());
            assert_eq!(
                child_follow.tick().lines,
                vec![appended[2].clone(), appended[4].clone()],
            );
            assert!(child_follow.tick().lines.is_empty());
        });
    }

    fn hidden_records(corr: &CorrId) -> Vec<String> {
        let usage = json!({
            "request_id":"request", "request_kind":"", "provider":"test",
            "model":"test", "agent_id":"agent", "reported":true,
            "completed":true, "raw":null, "usage":gremlins::events::UsageStats::default()
        });
        [
            json!({"type":"token_usage", "last_prompt_tokens":42}),
            json!({"type":"model_call_usage", "usage":usage}),
            json!({"type":"usage_committed", "revision":1,
                "usage":gremlins::usage::RunUsage::default()}),
        ]
        .into_iter()
        .map(|event| {
            let value = json!({"ts":1,"seq":1,"corr_id":corr.to_string(),"event":event});
            serde_json::to_string(&LogRecord::decode(&value.to_string()).unwrap()).unwrap()
        })
        .collect()
    }

    #[test]
    fn sandbox_accounting_admission_precedes_watch_retention_and_follow() {
        sandbox(
            "sandbox_accounting_admission_precedes_watch_retention_and_follow",
            || {
                for row in [
                    RowKey::Root,
                    RowKey::Child(CHILD_RUN.into()),
                    RowKey::Stage("inspect".into()),
                    RowKey::Execution {
                        path: "inspect".into(),
                        stage_run_id: "exec".into(),
                    },
                    RowKey::Task {
                        path: "inspect".into(),
                        stage_run_id: "exec".into(),
                        task: "review".into(),
                    },
                ] {
                    let run = if matches!(row, RowKey::Child(_)) {
                        CHILD_RUN
                    } else {
                        "R"
                    };
                    let corr = CorrId::new()
                        .with_run(run)
                        .with_stage("inspect")
                        .with_stage_run_id("exec")
                        .with_task("review");
                    let visible = |text: &str| {
                        let mut decoded = LogRecord::decode(&record(run, "inspect", text)).unwrap();
                        decoded.corr_id = corr.clone();
                        serde_json::to_string(&decoded).unwrap()
                    };
                    let initial = visible("retained-before-accounting");
                    let hidden = hidden_records(&corr);
                    let mut records = vec![initial.clone()];
                    records.extend(
                        (0..WATCH_STREAM_MAX_LINES + 5).map(|i| hidden[i % hidden.len()].clone()),
                    );
                    // Non-root selections must also continue rejecting visible out-of-scope records.
                    let excluded = record("R", "other", "excluded-marker");
                    if row != RowKey::Root {
                        records.push(excluded.clone());
                    }
                    let path = log_fixture(&records);
                    let selected = selection(row);
                    let (mut follow, lines) = selected.start(2010).unwrap();
                    assert_eq!(lines, vec![initial], "{:?}", selected.row);
                    let (app, mut live) = fixture();
                    for line in lines {
                        live.push_watch_line(line);
                    }
                    assert!(rendered(&app, &mut live).contains("retained-before-accounting"));
                    let mut writer = fs::OpenOptions::new().append(true).open(path).unwrap();
                    for line in &hidden {
                        writeln!(writer, "{line}").unwrap();
                    }
                    let tick = follow.tick();
                    assert!(tick.lines.is_empty());
                    assert!(tick.end.is_none());
                    let appended = visible("visible-after-hidden-tick");
                    writeln!(writer, "{appended}").unwrap();
                    if selected.row != RowKey::Root {
                        writeln!(writer, "{excluded}").unwrap();
                    }
                    let lines = follow.tick().lines;
                    assert_eq!(lines, vec![appended]);
                    for line in lines {
                        live.push_watch_line(line);
                    }
                    let output = rendered(&app, &mut live);
                    assert_eq!(output.matches("visible-after-hidden-tick").count(), 1);
                    for kind in ["token_usage", "model_call_usage", "usage_committed"] {
                        assert!(!output.contains(kind), "{output}");
                    }
                    assert!(follow.tick().lines.is_empty());
                }
            },
        );
    }

    fn start_watch(live: &mut TestArea, height: usize) -> WatchLog {
        let selected = selection(RowKey::Stage("inspect".into()));
        let cancelled = Arc::new(AtomicBool::new(false));
        let result = selected.start_cancellable(height, cancelled.clone());
        let mut watch = WatchLog {
            selection: Some(selected),
            previewing: false,
            generation: 1,
            follow: None,
            body_height: height,
            cancelled,
            pending: false,
            sender: None,
        };
        watch.apply(
            ResultEvent {
                generation: 1,
                result,
            },
            live,
        );
        assert!(watch.is_active());
        watch
    }

    fn assert_rows(live: &mut TestArea, rows: &[&str]) {
        let (app, mut expected) = fixture();
        if !rows.is_empty() {
            expected.push_watch_line(chunk(&rows.join("\n")));
        }
        assert_eq!(rendered(&app, live), rendered(&app, &mut expected));
    }

    fn chunk(text: &str) -> String {
        json!({"ts":1,"seq":1,"corr_id":"r:R:s:inspect",
            "event":{"type":"stream_chunk","text":text}})
        .to_string()
    }

    #[test]
    fn sandbox_done_fallback_waits_for_older_stream_state() {
        sandbox("sandbox_done_fallback_waits_for_older_stream_state", || {
            let done = json!({"ts":1,"seq":1,"corr_id":"r:R:s:inspect",
                "event":{"type":"done","text":"actual\nstreamed\noutput\n","summary":""}})
            .to_string();
            assert!(!enough_watch_rows(std::slice::from_ref(&done), 2));
            let wrong = record("R", "publish", &"padding".repeat(3000));
            log_fixture(&[chunk("actual\nstreamed\noutput\n"), wrong, done]);
            let (_, mut live) = fixture();
            let _watch = start_watch(&mut live, 3);
            assert_rows(&mut live, &["streamed", "output", "── done"]);
        });
    }

    #[test]
    fn sandbox_sparse_history_crosses_large_unrelated_gaps() {
        sandbox(
            "sandbox_sparse_history_crosses_large_unrelated_gaps",
            || {
                let task_record = |task: &str, text: &str| {
                    json!({"ts":1,"seq":1,
                        "corr_id": CorrId::new().with_run("R").with_stage("inspect")
                            .with_stage_run_id("execution").with_task(task).to_string(),
                        "event":{"type":"stream_chunk","text":text}})
                    .to_string()
                };
                let hidden = hidden_records(&CorrId::new().with_run("R").with_stage("inspect"));
                let wrong = task_record("B", &"wrong-scope\n".repeat(100));
                for filler in [hidden[0].clone(), wrong] {
                    let mut records = vec![task_record("A", "older-match\n")];
                    let count = (1024 * 1024 + 8192) / (filler.len() + 1) + 1;
                    records.extend(std::iter::repeat_n(filler.clone(), count));
                    records.push(task_record("A", "middle-match\n"));
                    records.extend(std::iter::repeat_n(filler, count));
                    records.push(task_record("B", &"x".repeat(2 * 1024 * 1024)));
                    let path = log_fixture(&records);
                    assert!(fs::metadata(&path).unwrap().len() > 1024 * 1024);
                    let (_, mut live) = fixture();
                    let selected = selection(RowKey::Task {
                        path: "inspect".into(),
                        stage_run_id: "execution".into(),
                        task: "A".into(),
                    });
                    let mut watch = WatchLog::default();
                    watch.selection = Some(selected.clone());
                    watch.body_height = 3;
                    watch.apply(
                        ResultEvent {
                            generation: 0,
                            result: selected.start(3),
                        },
                        &mut live,
                    );
                    assert_rows(&mut live, &["older-match", "middle-match"]);
                    let mut writer = fs::OpenOptions::new().append(true).open(path).unwrap();
                    writeln!(writer, "{}", task_record("A", "new-match")).unwrap();
                    watch.tick(&mut live);
                    assert_rows(&mut live, &["older-match", "middle-match", "new-match"]);
                    watch.tick(&mut live);
                    assert_rows(&mut live, &["older-match", "middle-match", "new-match"]);
                }
            },
        );
    }

    #[test]
    fn sandbox_session_preview_waits_for_registration() {
        sandbox("sandbox_session_preview_waits_for_registration", || {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let mut app = App::new();
                app.set_chat_run_id("R".into());
                app.show_runs();
                let mut live = LiveArea::with_backend(TestBackend::new(160, 45), 160, 45);
                live.show_runs();
                let (tx, mut rx) = mpsc::unbounded_channel();
                let mut watch = WatchLog::default();
                watch.reconcile(&app, &tx, &mut live);
                let painted = rendered(&app, &mut live);
                assert!(painted.contains("session chat"), "{painted}");
                assert!(!watch.is_active());
                assert!(rx.try_recv().is_err());

                log_fixture(&[chunk("registered-session-output")]);
                app.on_run_started("R".into(), "saved".into(), String::new());
                watch.reconcile(&app, &tx, &mut live);
                assert!(watch.is_active());
                let result = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
                watch.apply(result, &mut live);
                let painted = rendered(&app, &mut live);
                assert!(painted.contains("registered-session-output"), "{painted}");
            });
        });
    }

    #[test]
    fn sandbox_body_growth_reloads_unchanged_selection() {
        sandbox("sandbox_body_growth_reloads_unchanged_selection", || {
            let rows: Vec<_> = (0..100).map(|i| format!("row-{i:03}")).collect();
            log_fixture(&[chunk(&rows.join("\n"))]);
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let (app, _) = fixture();
                let mut live = LiveArea::with_backend(TestBackend::new(160, 15), 160, 15);
                live.show_runs();
                let (tx, mut rx) = mpsc::unbounded_channel();
                let mut watch = WatchLog::default();
                watch.reconcile(&app, &tx, &mut live);
                let first = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
                watch.apply(first, &mut live);
                let small_height = watch.body_height;
                let generation = watch.generation;
                assert!(small_height > 0);
                live = LiveArea::with_backend(TestBackend::new(160, 45), 160, 45);
                live.show_runs();
                watch.reconcile(&app, &tx, &mut live);
                assert!(watch.body_height > small_height);
                assert!(watch.generation > generation);
                let expanded_height = watch.body_height;
                let expanded = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
                watch.apply(expanded, &mut live);
                let painted = rendered(&app, &mut live);
                for row in &rows[rows.len() - expanded_height..] {
                    assert!(painted.contains(row), "missing {row}: {painted}");
                }
                let generation = watch.generation;
                watch.reconcile(&app, &tx, &mut live);
                live = LiveArea::with_backend(TestBackend::new(160, 15), 160, 15);
                live.show_runs();
                watch.reconcile(&app, &tx, &mut live);
                assert_eq!(watch.generation, generation);
                assert!(rx.try_recv().is_err());
            });
        });
    }

    #[test]
    fn sandbox_list_previews_highlighted_run_and_follow_scopes_to_cursor() {
        sandbox(
            "sandbox_list_previews_highlighted_run_and_follow_scopes_to_cursor",
            || {
                tokio::runtime::Runtime::new().unwrap().block_on(async {
                    let (mut app, mut live) = fixture();
                    let (tx, mut rx) = mpsc::unbounded_channel();
                    let mut watch = WatchLog::default();
                    // Persist discoverable attempts, just like log_fixture's R-0001.
                    for run in ["A", "B"] {
                        let dir = gremlins::config::state_root().join(format!("{run}-0001"));
                        fs::create_dir_all(&dir).unwrap();
                        fs::write(dir.join("state.json"), json!({"id": run}).to_string()).unwrap();
                        fs::write(
                            dir.join("log"),
                            format!(
                                "{}\n{}\n",
                                record(run, "inspect", &format!("{run}-inspect-preview")),
                                record(run, "publish", &format!("{run}-publish-preview"))
                            ),
                        )
                        .unwrap();
                        app.on_run_started(run.into(), "saved".into(), String::new());
                    }

                    // List preview follows the selected run, not the retained tree cursor.
                    app.watch_following = None;
                    app.watch_selection = Some("A".into());
                    watch.reconcile(&app, &tx, &mut live);
                    assert!(watch.is_active());
                    let first = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                        .await
                        .unwrap()
                        .unwrap();
                    watch.apply(first, &mut live);
                    let painted = rendered(&app, &mut live);
                    assert!(painted.contains("A-inspect-preview"), "{painted}");
                    assert!(painted.contains("A-publish-preview"), "{painted}");
                    assert!(!painted.contains("B-inspect-preview"), "{painted}");
                    app.watch_selection = Some("B".into());
                    watch.reconcile(&app, &tx, &mut live);
                    assert!(watch.is_active());
                    let second = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                        .await
                        .unwrap()
                        .unwrap();
                    watch.apply(second, &mut live);
                    let painted = rendered(&app, &mut live);
                    assert!(painted.contains("B-inspect-preview"), "{painted}");
                    assert!(painted.contains("B-publish-preview"), "{painted}");
                    assert!(!painted.contains("A-inspect-preview"), "{painted}");
                    assert!(!painted.contains("A-publish-preview"), "{painted}");

                    assert!(watch.is_active());
                    for following in [true, false] {
                        if following {
                            app.open_watch_follow("B".into());
                        } else {
                            app.watch_following = None;
                            app.watch_tree = None;
                        }
                        live.clear_watch_stream();
                        let cleared = rendered(&app, &mut live);
                        assert!(!cleared.contains("B-inspect-preview"), "{cleared}");
                        assert!(!cleared.contains("B-publish-preview"), "{cleared}");
                        watch.reconcile(&app, &tx, &mut live);
                        assert!(watch.is_active());
                        let result = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                            .await
                            .unwrap()
                            .unwrap();
                        watch.apply(result, &mut live);
                        assert!(watch.is_active());
                        let painted = rendered(&app, &mut live);
                        assert!(painted.contains("B-inspect-preview"), "{painted}");
                        assert!(painted.contains("B-publish-preview"), "{painted}");
                        assert!(!painted.contains("A-inspect-preview"), "{painted}");
                        assert!(!painted.contains("A-publish-preview"), "{painted}");
                    }

                    // A narrow list hides the preview.
                    live = LiveArea::with_backend(TestBackend::new(40, 45), 40, 45);
                    live.show_runs();
                    watch.reconcile(&app, &tx, &mut live);
                    assert!(!watch.is_active());

                    // Widen and follow B: its stage cursor overrides the root preview.
                    live = LiveArea::with_backend(TestBackend::new(160, 45), 160, 45);
                    live.show_runs();
                    app.open_watch_follow("B".into());
                    app.watch_tree.as_mut().unwrap().cursor = RowKey::Stage("inspect".into());
                    watch.reconcile(&app, &tx, &mut live);
                    assert!(watch.is_active());
                    let followed = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                        .await
                        .unwrap()
                        .unwrap();
                    watch.apply(followed, &mut live);
                    let painted = rendered(&app, &mut live);
                    assert!(painted.contains("B-inspect-preview"), "{painted}");
                    assert!(!painted.contains("B-publish-preview"), "{painted}");
                    assert!(!painted.contains("A-inspect-preview"), "{painted}");

                    // Closing follow restores B's root, not its retained stage cursor.
                    app.watch_following = None;
                    watch.reconcile(&app, &tx, &mut live);
                    assert!(watch.is_active());
                    let preview = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                        .await
                        .unwrap()
                        .unwrap();
                    watch.apply(preview, &mut live);
                    let painted = rendered(&app, &mut live);
                    assert!(painted.contains("B-inspect-preview"), "{painted}");
                    assert!(painted.contains("B-publish-preview"), "{painted}");
                    assert!(!painted.contains("A-inspect-preview"), "{painted}");
                    assert!(!painted.contains("A-publish-preview"), "{painted}");

                    // Neither an absent selection nor another screen starts a preview.
                    live = LiveArea::with_backend(TestBackend::new(160, 45), 160, 45);
                    live.show_runs();
                    app.watch_selection = None;
                    watch.reconcile(&app, &tx, &mut live);
                    assert!(!watch.is_active());
                    app.watch_selection = Some("A".into());
                    app.exit_screen();
                    watch.reconcile(&app, &tx, &mut live);
                    assert!(!watch.is_active());
                });
            },
        );
    }

    #[test]
    fn sandbox_small_body_seeds_exact_formatted_rows_chronologically() {
        sandbox(
            "sandbox_small_body_seeds_exact_formatted_rows_chronologically",
            || {
                log_fixture(&[
                    chunk("discarded\nfirst\nsec"),
                    chunk("ond"),
                    chunk("\nthird\nfourth\npar"),
                    chunk("tial"),
                ]);
                let (_, mut live) = fixture();
                let mut watch = start_watch(&mut live, 3);
                assert_rows(&mut live, &["third", "fourth", "partial"]);
                watch.tick(&mut live);
                assert_rows(&mut live, &["third", "fourth", "partial"]);
            },
        );
    }

    #[test]
    fn sandbox_oversized_unfinished_end_resumes_after_newline_once() {
        sandbox(
            "sandbox_oversized_unfinished_end_resumes_after_newline_once",
            || {
                let path = log_fixture(&[chunk("older\n")]);
                let oversized = chunk(&"x".repeat(1024 * 1024 + 8192));
                let mut writer = fs::OpenOptions::new().append(true).open(&path).unwrap();
                write!(writer, "{oversized}").unwrap();
                let (_, mut live) = fixture();
                let mut watch = start_watch(&mut live, 3);
                assert_rows(&mut live, &["older"]);
                watch.tick(&mut live);
                assert_rows(&mut live, &["older"]);
                writeln!(writer).unwrap();
                writeln!(writer, "{}", chunk("valid-after-newline")).unwrap();
                watch.tick(&mut live);
                assert_rows(&mut live, &["older", "valid-after-newline"]);
                watch.tick(&mut live);
                assert_rows(&mut live, &["older", "valid-after-newline"]);
            },
        );
    }

    #[test]
    fn sandbox_small_retained_partial_completes_once() {
        sandbox("sandbox_small_retained_partial_completes_once", || {
            let path = log_fixture(&[chunk("seed\n")]);
            let partial = chunk("completed-partial");
            let split = partial.len() / 2;
            let mut writer = fs::OpenOptions::new().append(true).open(path).unwrap();
            write!(writer, "{}", &partial[..split]).unwrap();
            let (_, mut live) = fixture();
            let mut watch = start_watch(&mut live, 3);
            assert_rows(&mut live, &["seed"]);
            watch.tick(&mut live);
            assert_rows(&mut live, &["seed"]);
            writeln!(writer, "{}", &partial[split..]).unwrap();
            watch.tick(&mut live);
            assert_rows(&mut live, &["seed", "completed-partial"]);
            watch.tick(&mut live);
            assert_rows(&mut live, &["seed", "completed-partial"]);
        });
    }

    #[test]
    fn sandbox_initially_missing_file_retries_on_worker_from_tick() {
        sandbox(
            "sandbox_initially_missing_file_retries_on_worker_from_tick",
            || {
                let path = log_fixture(&[]);
                fs::remove_file(&path).unwrap();
                let (_, mut live) = fixture();
                let mut watch = start_watch(&mut live, 2);
                assert_rows(&mut live, &[]);
                let wrong = record("R", "publish", &"wrong".repeat(1024));
                let mut records = vec![chunk("older-match\n")];
                records.extend(std::iter::repeat_n(wrong, 256));
                records.extend([chunk("discarded\none\ntw"), chunk("o\nthree")]);
                log_fixture(&records);
                assert!(fs::metadata(&path).unwrap().len() > 1024 * 1024);
                tokio::runtime::Runtime::new().unwrap().block_on(async {
                    let (tx, mut rx) = mpsc::unbounded_channel();
                    watch.sender = Some(tx);
                    let follow = watch.follow.as_mut().unwrap();
                    assert!(!follow.has_reader() && !follow.is_ended());
                    let (entered, opening) = std::sync::mpsc::channel();
                    let (release, wait) = std::sync::mpsc::channel();
                    follow.gate_retry_for_test(entered, wait);
                    // Exercise the initiating production tick, not launch directly.
                    watch.tick(&mut live);
                    opening.recv_timeout(Duration::from_secs(10)).unwrap();
                    assert!(watch.pending && watch.follow.is_none() && watch.is_active());
                    for _ in 0..10 {
                        watch.tick(&mut live);
                        watch.launch(|| panic!("duplicate retry"));
                    }
                    assert!(watch.pending && watch.is_active());
                    assert!(rx.try_recv().is_err());
                    assert_rows(&mut live, &[]);
                    release.send(()).unwrap();
                    let result = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                        .await
                        .unwrap()
                        .unwrap();
                    assert!(rx.try_recv().is_err());
                    watch.apply(result, &mut live);
                    assert!(!watch.pending);
                    assert!(watch.follow.as_ref().unwrap().has_reader());
                    assert_rows(&mut live, &["two", "three"]);
                    let mut writer = fs::OpenOptions::new().append(true).open(&path).unwrap();
                    writeln!(writer, "{}", chunk("\nappend-marker")).unwrap();
                    watch.tick(&mut live);
                    assert_rows(&mut live, &["two", "three", "append-marker"]);
                    watch.tick(&mut live);
                    assert_rows(&mut live, &["two", "three", "append-marker"]);
                    assert!(rx.try_recv().is_err());
                });
            },
        );
    }

    #[test]
    fn sandbox_open_error_stops_following_on_next_tick() {
        sandbox("sandbox_open_error_stops_following_on_next_tick", || {
            log_fixture(&[chunk("recovered-marker\n")]);
            let (_, mut live) = fixture();
            let mut watch = WatchLog::default();
            watch.selection = Some(selection(RowKey::Stage("inspect".into())));
            watch.body_height = 3;
            watch.pending = true;
            watch.apply(
                ResultEvent {
                    generation: watch.generation,
                    result: Err("transient open failure".into()),
                },
                &mut live,
            );
            assert!(!watch.pending && !watch.is_active());
            assert!(watch.follow.is_none());
            assert_rows(&mut live, &["error: transient open failure"]);
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let (tx, mut rx) = mpsc::unbounded_channel();
                watch.sender = Some(tx);
                for _ in 0..10 {
                    watch.tick(&mut live);
                    assert!(!watch.pending && !watch.is_active());
                    assert!(watch.follow.is_none());
                    assert_rows(&mut live, &["error: transient open failure"]);
                    assert!(rx.try_recv().is_err());
                }
            });
        });
    }

    #[test]
    fn sandbox_ended_missing_file_does_not_retry() {
        sandbox("sandbox_ended_missing_file_does_not_retry", || {
            let path = log_fixture(&[]);
            fs::remove_file(&path).unwrap();
            // Completion is represented by a marker, not a state.json status.
            gremlins::store_test_support::write_finished_marker(path.parent().unwrap()).unwrap();
            let (_, mut live) = fixture();
            let mut watch = start_watch(&mut live, 2);
            assert!(!watch.follow.as_ref().unwrap().has_reader());
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let (tx, mut rx) = mpsc::unbounded_channel();
                watch.sender = Some(tx);
                watch.tick(&mut live);
                let result = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
                let (follow, lines) = result.result.as_ref().unwrap();
                assert!(follow.is_ended() && !follow.has_reader());
                assert!(lines.is_empty());
                watch.apply(result, &mut live);
                assert!(!watch.pending && watch.follow.is_none() && !watch.is_active());
                for _ in 0..10 {
                    watch.tick(&mut live);
                    assert!(!watch.pending && !watch.is_active());
                }
                assert!(rx.try_recv().is_err());
                assert_rows(&mut live, &[]);
                assert!(!path.exists());
            });
        });
    }

    #[test]
    fn sandbox_tick_appends_once() {
        sandbox("sandbox_tick_appends_once", || {
            let path = log_fixture(&[record("R", "inspect.plan", "initial-marker")]);
            let selected = selection(RowKey::Stage("inspect".into()));
            let result = selected.start(45);
            let mut watch = WatchLog {
                selection: Some(selected),
                previewing: false,
                generation: 1,
                follow: None,
                body_height: 45,
                cancelled: Arc::new(AtomicBool::new(false)),
                pending: false,
                sender: None,
            };
            let (app, mut live) = fixture();
            watch.apply(
                ResultEvent {
                    generation: 1,
                    result,
                },
                &mut live,
            );
            let mut writer = fs::OpenOptions::new().append(true).open(path).unwrap();
            for line in [
                record("R", "inspect.plan", "append-marker"),
                record("R", "publish", "excluded-publish"),
                record(CHILD_RUN, "inspect.plan", "excluded-child"),
            ] {
                writeln!(writer, "{line}").unwrap();
            }
            watch.tick(&mut live);
            let once = rendered(&app, &mut live);
            assert!(
                once.contains("initial-marker") && once.contains("append-marker"),
                "{once}"
            );
            assert!(!once.contains("excluded-publish") && !once.contains("excluded-child"));
            assert_eq!(once.matches("append-marker").count(), 1);
            watch.tick(&mut live);
            assert_eq!(rendered(&app, &mut live), once);
        });
    }

    struct PausedScan {
        source: std::io::Cursor<Vec<u8>>,
        reads: Arc<std::sync::atomic::AtomicUsize>,
        started: std::sync::mpsc::Sender<u64>,
        release: std::sync::mpsc::Receiver<()>,
    }

    impl std::io::Read for PausedScan {
        fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.started.send(self.source.position()).unwrap();
            self.release.recv_timeout(Duration::from_secs(10)).unwrap();
            std::io::Read::read(&mut self.source, bytes)
        }
    }

    impl std::io::Seek for PausedScan {
        fn seek(&mut self, pos: std::io::SeekFrom) -> std::io::Result<u64> {
            std::io::Seek::seek(&mut self.source, pos)
        }
    }

    #[test]
    fn sandbox_controlled_scan_cancelled_on_supersede_and_close() {
        sandbox(
            "sandbox_controlled_scan_cancelled_on_supersede_and_close",
            || {
                tokio::runtime::Runtime::new().unwrap().block_on(async {
                    log_fixture(&[record("R", "publish", "new-selection-marker")]);
                    for close in [false, true] {
                        let (mut app, mut live) = fixture();
                        let (tx, mut rx) = mpsc::unbounded_channel();
                        let mut watch = WatchLog::default();
                        watch.selection = Some(selection(RowKey::Root));
                        watch.sender = Some(tx.clone());
                        let token = watch.cancelled.clone();
                        let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                        let (started, reading) = std::sync::mpsc::channel();
                        let (release, wait) = std::sync::mpsc::channel();
                        let history = format!(
                            "{}\n{}\n",
                            record("R", "inspect", "older-prefix"),
                            record("R", "publish", &"x".repeat(64 * 1024))
                        );
                        let end = history.len() as u64;
                        let source = PausedScan {
                            source: std::io::Cursor::new(history.into_bytes()),
                            reads: reads.clone(),
                            started,
                            release: wait,
                        };
                        watch.launch(move || {
                            let result = crate::daemon_client::LineFollower::watch_tail_for_test(
                                source,
                                || token.load(Ordering::Relaxed),
                                |records| {
                                    assert!(records
                                        .iter()
                                        .all(|line| !line.contains("older-prefix")));
                                    false
                                },
                            );
                            match result {
                                Err(error) => {
                                    assert_eq!(error.kind(), std::io::ErrorKind::Interrupted);
                                    Err(error.to_string())
                                }
                                Ok(_) => panic!("cancelled scan reached the older prefix"),
                            }
                        });
                        assert_eq!(
                            reading.recv_timeout(Duration::from_secs(10)).unwrap(),
                            end - 8192
                        );
                        assert!(watch.pending && watch.is_active());
                        for _ in 0..10 {
                            watch.tick(&mut live);
                        }
                        watch.launch(|| panic!("duplicate scan"));
                        let cancelled = watch.cancelled.clone();
                        if close {
                            app.watch_selection = None;
                            app.watch_following = None;
                            watch.reconcile(&app, &tx, &mut live);
                            // Keep the pane visible when checking late cancellation errors.
                            app.watch_following = Some("R".into());
                        } else {
                            app.watch_tree.as_mut().unwrap().cursor =
                                RowKey::Stage("publish".into());
                            watch.reconcile(&app, &tx, &mut live);
                            let fresh = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                                .await
                                .unwrap()
                                .unwrap();
                            watch.apply(fresh, &mut live);
                            assert!(rendered(&app, &mut live).contains("new-selection-marker"));
                        }
                        assert!(cancelled.load(Ordering::Relaxed));
                        let before = rendered(&app, &mut live);
                        release.send(()).unwrap();
                        let stale = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                            .await
                            .unwrap()
                            .unwrap();
                        assert!(stale.result.is_err());
                        assert_eq!(reads.load(Ordering::SeqCst), 1);
                        assert!(reading.try_recv().is_err());
                        watch.apply(stale, &mut live);
                        let after = rendered(&app, &mut live);
                        assert_eq!(after, before);
                        assert!(!after.contains("older-prefix") && !after.contains("error:"));
                        assert_eq!(watch.is_active(), !close);
                    }
                });
            },
        );
    }

    #[test]
    fn sandbox_pending_worker_cancellation_lifecycle() {
        sandbox("sandbox_pending_worker_cancellation_lifecycle", || {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let (app, mut live) = fixture();
                let (tx, mut rx) = mpsc::unbounded_channel();
                let mut watch = WatchLog::default();
                watch.sender = Some(tx.clone());
                watch.selection = Some(selection(RowKey::Root));
                let token = watch.cancelled.clone();
                let (release, wait) = std::sync::mpsc::channel();
                watch.launch(move || {
                    wait.recv().unwrap();
                    Err("cancelled worker result".into())
                });
                assert!(watch.pending && watch.is_active());
                // No tick may launch a duplicate while the worker owns the job.
                for _ in 0..10 {
                    watch.tick(&mut live);
                }
                watch.launch(|| panic!("duplicate job"));
                watch.apply(
                    ResultEvent {
                        generation: u64::MAX,
                        result: Err("stale".into()),
                    },
                    &mut live,
                );
                assert!(watch.pending);
                watch.restart(None, &tx, &mut live, &app);
                assert!(token.load(Ordering::Relaxed));
                assert!(!watch.pending && !watch.is_active());
                release.send(()).unwrap();
                let stale = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
                let before = rendered(&app, &mut live);
                watch.apply(stale, &mut live);
                assert_eq!(rendered(&app, &mut live), before);
                assert!(rx.try_recv().is_err());

                let token = watch.cancelled.clone();
                let (release, wait) = std::sync::mpsc::channel();
                watch.launch(move || {
                    wait.recv().unwrap();
                    Err("dropped worker result".into())
                });
                drop(watch);
                assert!(token.load(Ordering::Relaxed));
                release.send(()).unwrap();
                let _ = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
            });
        });
    }

    #[test]
    fn sandbox_stale_results_and_close_are_invalidated() {
        sandbox("sandbox_stale_results_and_close_are_invalidated", || {
            log_fixture(&[
                record("R", "inspect", "first-marker"),
                record("R", "publish", "second-marker"),
            ]);
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let (mut app, mut live) = fixture();
                let (tx, mut rx) = mpsc::unbounded_channel();
                let mut watch = WatchLog::default();
                app.watch_tree.as_mut().unwrap().cursor = RowKey::Stage("inspect".into());
                watch.reconcile(&app, &tx, &mut live);
                let first = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
                watch.reconcile(&app, &tx, &mut live);
                assert!(rx.try_recv().is_err());
                let superseded = watch.cancelled.clone();
                app.watch_tree.as_mut().unwrap().cursor = RowKey::Stage("publish".into());
                watch.reconcile(&app, &tx, &mut live);
                assert!(superseded.load(Ordering::Relaxed));
                assert!(!watch.cancelled.load(Ordering::Relaxed));
                assert!(watch.pending && watch.is_active());
                let second = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
                let second_generation = second.generation;
                watch.apply(second, &mut live);
                let painted = rendered(&app, &mut live);
                assert!(
                    painted.contains("second-marker") && !painted.contains("first-marker"),
                    "{painted}"
                );
                watch.apply(first, &mut live);
                assert_eq!(rendered(&app, &mut live), painted);
                assert!(watch.follow.is_some());
                let height = watch.body_height;
                // A layout change that does not grow the body does not reload.
                app.watch_follow_error = Some("layout change".into());
                watch.reconcile(&app, &tx, &mut live);
                assert_eq!(watch.body_height, height);
                assert_eq!(watch.generation, second_generation);
                // Replace an outstanding read, then deliver its successful stale result last.
                watch.reconnected(&app, &tx, &mut live);
                let stale = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
                log_fixture(&[record("R", "publish", "fresh-marker")]);
                // A reconnect of that same selection forces a fresh read.
                watch.reconnected(&app, &tx, &mut live);
                assert!(watch.generation > second_generation);
                assert!(watch.follow.is_none());
                let fresh = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
                watch.apply(
                    ResultEvent {
                        generation: second_generation,
                        result: Err("stale-reconnect-error".into()),
                    },
                    &mut live,
                );
                assert!(!rendered(&app, &mut live).contains("stale-reconnect-error"));
                watch.apply(fresh, &mut live);
                let refreshed = rendered(&app, &mut live);
                assert!(refreshed.contains("fresh-marker"));
                assert!(!refreshed.contains("second-marker"));
                watch.apply(stale, &mut live);
                assert_eq!(rendered(&app, &mut live), refreshed);
                let closed = watch.cancelled.clone();
                app.watch_selection = None;
                app.watch_following = None;
                watch.reconcile(&app, &tx, &mut live);
                assert!(closed.load(Ordering::Relaxed));
                assert!(watch.selection.is_none() && watch.follow.is_none());
                assert!(watch.generation > second_generation);
                // Keep the pane visible to detect any late result mutating its buffer.
                app.watch_following = Some("R".into());
                let closed = rendered(&app, &mut live);
                assert!(!closed.contains("fresh-marker"));
                watch.apply(
                    ResultEvent {
                        generation: second_generation,
                        result: selection(RowKey::Root).start(45),
                    },
                    &mut live,
                );
                watch.apply(
                    ResultEvent {
                        generation: watch.generation,
                        result: Err("closed-error".into()),
                    },
                    &mut live,
                );
                watch.tick(&mut live);
                assert!(watch.follow.is_none());
                assert_eq!(rendered(&app, &mut live), closed);
                assert!(!rendered(&app, &mut live).contains("fresh-marker"));
            });
        });
    }
}
