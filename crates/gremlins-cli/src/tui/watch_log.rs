//! The selected tree row owns a persisted log reader, independently of live status.
use crate::daemon_client::{Format, LogFollow};
use gremlins::log_record::LogRecord;
use tokio::sync::mpsc;

use super::{app::App, screen::LiveArea, stage_tree::RowKey, stream_pane::WATCH_STREAM_MAX_LINES};

#[derive(Clone, Debug, PartialEq, Eq)]
struct Selection {
    run: String,
    row: RowKey,
}

impl Selection {
    fn start(&self) -> Result<(LogFollow, Vec<String>), String> {
        let filter = match &self.row {
            RowKey::Root => None,
            RowKey::Stage(path) => Some(format!("s:{path}")),
            RowKey::Child(id) => Some(format!("r:{id}")),
        };
        // Exact-run admission must precede the tail cap, so stage rows read
        // unbounded and are capped afterwards.
        let tail = (!matches!(self.row, RowKey::Stage(_))).then_some(WATCH_STREAM_MAX_LINES);
        let (follow, mut lines) =
            LogFollow::start(&self.run, tail, Format::Json, filter.as_deref())?;
        lines.retain(|line| self.admits(line));
        let excess = lines.len().saturating_sub(WATCH_STREAM_MAX_LINES);
        lines.drain(..excess);
        Ok((follow, lines))
    }

    fn admits(&self, line: &str) -> bool {
        !matches!(self.row, RowKey::Stage(_))
            || LogRecord::decode(line)
                .is_ok_and(|record| record.corr_id.run() == Some(self.run.as_str()))
    }
}

pub(super) struct ResultEvent {
    generation: u64,
    result: Result<(LogFollow, Vec<String>), String>,
}

#[derive(Default)]
pub(super) struct WatchLog {
    selection: Option<Selection>,
    generation: u64,
    follow: Option<LogFollow>,
}

impl WatchLog {
    pub(super) fn reconcile(
        &mut self,
        app: &App,
        subscription: Option<u64>,
        sender: &mpsc::UnboundedSender<ResultEvent>,
    ) {
        let selection = subscription.and_then(|subscription| {
            let tree = app.watch_tree.as_ref()?;
            app.watch_following.as_ref()?;
            // The subscription only gates activity; a resubscribe keeps the pane.
            let _ = subscription;
            Some(Selection {
                run: tree.run_id.clone(),
                row: tree.cursor.clone(),
            })
        });
        if self.selection == selection {
            return;
        }
        self.generation += 1;
        self.follow = None;
        self.selection = selection.clone();
        if let Some(selection) = selection {
            let generation = self.generation;
            let sender = sender.clone();
            tokio::task::spawn_blocking(move || {
                let result = selection.start();
                let _ = sender.send(ResultEvent { generation, result });
            });
        }
    }

    pub(super) fn is_active(&self) -> bool {
        self.follow.is_some()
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
                self.follow = Some(follow);
                self.push(lines, live);
            }
            Err(error) => live.push_watch_line(format!("error: {error}")),
        }
    }

    fn push<B: ratatui::backend::Backend>(&self, lines: Vec<String>, live: &mut LiveArea<B>) {
        if let Some(selection) = &self.selection {
            for line in lines {
                if selection.admits(&line) {
                    live.push_watch_line(line);
                }
            }
        }
    }

    pub(super) fn tick<B: ratatui::backend::Backend>(&mut self, live: &mut LiveArea<B>) {
        if let Some(follow) = &mut self.follow {
            let tick = follow.tick();
            self.push(tick.lines, live);
            if let Some(crate::daemon_client::End::Error(error)) = tick.end {
                live.push_watch_line(format!("error: {error}"));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tui::{screen_app, stage_tree::StageTree};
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
                (
                    RowKey::Root,
                    records[records.len() - WATCH_STREAM_MAX_LINES..].to_vec(),
                ),
            ] {
                let selection = selection(row);
                let (_, lines) = selection.start().unwrap();
                let admitted: Vec<_> = lines
                    .into_iter()
                    .filter(|line| selection.admits(line))
                    .collect();
                assert_eq!(admitted, expected, "{:?}", selection.row);
            }
            // Exact-run admission precedes the tail cap: child records cannot crowd out R's.
            let mut crowded = vec![early[1].clone()];
            crowded.extend((0..WATCH_STREAM_MAX_LINES).map(|_| early[3].clone()));
            log_fixture(&crowded);
            let selected = selection(RowKey::Stage("inspect.plan".into()));
            let (_, lines) = selected.start().unwrap();
            assert_eq!(lines, vec![early[1].clone()]);
        });
    }

    #[test]
    fn sandbox_tick_appends_once() {
        sandbox("sandbox_tick_appends_once", || {
            let path = log_fixture(&[record("R", "inspect.plan", "initial-marker")]);
            let selected = selection(RowKey::Stage("inspect".into()));
            let result = selected.start();
            let mut watch = WatchLog {
                selection: Some(selected),
                generation: 1,
                follow: None,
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
                watch.reconcile(&app, Some(7), &tx);
                let first = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
                watch.reconcile(&app, Some(7), &tx);
                assert!(rx.try_recv().is_err());
                app.watch_tree.as_mut().unwrap().cursor = RowKey::Stage("publish".into());
                watch.reconcile(&app, Some(7), &tx);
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
                app.watch_following = None;
                watch.reconcile(&app, None, &tx);
                assert!(watch.selection.is_none() && watch.follow.is_none());
                assert!(watch.generation > second_generation);
                // Keep the pane visible to detect any late result mutating its buffer.
                app.watch_following = Some("R".into());
                let closed = rendered(&app, &mut live);
                assert_eq!(closed, painted);
                watch.apply(
                    ResultEvent {
                        generation: second_generation,
                        result: selection(RowKey::Root).start(),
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
            });
        });
    }
}
