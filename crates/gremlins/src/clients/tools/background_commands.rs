use super::running_command::{Control, RunningCommand};
use futures::future::{BoxFuture, Shared};
use futures::FutureExt;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
struct Finished {
    code: Option<i32>,
    duration: Duration,
    incomplete: Option<String>,
}
struct Entry {
    output_cap: u64,
    control: Option<Arc<Control>>,
    task: Option<Shared<BoxFuture<'static, Result<(), String>>>>,
    text: String,
    pgid: Option<u32>,
    started: Instant,
    completion: Option<Finished>,
    reported: bool,
    stopped: bool,
    streams: super::command_streams::CommandStreams,
    run_id: String,
}
#[derive(Clone)]
pub(crate) struct BackgroundCommands {
    entries: Arc<Mutex<BTreeMap<String, Entry>>>,
    run_id: String,
}
impl std::fmt::Debug for BackgroundCommands {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        f.debug_struct("BackgroundCommands")
            .field("ids", &entries.keys().collect::<Vec<_>>())
            .finish()
    }
}
pub(crate) struct NoticeReceipt {
    table: BackgroundCommands,
    ids: Vec<String>,
}
impl NoticeReceipt {
    pub(crate) fn restore(self) {
        self.table.restore_notices(&self.ids);
    }
}
fn state(entry: &Entry) -> String {
    match &entry.completion {
        None => "running".into(),
        Some(_) if entry.stopped => "stopped".into(),
        Some(done) => done
            .code
            .map_or_else(|| "killed".into(), |code| format!("exit {code}")),
    }
}

fn duration_secs(entry: &Entry) -> f64 {
    entry.completion.as_ref().map_or_else(
        || entry.started.elapsed().as_secs_f64(),
        |done| done.duration.as_secs_f64(),
    )
}

fn summary(id: &str, entry: &Entry) -> serde_json::Value {
    serde_json::json!({
        "id": id, "command": entry.text,
        "state": state(entry), "duration_secs": duration_secs(entry),
    })
}

fn emit(entry: &Entry, id: &str, started: bool) {
    let kind = if started {
        crate::events::EventKind::BackgroundStarted {
            id: id.to_owned(),
            command: entry.text.clone(),
            pgid: entry.pgid,
        }
    } else {
        crate::events::EventKind::BackgroundExited {
            id: id.to_owned(),
            command: entry.text.clone(),
            state: state(entry),
            duration_secs: duration_secs(entry),
        }
    };
    crate::events::emit_corr_event(&crate::events::CorrId::new().with_run(&entry.run_id), kind);
}

fn resolve(entries: &BTreeMap<String, Entry>, prefix: &str) -> Result<String, String> {
    if prefix.is_empty() {
        return Err("command ID is required".into());
    }
    if entries.contains_key(prefix) {
        return Ok(prefix.to_owned());
    }
    let matches: Vec<_> = entries.keys().filter(|id| id.starts_with(prefix)).collect();
    match matches.as_slice() {
        [] => Err(format!("unknown command: {prefix}")),
        [id] => Ok((*id).clone()),
        _ => Err(format!(
            "ambiguous command ID {prefix}: {}",
            matches.into_iter().cloned().collect::<Vec<_>>().join(", ")
        )),
    }
}

impl BackgroundCommands {
    pub(crate) fn for_run(run_id: &str) -> Self {
        Self {
            entries: Default::default(),
            run_id: run_id.to_owned(),
        }
    }

    pub(crate) fn list(&self) -> Vec<serde_json::Value> {
        let entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let mut rows: Vec<_> = entries.iter().collect();
        rows.sort_by(|(left_id, left), (right_id, right)| {
            left.completion
                .is_some()
                .cmp(&right.completion.is_some())
                .then_with(|| right.started.cmp(&left.started))
                .then_with(|| left_id.cmp(right_id))
        });
        rows.into_iter()
            .map(|(id, entry)| summary(id, entry))
            .collect()
    }

    pub(crate) async fn output(&self, prefix: &str) -> Result<String, String> {
        let (id, streams, prefix, cap) = {
            let entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            let id = resolve(&entries, prefix)?;
            let entry = &entries[&id];
            let mut header = format!("[{}; bash://{}]\n", state(entry), id);
            if let Some(reason) = entry
                .completion
                .as_ref()
                .and_then(|done| done.incomplete.as_ref())
            {
                header.push_str(&format!("[output incomplete: {reason}]\n"));
            }
            (id, entry.streams.clone(), header, entry.output_cap)
        };
        super::util::blocking_result(move || {
            Ok(super::command_output::stored_result(
                &streams, &id, &prefix, None, cap,
            ))
        })
        .await
    }

    pub(crate) async fn stop(&self, prefix: &str) -> Result<String, String> {
        let (id, task) = {
            let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            let id = resolve(&entries, prefix)?;
            let entry = entries.get_mut(&id).expect("resolved command");
            let control = entry
                .control
                .as_ref()
                .ok_or_else(|| format!("background command {id} has already finished"))?;
            if control.request_stop() {
                entry.stopped = true;
            }
            (id, entry.task.clone())
        };
        if let Some(task) = task {
            task.await
                .map_err(|error| format!("background command {id}: {error}"))?;
        }
        let entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        Ok(format!("background command {id}: {}", state(&entries[&id])))
    }

    pub(super) fn start(&self, command: RunningCommand, output_cap: u64) {
        command.control().detach();
        let id = command.stream_id().to_owned();
        let entry = Entry {
            output_cap,
            text: command.command().to_owned(),
            pgid: command.pgid(),
            started: command.started(),
            completion: None,
            reported: false,
            stopped: false,
            streams: command.streams.clone(),
            run_id: self.run_id.clone(),
            control: Some(command.control().clone()),
            task: None,
        };
        let weak = Arc::downgrade(&self.entries);
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        emit(&entry, &id, true);
        entries.insert(id.clone(), entry);
        let task_id = id.clone();
        let task = tokio::spawn(async move {
            let pump = command.into_execution().await;
            let completion = pump.close().await;
            let finished = Finished {
                code: completion.status.and_then(|s| s.code()),
                duration: completion.duration,
                incomplete: completion.incomplete,
            };
            // Release the log/runtime and all execution resources before publication.
            drop(completion.streams);
            drop(completion.stream_id);
            if let Some(entries) = weak.upgrade() {
                let mut entries = entries.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(entry) = entries.get_mut(&task_id) {
                    entry.control = None;
                    entry.completion = Some(finished);
                    emit(entry, &task_id, false);
                }
            }
        });
        // Keep the shared join waiter even after completion publication: callers
        // must wait for actual task termination, not just the completion record.
        let waiter = Self::task_waiter(task);
        entries.get_mut(&id).expect("registered command").task = Some(waiter);
    }

    fn task_waiter(
        task: tokio::task::JoinHandle<()>,
    ) -> Shared<BoxFuture<'static, Result<(), String>>> {
        task.map(|result| result.map_err(|error| error.to_string()))
            .boxed()
            .shared()
    }
    pub(crate) async fn stop_all(&self) {
        let tasks: Vec<_> = {
            let entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            for entry in entries.values() {
                if let Some(control) = &entry.control {
                    control.request_stop();
                }
            }
            entries
                .values()
                .filter_map(|entry| entry.task.clone())
                .collect()
        };
        for task in tasks {
            let _ = task.await;
        }
    }
    /// Finished IDs are a receipt: restore them if prompt delivery fails.
    pub(crate) fn notices(&self) -> (String, Option<NoticeReceipt>) {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let mut text = String::new();
        let mut finished = Vec::new();
        for (id, entry) in entries.iter_mut() {
            match &entry.completion {
                None => {
                    let pgid = entry
                        .pgid
                        .map_or_else(|| "unknown".to_owned(), |id| id.to_string());
                    text.push_str(&format!(
                        "[background running; command={:?}; bash://{id}; pgid={pgid}; elapsed={:.3}s]\n",
                        entry.text,
                        entry.started.elapsed().as_secs_f64(),
                    ));
                }
                Some(completion) if !entry.reported => {
                    let code = completion.code;
                    let status = if entry.stopped {
                        "stopped".to_owned()
                    } else {
                        code.map_or_else(|| "killed".to_owned(), |code| format!("exit {code}"))
                    };
                    text.push_str(&format!(
                        "[background finished: {status}; command={:?}; bash://{id}; duration={:.3}s]\n",
                        entry.text,
                        completion.duration.as_secs_f64(),
                    ));
                    if let Some(reason) = &completion.incomplete {
                        text.push_str(&format!("[output incomplete: {reason}; bash://{id}]\n"));
                    }
                    entry.reported = true;
                    finished.push(id.clone());
                }
                Some(_) => {}
            }
        }
        (
            text,
            (!finished.is_empty()).then(|| NoticeReceipt {
                table: self.clone(),
                ids: finished,
            }),
        )
    }

    fn restore_notices(&self, ids: &[String]) {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        for id in ids {
            if let Some(entry) = entries.get_mut(id) {
                entry.reported = false;
            }
        }
    }
}
