use super::running_command::{Control, RunningCommand};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
struct Finished {
    code: Option<i32>,
    duration: Duration,
    incomplete: Option<String>,
}
struct Entry {
    control: Option<Arc<Control>>,
    task: Option<tokio::task::JoinHandle<()>>,
    text: String,
    pgid: Option<u32>,
    started: Instant,
    completion: Option<Finished>,
    reported: bool,
}
#[derive(Clone, Default)]
pub(crate) struct BackgroundCommands {
    entries: Arc<Mutex<BTreeMap<String, Entry>>>,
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
impl BackgroundCommands {
    pub(super) fn start(&self, command: RunningCommand) {
        command.control().detach();
        let id = command.stream_id().to_owned();
        let entry = Entry {
            text: command.command().to_owned(),
            pgid: command.pgid(),
            started: command.started(),
            completion: None,
            reported: false,
            control: Some(command.control().clone()),
            task: None,
        };
        let weak = Arc::downgrade(&self.entries);
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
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
                    entry.task = None;
                    entry.completion = Some(finished);
                }
            }
        });
        entries.get_mut(&id).expect("registered command").task = Some(task);
    }
    pub(crate) async fn stop_all(&self) {
        let tasks: Vec<_> = {
            let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            for entry in entries.values() {
                if let Some(control) = &entry.control {
                    control.request_stop();
                }
            }
            entries
                .values_mut()
                .filter_map(|entry| entry.task.take())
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
                    let status =
                        code.map_or_else(|| "killed".to_owned(), |code| format!("exit {code}"));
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
