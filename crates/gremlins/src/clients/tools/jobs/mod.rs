pub(super) mod bash;
pub(super) mod task;

use crate::clients::error::ClientError;

use crate::events::{emit_corr_event, CorrId, EventKind};
use futures::future::{BoxFuture, Shared};
use futures::FutureExt;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

struct Finished {
    status: String,
    duration: Duration,
}

trait Job: Send + Sync {
    fn label(&self, id: &str) -> String;
    fn request_stop(&self) -> bool;
    fn drop_running(&self, _task: &tokio::task::AbortHandle) {
        self.request_stop();
    }
    fn kind(&self) -> &'static str;
    fn description(&self) -> String;
    fn output(
        &self,
        id: &str,
        state: &str,
        finished: Option<&Finished>,
    ) -> BoxFuture<'static, Result<String, String>>;
    fn running_notice(&self, id: &str, elapsed: f64) -> String;
    fn finished_notice(&self, id: &str, state: &str, finished: &Finished) -> String;
    fn take_error(&self) -> Option<ClientError> {
        None
    }
}

pub(super) struct JobSpec {
    id: String,
    started: Instant,
    kind: Arc<dyn Job>,
    run: BoxFuture<'static, Finished>,
}

type Waiter = Shared<BoxFuture<'static, Result<(), String>>>;

struct Entry {
    kind: Arc<dyn Job>,
    task: Option<Waiter>,
    abort: Option<tokio::task::AbortHandle>,
    started: Instant,
    completion: Option<Finished>,
    reported: bool,
    stopped: bool,
}

impl Entry {
    fn state(&self) -> &str {
        match &self.completion {
            None => "running",
            Some(_) if self.stopped => "stopped",
            Some(done) => &done.status,
        }
    }

    fn duration_secs(&self) -> f64 {
        self.completion.as_ref().map_or_else(
            || self.started.elapsed().as_secs_f64(),
            |done| done.duration.as_secs_f64(),
        )
    }
}

#[derive(Default)]
struct Table {
    entries: Mutex<BTreeMap<String, Entry>>,
    changed: Notify,
}

impl Drop for Table {
    fn drop(&mut self) {
        let entries = self.entries.get_mut().unwrap_or_else(|e| e.into_inner());
        for entry in entries.values() {
            if entry.completion.is_none() {
                if let Some(task) = &entry.abort {
                    entry.kind.drop_running(task);
                }
            }
        }
    }
}

#[derive(Clone)]
pub(crate) struct JobTable {
    table: Arc<Table>,
    run_id: String,
}

impl std::fmt::Debug for JobTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let entries = self.table.entries.lock().unwrap_or_else(|e| e.into_inner());
        f.debug_struct("JobTable")
            .field("ids", &entries.keys().collect::<Vec<_>>())
            .finish()
    }
}

pub(crate) struct NoticeReceipt {
    table: JobTable,
    ids: Vec<String>,
}

impl NoticeReceipt {
    pub(crate) fn take_error(&self) -> Option<ClientError> {
        let entries = self
            .table
            .table
            .entries
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.ids
            .iter()
            .filter_map(|id| entries.get(id))
            .find_map(|entry| entry.kind.take_error())
    }

    pub(crate) fn restore(self) {
        self.table.restore_notices(&self.ids);
    }
}

fn resolve(entries: &BTreeMap<String, Entry>, prefix: &str) -> Result<String, String> {
    if prefix.is_empty() {
        return Err("job ID is required".into());
    }
    if entries.contains_key(prefix) {
        return Ok(prefix.to_owned());
    }
    let matches: Vec<_> = entries.keys().filter(|id| id.starts_with(prefix)).collect();
    match matches.as_slice() {
        [] => Err(format!("unknown job: {prefix}")),
        [id] => Ok((*id).clone()),
        _ => Err(format!(
            "ambiguous job ID {prefix}: {}",
            matches.into_iter().cloned().collect::<Vec<_>>().join(", ")
        )),
    }
}

impl JobTable {
    pub(crate) fn for_run(run_id: &str) -> Self {
        Self {
            table: Default::default(),
            run_id: run_id.to_owned(),
        }
    }

    pub(crate) fn has_running(&self) -> bool {
        let entries = self.table.entries.lock().unwrap_or_else(|e| e.into_inner());
        entries.values().any(|entry| entry.completion.is_none())
    }

    /// Running jobs and completed jobs whose notices have not been delivered.
    pub(crate) fn has_outstanding(&self) -> bool {
        let entries = self.table.entries.lock().unwrap_or_else(|e| e.into_inner());
        entries
            .values()
            .any(|entry| entry.completion.is_none() || !entry.reported)
    }

    pub(crate) fn list(&self) -> Vec<serde_json::Value> {
        let entries = self.table.entries.lock().unwrap_or_else(|e| e.into_inner());
        let mut rows: Vec<_> = entries.iter().collect();
        rows.sort_by(|(left_id, left), (right_id, right)| {
            left.completion
                .is_some()
                .cmp(&right.completion.is_some())
                .then_with(|| right.started.cmp(&left.started))
                .then_with(|| left_id.cmp(right_id))
        });
        rows.into_iter()
            .map(|(id, entry)| {
                serde_json::json!({
                    "id": id,
                    "kind": entry.kind.kind(),
                    "label": entry.kind.description(),
                    "state": entry.state(),
                    "duration_secs": entry.duration_secs(),
                })
            })
            .collect()
    }

    pub(crate) async fn output(&self, prefix: &str) -> Result<String, String> {
        let output = {
            let entries = self.table.entries.lock().unwrap_or_else(|e| e.into_inner());
            let id = resolve(&entries, prefix)?;
            let entry = &entries[&id];
            entry
                .kind
                .output(&id, entry.state(), entry.completion.as_ref())
        };
        output.await
    }

    pub(crate) async fn stop(&self, prefix: &str) -> Result<String, String> {
        let (id, label, task) = {
            let mut entries = self.table.entries.lock().unwrap_or_else(|e| e.into_inner());
            let id = resolve(&entries, prefix)?;
            let entry = entries.get_mut(&id).expect("resolved job");
            let label = entry.kind.label(&id);
            if entry.completion.is_some() {
                return Err(format!("{label} has already finished"));
            }
            if entry.kind.request_stop() {
                entry.stopped = true;
            }
            (id, label, entry.task.clone())
        };
        if let Some(task) = task {
            task.await.map_err(|error| format!("{label}: {error}"))?;
        }
        let entries = self.table.entries.lock().unwrap_or_else(|e| e.into_inner());
        Ok(format!("{label}: {}", entries[&id].state()))
    }

    pub(crate) async fn stop_and_report(
        &self,
        prefix: &str,
    ) -> Result<(String, NoticeReceipt), String> {
        let reference = prefix;
        let (scheme, prefix) = match reference.split_once("://") {
            Some((scheme @ ("bash" | "task"), prefix)) => (Some(scheme), prefix),
            _ => (None, reference),
        };
        let id = {
            let entries = self.table.entries.lock().unwrap_or_else(|e| e.into_inner());
            let id = resolve(&entries, prefix)?;
            if scheme.is_some_and(|scheme| scheme != entries[&id].kind.kind()) {
                return Err(format!("unknown job: {reference}"));
            }
            id
        };
        let result = self.stop(&id).await?;
        {
            let mut entries = self.table.entries.lock().unwrap_or_else(|e| e.into_inner());
            entries.get_mut(&id).expect("resolved job").reported = true;
        }
        Ok((
            result,
            NoticeReceipt {
                table: self.clone(),
                ids: vec![id],
            },
        ))
    }

    pub(super) fn start(&self, job: JobSpec) -> String {
        let JobSpec {
            id,
            started,
            kind,
            run,
        } = job;
        let weak = Arc::downgrade(&self.table);
        let run_id = self.run_id.clone();
        let mut entries = self.table.entries.lock().unwrap_or_else(|e| e.into_inner());
        emit_corr_event(
            &CorrId::new().with_run(&run_id),
            EventKind::JobStarted {
                id: id.clone(),
                kind: kind.kind().to_owned(),
                label: kind.description(),
            },
        );
        entries.insert(
            id.clone(),
            Entry {
                kind,
                started,
                task: None,
                abort: None,
                completion: None,
                reported: false,
                stopped: false,
            },
        );
        let task_id = id.clone();
        let task = tokio::spawn(async move {
            let finished = run.await;
            if let Some(table) = weak.upgrade() {
                let mut entries = table.entries.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(entry) = entries.get_mut(&task_id) {
                    entry.completion = Some(finished);
                    emit_corr_event(
                        &CorrId::new().with_run(&run_id),
                        EventKind::JobExited {
                            id: task_id.clone(),
                            kind: entry.kind.kind().to_owned(),
                            label: entry.kind.description(),
                            state: entry.state().to_owned(),
                            duration_secs: entry.duration_secs(),
                        },
                    );
                }
                table.changed.notify_waiters();
            }
        });
        entries.get_mut(&id).expect("registered job").abort = Some(task.abort_handle());
        // Joining must wait for task termination, not merely completion publication.
        let waiter = task
            .map(|result| result.map_err(|error| error.to_string()))
            .boxed()
            .shared();
        entries.get_mut(&id).expect("registered job").task = Some(waiter);
        id
    }

    pub(crate) async fn stop_all(&self) {
        let tasks: Vec<_> = {
            let entries = self.table.entries.lock().unwrap_or_else(|e| e.into_inner());
            for entry in entries.values() {
                if entry.completion.is_none() {
                    entry.kind.request_stop();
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

    /// Wait without consuming the notice; prompt delivery owns acknowledgement.
    pub(crate) async fn wait_for_report(&self) -> bool {
        loop {
            let changed = self.table.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let entries = self.table.entries.lock().unwrap_or_else(|e| e.into_inner());
                if entries
                    .values()
                    .any(|entry| entry.completion.is_some() && !entry.reported)
                {
                    return true;
                }
                if entries.values().all(|entry| entry.completion.is_some()) {
                    return false;
                }
            }
            changed.await;
        }
    }

    /// Finished IDs are a receipt: restore them if prompt delivery fails.
    pub(crate) fn notices(&self) -> (String, Option<NoticeReceipt>) {
        let mut entries = self.table.entries.lock().unwrap_or_else(|e| e.into_inner());
        let mut text = String::new();
        let mut finished = Vec::new();
        for (id, entry) in entries.iter_mut() {
            match &entry.completion {
                None => text.push_str(
                    &entry
                        .kind
                        .running_notice(id, entry.started.elapsed().as_secs_f64()),
                ),
                Some(completion) if !entry.reported => {
                    text.push_str(&entry.kind.finished_notice(id, entry.state(), completion));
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
        let mut entries = self.table.entries.lock().unwrap_or_else(|e| e.into_inner());
        for id in ids {
            if let Some(entry) = entries.get_mut(id) {
                entry.reported = false;
            }
        }
        self.table.changed.notify_waiters();
    }
}
