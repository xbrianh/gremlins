use super::{Finished, Job, JobSpec};
use crate::clients::cancel::CancelToken;
use crate::clients::conversation::Conversation;
use crate::clients::error::ClientError;
use crate::clients::tools::runtime::{TaskFn, TaskLaunch, ToolOutcome, ToolResult};
use crate::events::ToolStatus;
use crate::task_kind::TaskKind;
use futures::future::BoxFuture;
use futures::FutureExt;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;

#[cfg(test)]
mod tests;

struct Task {
    cancel: Arc<CancelToken>,
    kind: TaskKind,
    prompt: String,
    result: Mutex<Option<ToolResult>>,
    text: OnceLock<String>,
}

pub(in crate::clients::tools) fn spec(
    launch: TaskLaunch,
    conversation: Box<dyn Conversation>,
    runner: TaskFn,
) -> JobSpec {
    let started = Instant::now();
    let id = format!("task-{}", uuid::Uuid::new_v4().simple());
    let kind = Arc::new(Task {
        cancel: launch.cancel.clone(),
        kind: launch.kind,
        prompt: launch.prompt.clone(),
        result: Mutex::new(None),
        text: OnceLock::new(),
    });
    let running = kind.clone();
    let run = async move {
        let result = AssertUnwindSafe(async move { runner(launch, conversation).await })
            .catch_unwind()
            .await
            .unwrap_or_else(|_| Ok(ToolOutcome::from(Err("Task error: worker panicked".into()))));
        let status = match &result {
            _ if running.cancel.is_cancelled() => "stopped",
            Ok(outcome) if outcome.status == ToolStatus::Succeeded => "done",
            _ => "failed",
        };
        let text = match &result {
            Ok(outcome) => outcome.task_report(running.kind),
            Err(error) => format!("Task error: {error}"),
        };
        let _ = running.text.set(text);
        *running.result.lock().unwrap_or_else(|e| e.into_inner()) = Some(result);
        Finished {
            status: status.to_owned(),
            duration: started.elapsed(),
        }
    }
    .boxed();
    JobSpec {
        id,
        started,
        kind,
        run,
    }
}

impl Task {
    fn result_text(&self) -> String {
        self.text.get().cloned().unwrap_or_default()
    }
}

impl Job for Task {
    fn label(&self, id: &str) -> String {
        format!("background task {id}")
    }

    fn request_stop(&self) -> bool {
        if self.cancel.is_cancelled() {
            return false;
        }
        self.cancel.cancel();
        true
    }

    fn drop_running(&self, task: &tokio::task::AbortHandle) {
        self.cancel.cancel();
        task.abort();
    }

    fn list_row(&self, id: &str, state: &str, duration: f64) -> serde_json::Value {
        serde_json::json!({
            "id": id, "kind": self.kind.as_str(), "prompt": self.prompt,
            "state": state, "duration_secs": duration,
        })
    }

    fn output(
        &self,
        id: &str,
        state: &str,
        _finished: Option<&Finished>,
    ) -> BoxFuture<'static, Result<String, String>> {
        let text = format!("[{state}; task://{id}]\n{}", self.result_text());
        async move { Ok(text) }.boxed()
    }

    fn running_notice(&self, id: &str, elapsed: f64) -> String {
        let prompt: String = self.prompt.chars().take(80).collect();
        format!(
            "[background running; task={}; task://{id}; prompt={prompt:?}; elapsed={elapsed:.3}s]\n",
            self.kind
        )
    }

    fn finished_notice(&self, id: &str, state: &str, finished: &Finished) -> String {
        format!(
            "[background finished: {state}; task={}; task://{id}; duration={:.3}s]\n{}\n",
            self.kind,
            finished.duration.as_secs_f64(),
            self.result_text(),
        )
    }

    fn take_error(&self) -> Option<ClientError> {
        let mut result = self.result.lock().unwrap_or_else(|e| e.into_inner());
        if matches!(result.as_ref(), Some(Err(ClientError::HookFailed { .. }))) {
            match result.take() {
                Some(Err(error)) => Some(error),
                _ => unreachable!(),
            }
        } else {
            None
        }
    }
}
