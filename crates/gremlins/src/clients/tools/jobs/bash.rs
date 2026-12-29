use super::super::command_streams::CommandStreams;
use super::super::running_command::{Control, RunningCommand};
use super::{Finished, Job, JobSpec};
use crate::events::EventKind;
use futures::future::BoxFuture;
use futures::FutureExt;
use std::sync::{Arc, OnceLock};

#[cfg(test)]
mod tests;

struct Bash {
    control: Arc<Control>,
    pgid: Option<u32>,
    text: String,
    streams: CommandStreams,
    output_cap: u64,
    incomplete: OnceLock<String>,
}

pub(in crate::clients::tools) fn job(command: RunningCommand, output_cap: u64) -> JobSpec {
    command.control().detach();
    let id = command.stream_id().to_owned();
    let started = command.started();
    let kind = Arc::new(Bash {
        control: command.control().clone(),
        pgid: command.pgid(),
        text: command.command().to_owned(),
        streams: command.streams.clone(),
        output_cap,
        incomplete: OnceLock::new(),
    });
    let running = kind.clone();
    let run = async move {
        let pump = command.into_execution().await;
        let completion = pump.close().await;
        if let Some(reason) = completion.incomplete {
            let _ = running.incomplete.set(reason);
        }
        let finished = Finished {
            status: completion
                .status
                .and_then(|s| s.code())
                .map_or_else(|| "killed".into(), |code| format!("exit {code}")),
            duration: completion.duration,
        };
        // Release the log/runtime and all execution resources before publication.
        drop(completion.streams);
        drop(completion.stream_id);
        finished
    }
    .boxed();
    JobSpec {
        id,
        started,
        kind,
        run,
    }
}

impl Job for Bash {
    fn label(&self, id: &str) -> String {
        format!("background command {id}")
    }

    fn request_stop(&self) -> bool {
        self.control.request_stop()
    }

    fn list_row(&self, id: &str, state: &str, duration: f64) -> serde_json::Value {
        serde_json::json!({
            "id": id, "command": self.text,
            "state": state, "duration_secs": duration,
        })
    }

    fn output(
        &self,
        id: &str,
        state: &str,
        finished: Option<&Finished>,
    ) -> BoxFuture<'static, Result<String, String>> {
        let id = id.to_owned();
        let streams = self.streams.clone();
        let cap = self.output_cap;
        let mut prefix = format!("[{state}; bash://{id}]\n");
        if let Some(reason) = finished.and_then(|_| self.incomplete.get()) {
            prefix.push_str(&format!("[output incomplete: {reason}]\n"));
        }
        super::super::util::blocking_result(move || {
            Ok(super::super::command_output::stored_result(
                &streams, &id, &prefix, None, cap,
            ))
        })
        .boxed()
    }

    fn running_notice(&self, id: &str, elapsed: f64) -> String {
        let pgid = self
            .pgid
            .map_or_else(|| "unknown".to_owned(), |id| id.to_string());
        format!(
            "[background running; command={:?}; bash://{id}; pgid={pgid}; elapsed={:.3}s]\n",
            self.text, elapsed,
        )
    }

    fn finished_notice(&self, id: &str, state: &str, finished: &Finished) -> String {
        let mut text = format!(
            "[background finished: {state}; command={:?}; bash://{id}; duration={:.3}s]\n",
            self.text,
            finished.duration.as_secs_f64(),
        );
        if let Some(reason) = self.incomplete.get() {
            text.push_str(&format!("[output incomplete: {reason}; bash://{id}]\n"));
        }
        text
    }

    fn started_event(&self, id: &str) -> Option<EventKind> {
        Some(EventKind::BackgroundStarted {
            id: id.to_owned(),
            command: self.text.clone(),
            pgid: self.pgid,
        })
    }

    fn exited_event(&self, id: &str, state: &str, duration: f64) -> Option<EventKind> {
        Some(EventKind::BackgroundExited {
            id: id.to_owned(),
            command: self.text.clone(),
            state: state.to_owned(),
            duration_secs: duration,
        })
    }
}
