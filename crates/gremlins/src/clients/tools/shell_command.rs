use super::command_output::{cap_plain, stored_result, stored_result_and_display};
use super::running_command::{Completion, RunningCommand};
use super::CommandContext;
use crate::events::{DisplayEnd, EventRoute, ToolDisplay, ToolStatus};
use std::time::Duration;

pub(super) struct CommandResult {
    pub(super) text: String,
    pub(super) display: ToolDisplay,
    pub(super) status: ToolStatus,
    pub(super) exit_code: Option<i32>,
}

impl CommandResult {
    fn failed(text: String) -> Self {
        Self {
            display: ToolDisplay::new(&text, DisplayEnd::Start, None),
            text,
            status: ToolStatus::Failed,
            exit_code: None,
        }
    }
}

pub(super) async fn run_shell_command(
    ctx: &CommandContext,
    route: &EventRoute,
    command: &str,
    live: Option<super::runtime::LiveOutputTarget>,
    timeout: u64,
    explicit: bool,
) -> CommandResult {
    run_bound_shell_command(ctx, route, command, live, timeout, explicit, &[]).await
}

pub(super) async fn run_bound_shell_command(
    ctx: &CommandContext,
    route: &EventRoute,
    command: &str,
    live: Option<super::runtime::LiveOutputTarget>,
    timeout: u64,
    explicit: bool,
    bindings: &[(String, String)],
) -> CommandResult {
    if explicit && ctx.jobs.is_none() {
        return CommandResult::failed(cap_plain(
            "Error: background command table unavailable".to_owned(),
            ctx.max_tool_output_bytes,
        ));
    }
    let mut running = match RunningCommand::new(ctx, command, live, explicit, bindings).await {
        Ok(running) => running,
        Err(error) => {
            return CommandResult::failed(cap_plain(error, ctx.max_tool_output_bytes));
        }
    };
    if explicit {
        return handoff_command(ctx, route, running, false).await;
    }
    let pump = tokio::select! {
        biased;
        pump = running.execution() => Some(pump),
        _ = tokio::time::sleep(Duration::from_secs(timeout)) => None,
    };
    match pump {
        Some(pump) => completion_result(pump.close().await, ctx.max_tool_output_bytes).await,
        None if ctx.jobs.is_some() => handoff_command(ctx, route, running, true).await,
        None => {
            running.control().request_stop();
            let pump = running.into_execution().await;
            completion_result(pump.close().await, ctx.max_tool_output_bytes).await
        }
    }
}

async fn handoff_command(
    ctx: &CommandContext,
    route: &EventRoute,
    running: RunningCommand,
    expired: bool,
) -> CommandResult {
    let cap = ctx.max_tool_output_bytes;
    let label = if expired {
        "still running in background"
    } else {
        "running in background"
    };
    let mut prefix = format!(
        "[{label}]\nbash://{}\n[process group: {}]\n",
        running.stream_id(),
        running.pgid().unwrap_or(0)
    );
    let stream_id = running.stream_id().to_owned();
    let preview = expired.then(|| running.control().snapshot());
    ctx.jobs
        .as_ref()
        .expect("validated background table")
        .start(super::jobs::bash::job(running, cap), route.clone());
    let Some(preview) = preview else {
        return CommandResult {
            display: background_display(&stream_id),
            text: cap_plain(prefix, cap),
            status: ToolStatus::Running,
            exit_code: None,
        };
    };
    let snapshot = match preview.await {
        Ok(snapshot) => snapshot,
        Err(error) => {
            prefix.push_str(&format!("[output incomplete: {error}]\n"));
            return CommandResult {
                display: background_display(&stream_id),
                text: cap_plain(prefix, cap),
                status: ToolStatus::Running,
                exit_code: None,
            };
        }
    };
    if let Some(error) = snapshot.incomplete {
        prefix.push_str(&format!("[output incomplete: {error}]\n"));
    }
    let streams = ctx
        .command_streams
        .as_ref()
        .expect("validated store")
        .clone();
    let display = background_display(&stream_id);
    let text = super::util::blocking_result(move || {
        Ok(stored_result(
            &streams,
            &stream_id,
            &prefix,
            Some(snapshot.len),
            cap,
        ))
    })
    .await;
    match text {
        Ok(text) => CommandResult {
            display,
            text,
            status: ToolStatus::Running,
            exit_code: None,
        },
        Err(error) => CommandResult::failed(error),
    }
}

async fn completion_result(completion: Completion, cap: u64) -> CommandResult {
    let status = if completion.status.is_none() {
        ToolStatus::Failed
    } else if completion.timed_out {
        ToolStatus::TimedOut
    } else {
        match completion.status.and_then(|status| status.code()) {
            Some(0) => ToolStatus::Succeeded,
            _ => ToolStatus::Failed,
        }
    };
    let exit_code = if completion.timed_out {
        None
    } else {
        completion.status.and_then(|status| status.code())
    };
    let code = if completion.timed_out {
        None
    } else {
        completion.status.map(|s| s.code().unwrap_or(1))
    };
    let mut prefix = if completion.timed_out {
        "[timeout]\n".to_owned()
    } else {
        code.filter(|c| *c != 0)
            .map(|c| format!("[exit {c}]\n"))
            .unwrap_or_default()
    };
    let note = if completion.timed_out {
        Some("timeout".to_owned())
    } else if let Some(code) = code.filter(|c| *c != 0) {
        Some(format!("exit {code}"))
    } else if completion.incomplete.is_some() {
        Some("output incomplete".to_owned())
    } else {
        None
    };
    if let Some(error) = completion.incomplete {
        prefix.push_str(&format!("[output incomplete: {error}]\n"));
    }
    let text = tokio::task::spawn_blocking(move || {
        stored_result_and_display(
            &completion.streams,
            &completion.stream_id,
            &prefix,
            cap,
            note,
        )
    })
    .await;
    match text {
        Ok((text, display)) => CommandResult {
            text,
            display,
            status,
            exit_code,
        },
        Err(error) => CommandResult::failed(format!("Error: {error}")),
    }
}

fn background_display(stream_id: &str) -> ToolDisplay {
    ToolDisplay::new(format!("bash://{stream_id}"), DisplayEnd::Start, None)
}
