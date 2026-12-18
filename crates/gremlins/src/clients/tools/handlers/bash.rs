use crate::clients::format::format_tool_call_parts;
use crate::clients::tools::command_streams::CommandStreams;
use crate::clients::tools::registry::{push_u64_arg, str_detail, ToolHandler};
use crate::clients::tools::running_command::{Completion, RunningCommand};
use crate::clients::tools::runtime::{AgentLoopRuntime, ToolOutcome};
use crate::clients::tools::sandbox::bash_check;
use crate::clients::tools::util::{
    parse_args, req_str, truncate_to_bytes as truncate_bytes, truncate_with_marker,
};
use async_trait::async_trait;
use std::time::Duration;
#[cfg(test)]
use tokio::sync::oneshot;
const BASH_TIMEOUT_SECS: u64 = 120;
pub(crate) struct BashTool;
#[cfg(test)]
#[path = "bash_running_tests.rs"]
mod running_tests;

#[async_trait]
impl ToolHandler for BashTool {
    fn title_detail(&self, args: &serde_json::Value) -> Option<String> {
        str_detail(args, "command")
    }

    fn secondary_args(&self, args: &serde_json::Value) -> Vec<String> {
        let mut out = Vec::new();
        push_u64_arg(&mut out, args, "timeout");
        out
    }

    fn sandbox_check(&self, ctx: &AgentLoopRuntime, args: &serde_json::Value) -> Option<String> {
        let roots = ctx.sandbox.roots()?;
        bash_check(
            roots,
            args.get("command").and_then(|v| v.as_str()).unwrap_or(""),
            ctx.cwd.as_deref(),
        )
    }

    fn output_cap(&self) -> bool {
        false
    }

    async fn invoke(
        &self,
        id: &str,
        ctx: &AgentLoopRuntime,
        _conv: &dyn crate::clients::conversation::Conversation,
        args_json: &str,
    ) -> ToolOutcome {
        let (text, exit_code) = bash_invoke(ctx, args_json, id).await;
        let mut outcome = ToolOutcome::text(text);
        if let Some(code) = exit_code {
            outcome = outcome.with_exit_code(code);
        }
        outcome
    }
}
// The shared helper reserves the entire budget. Avoid huge reservations when
// configuration explicitly disables the cap (represented here by usize::MAX).
fn truncate_to_bytes(text: &str, cap: usize) -> String {
    truncate_bytes(text, cap.min(text.len()))
}

fn cap_plain(text: String) -> String {
    let cap = crate::config::max_tool_output_bytes();
    if cap == 0 || text.len() as u64 <= cap {
        text
    } else {
        let marker = format!("\n[...truncated at {cap} bytes...]");
        truncate_with_marker(&text, cap as usize, &marker)
    }
}

/// Only requested store ranges are materialized, never the entire raw output.
fn stored_result(
    streams: &CommandStreams,
    stream_id: &str,
    prefix: &str,
    end: Option<u64>,
) -> String {
    match render_stored(streams, stream_id, prefix, end) {
        Ok(text) => text,
        Err(e) => cap_plain(format!(
            "{prefix}[output incomplete: {e}; bash://{stream_id}]"
        )),
    }
}

fn render_stored(
    streams: &CommandStreams,
    stream_id: &str,
    prefix: &str,
    end: Option<u64>,
) -> Result<String, crate::executor::state::contracts::StateError> {
    let len = match end {
        Some(end) => end,
        None => streams.read(stream_id, 0..0)?.len,
    };
    let configured = crate::config::max_tool_output_bytes();
    let cap = if configured == 0 {
        usize::MAX
    } else {
        configured as usize
    };
    let mut text = prefix.to_owned();
    let available = cap.saturating_sub(text.len());
    // UTF-8 replacement can expand invalid input, so cap decoded text too.
    if len <= available as u64 {
        let chunk = streams.read(stream_id, 0..len)?;
        let body = String::from_utf8_lossy(&chunk.bytes);
        if body.len() <= available {
            text.push_str(&body);
            return Ok(text);
        }
    }
    let hint = format!("[output: {len} bytes; bash://{stream_id}]\n");
    text.push_str(&hint);
    render_excerpt(streams, stream_id, len, cap, text)
}

fn render_excerpt(
    streams: &CommandStreams,
    stream_id: &str,
    len: u64,
    cap: usize,
    mut text: String,
) -> Result<String, crate::executor::state::contracts::StateError> {
    let remaining = cap.saturating_sub(text.len());
    let marker = "\n[...truncated...]\n";
    if remaining < marker.len() {
        return Ok(text);
    }
    let budget = remaining - marker.len();
    let head_budget = budget / 2;
    let tail_budget = budget - head_budget;
    let head = streams.read(stream_id, 0..(head_budget as u64).min(len))?;
    let tail = streams.read(stream_id, len.saturating_sub(tail_budget as u64)..len)?;
    text.push_str(&truncate_to_bytes(
        &String::from_utf8_lossy(&head.bytes),
        head_budget,
    ));
    text.push_str(marker);
    // Keep the actual end even when decoding a split UTF-8 sequence expands it.
    let tail = String::from_utf8_lossy(&tail.bytes);
    let mut start = tail.len().saturating_sub(tail_budget);
    while !tail.is_char_boundary(start) {
        start += 1;
    }
    text.push_str(&tail[start..]);
    Ok(text)
}
pub(crate) async fn bash_invoke(
    ctx: &AgentLoopRuntime,
    args_json: &str,
    id: &str,
) -> (String, Option<i32>) {
    run_bash(ctx, args_json, id).await
}
async fn run_bash(ctx: &AgentLoopRuntime, args_json: &str, id: &str) -> (String, Option<i32>) {
    let (mut running, timeout, explicit) = match start_bash(ctx, args_json, id).await {
        Ok(value) => value,
        Err(error) => return (cap_plain(error), None),
    };
    if explicit {
        return handoff_command(ctx, running, false).await;
    }
    let pump = tokio::select! {
        biased;
        pump = running.execution() => Some(pump),
        _ = tokio::time::sleep(Duration::from_secs(timeout)) => None,
    };
    match pump {
        Some(pump) => completion_result(pump.close().await).await,
        None if ctx.background_commands.is_some() => handoff_command(ctx, running, true).await,
        None => {
            running.control().request_stop();
            let pump = running.into_execution().await;
            completion_result(pump.close().await).await
        }
    }
}
async fn handoff_command(
    ctx: &AgentLoopRuntime,
    running: RunningCommand,
    expired: bool,
) -> (String, Option<i32>) {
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
    ctx.background_commands
        .as_ref()
        .expect("validated background table")
        .start(running);
    let Some(preview) = preview else {
        return (prefix, None);
    };
    let snapshot = match preview.await {
        Ok(snapshot) => snapshot,
        Err(error) => {
            prefix.push_str(&format!("[output incomplete: {error}]\n"));
            return (cap_plain(prefix), None);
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
    let text = crate::clients::tools::util::blocking_string(move || {
        stored_result(&streams, &stream_id, &prefix, Some(snapshot.len))
    })
    .await;
    (text, None)
}
async fn completion_result(completion: Completion) -> (String, Option<i32>) {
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
    if let Some(error) = completion.incomplete {
        prefix.push_str(&format!("[output incomplete: {error}]\n"));
    }
    let text = crate::clients::tools::util::blocking_string(move || {
        stored_result(&completion.streams, &completion.stream_id, &prefix, None)
    })
    .await;
    (text, code)
}
async fn start_bash(
    ctx: &AgentLoopRuntime,
    args_json: &str,
    id: &str,
) -> Result<(RunningCommand, u64, bool), String> {
    let args = parse_args(args_json)?;
    let command = req_str(&args, "command")?;
    let explicit = match args.get("run_in_background") {
        None => false,
        Some(value) => value
            .as_bool()
            .ok_or("Error: run_in_background must be a boolean")?,
    };
    if explicit && ctx.background_commands.is_none() {
        return Err("Error: background commands are only available in chat".into());
    }
    let call = format_tool_call_parts("Bash", &args);
    let timeout_secs = args
        .get("timeout")
        .and_then(|v| v.as_u64())
        .unwrap_or(BASH_TIMEOUT_SECS)
        .clamp(1, 3600);
    let running = RunningCommand::new(ctx, command, id, call, explicit).await?;
    Ok((running, timeout_secs, explicit))
}
