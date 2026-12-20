use crate::clients::format::format_tool_call_parts;
use crate::clients::tools::command_output::{cap_plain, stored_result};
#[cfg(test)]
use crate::clients::tools::command_streams::CommandStreams;
use crate::clients::tools::registry::{push_u64_arg, str_detail, ToolHandler};
use crate::clients::tools::running_command::{Completion, RunningCommand};
use crate::clients::tools::runtime::{AgentLoopRuntime, ToolOutcome, ToolResult};
use crate::clients::tools::sandbox::bash_check;
use crate::clients::tools::util::{parse_args, req_str};
use crate::events::ToolStatus;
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
    ) -> ToolResult {
        Ok(bash_invoke(ctx, args_json, id).await)
    }
}
pub(crate) async fn bash_invoke(ctx: &AgentLoopRuntime, args_json: &str, id: &str) -> ToolOutcome {
    run_bash(ctx, args_json, id).await
}
async fn run_bash(ctx: &AgentLoopRuntime, args_json: &str, id: &str) -> ToolOutcome {
    let (mut running, timeout, explicit) = match start_bash(ctx, args_json, id).await {
        Ok(value) => value,
        Err(error) => {
            return ToolOutcome::from(Err(cap_plain(error, ctx.limits.max_tool_output_bytes)));
        }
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
        Some(pump) => completion_result(pump.close().await, ctx.limits.max_tool_output_bytes).await,
        None if ctx.background_commands.is_some() => handoff_command(ctx, running, true).await,
        None => {
            running.control().request_stop();
            let pump = running.into_execution().await;
            completion_result(pump.close().await, ctx.limits.max_tool_output_bytes).await
        }
    }
}
async fn handoff_command(
    ctx: &AgentLoopRuntime,
    running: RunningCommand,
    expired: bool,
) -> ToolOutcome {
    let cap = ctx.limits.max_tool_output_bytes;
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
        .start(running, cap);
    let Some(preview) = preview else {
        return ToolOutcome {
            text: cap_plain(prefix, cap),
            status: ToolStatus::Running,
            retained_content: None,
        };
    };
    let snapshot = match preview.await {
        Ok(snapshot) => snapshot,
        Err(error) => {
            prefix.push_str(&format!("[output incomplete: {error}]\n"));
            return ToolOutcome {
                text: cap_plain(prefix, cap),
                status: ToolStatus::Running,
                retained_content: None,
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
    let text = crate::clients::tools::util::blocking_result(move || {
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
        Ok(text) => ToolOutcome {
            text,
            status: ToolStatus::Running,
            retained_content: None,
        },
        Err(error) => ToolOutcome::from(Err(error)),
    }
}
async fn completion_result(completion: Completion, cap: u64) -> ToolOutcome {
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
    let text = crate::clients::tools::util::blocking_result(move || {
        Ok(stored_result(
            &completion.streams,
            &completion.stream_id,
            &prefix,
            None,
            cap,
        ))
    })
    .await;
    match text {
        Ok(text) => ToolOutcome {
            text,
            status,
            retained_content: None,
        },
        Err(error) => ToolOutcome::from(Err(error)),
    }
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
