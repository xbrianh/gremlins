use super::running_command::apply_env_to_command;
use super::runtime::{AgentLoopRuntime, ToolOutcome};
use crate::clients::error::ClientError;
use crate::config::{Hook, HookFailurePolicy};
use crate::core::hook_process::{run_process, CHECK_TIMEOUT};
use crate::events::{EventKind, LogLevel};
use std::path::Path;

pub(super) async fn run_hooks(
    ctx: &AgentLoopRuntime,
    name: &str,
    args_json: &str,
    outcome: Option<&ToolOutcome>,
) -> Result<Option<String>, ClientError> {
    if name == "Done" {
        return Ok(None);
    }
    let Some(tool_hooks) = ctx.tool_hooks.as_ref() else {
        return Ok(None);
    };
    let (event, hooks) = if outcome.is_some() {
        ("post-tool-use", &tool_hooks.settings.post_tool_use)
    } else {
        ("pre-tool-use", &tool_hooks.settings.pre_tool_use)
    };
    for hook in hooks {
        if hook.tool.as_deref().is_some_and(|tool| tool != name) {
            continue;
        }
        match run_hook(
            ctx,
            &tool_hooks.project_root,
            event,
            hook,
            name,
            args_json,
            outcome,
        )
        .await
        {
            Ok(Some(reason)) => return Ok(Some(reason)),
            Ok(None) => {}
            Err(error) => {
                hook_error(ctx, format!("{event} hook {:?}: {error}", hook.command)).await?;
            }
        }
    }
    Ok(None)
}

pub(crate) async fn run_stop_hooks(ctx: &AgentLoopRuntime) -> Result<Option<String>, ClientError> {
    let Some(tool_hooks) = ctx.tool_hooks.as_ref() else {
        return Ok(None);
    };
    let input = serde_json::json!({
        "hook_event_name": "stop",
        "cwd": ctx.command_context.cwd.clone().unwrap_or_else(crate::config::project_root),
        "run_id": ctx.route.corr_id.run().unwrap_or_default(),
        "stage": ctx.route.corr_id.stage().unwrap_or_default(),
    });
    for hook in &tool_hooks.settings.stop {
        match run_command(ctx, &tool_hooks.project_root, "stop", &hook.command, &input).await {
            Ok(Some(reason)) => return Ok(Some(reason)),
            Ok(None) => {}
            Err(error) => {
                hook_error(ctx, format!("stop hook {:?}: {error}", hook.command)).await?;
            }
        }
    }
    Ok(None)
}

async fn hook_error(ctx: &AgentLoopRuntime, message: String) -> Result<(), ClientError> {
    if ctx
        .tool_hooks
        .as_ref()
        .is_some_and(|hooks| hooks.failure_policy == HookFailurePolicy::Fail)
    {
        return Err(ClientError::HookFailed { message });
    }
    ctx.route
        .emit_async(EventKind::log_line(LogLevel::Warn, message))
        .await;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_hook(
    ctx: &AgentLoopRuntime,
    project_root: &Path,
    event: &str,
    hook: &Hook,
    name: &str,
    args_json: &str,
    outcome: Option<&ToolOutcome>,
) -> Result<Option<String>, String> {
    let cwd = ctx
        .command_context
        .cwd
        .clone()
        .unwrap_or_else(crate::config::project_root);
    let mut input = serde_json::json!({
        "hook_event_name": event,
        "cwd": cwd,
        "run_id": ctx.route.corr_id.run().unwrap_or_default(),
        "stage": ctx.route.corr_id.stage().unwrap_or_default(),
        "tool_name": name,
        "tool_input": serde_json::from_str::<serde_json::Value>(args_json).map_err(|e| e.to_string())?,
    });
    if let Some(outcome) = outcome {
        input["tool_output"] = serde_json::json!(outcome.text);
        input["status"] = serde_json::json!(outcome.status);
    }
    run_command(ctx, project_root, event, &hook.command, &input).await
}

async fn run_command(
    ctx: &AgentLoopRuntime,
    project_root: &Path,
    event: &str,
    command: &str,
    input: &serde_json::Value,
) -> Result<Option<String>, String> {
    let cwd = ctx
        .command_context
        .cwd
        .clone()
        .unwrap_or_else(crate::config::project_root);
    let mut cmd = tokio::process::Command::new("sh");
    cmd.arg("-c").arg(command);
    apply_env_to_command(&mut cmd, &ctx.command_context);
    cmd.env("GREMLINS_PROJECT_ROOT", project_root);
    let output = run_process(
        cmd,
        &cwd,
        std::future::pending::<()>(),
        event,
        CHECK_TIMEOUT,
        &serde_json::to_vec(input).map_err(|e| e.to_string())?,
    )
    .await?;
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
    match output.status.code() {
        Some(0) => Ok(None),
        Some(2) => Ok(Some(if stderr.is_empty() {
            format!(
                "{event} hook {command:?} blocked {}",
                if event == "stop" {
                    "the turn from ending"
                } else {
                    "the tool call"
                }
            )
        } else {
            stderr
        })),
        Some(code) => Err(format!("exited {code}: {stderr}")),
        None => Err(format!("was killed by a signal: {stderr}")),
    }
}
