use crate::clients::format::format_tool_call_parts;
use crate::clients::tools::command_output::cap_plain;
#[cfg(test)]
use crate::clients::tools::command_streams::CommandStreams;
use crate::clients::tools::registry::{push_u64_arg, str_detail, ToolHandler};
use crate::clients::tools::running_command::LiveOutputTarget;
use crate::clients::tools::runtime::{AgentLoopRuntime, ToolOutcome, ToolResult};
use crate::clients::tools::sandbox::bash_check;
use crate::clients::tools::shell_command::run_shell_command;
use crate::clients::tools::util::{parse_args, req_str};
#[cfg(test)]
use crate::events::ToolStatus;
use async_trait::async_trait;
#[cfg(test)]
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
            ctx.command_context.cwd.as_deref(),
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
    let parsed = (|| {
        let args = parse_args(args_json)?;
        let command = req_str(&args, "command")?.to_owned();
        let explicit = match args.get("run_in_background") {
            None => false,
            Some(value) => value
                .as_bool()
                .ok_or("Error: run_in_background must be a boolean")?,
        };
        if explicit && ctx.command_context.background_commands.is_none() {
            return Err("Error: background commands are only available in chat".to_owned());
        }
        let timeout = args
            .get("timeout")
            .and_then(|v| v.as_u64())
            .unwrap_or(BASH_TIMEOUT_SECS)
            .clamp(1, 3600);
        Ok((args, command, timeout, explicit))
    })();
    let (args, command, timeout, explicit) = match parsed {
        Ok(parsed) => parsed,
        Err(error) => {
            return ToolOutcome::from(Err(cap_plain(
                error,
                ctx.command_context.max_tool_output_bytes,
            )));
        }
    };
    let live = Some(LiveOutputTarget {
        route: ctx.route.clone(),
        id: format!("{}{}", ctx.id_prefix, id),
        call: format_tool_call_parts("Bash", &args),
    });
    let result = run_shell_command(&ctx.command_context, &command, live, timeout, explicit).await;
    ToolOutcome {
        text: result.text,
        status: result.status,
        retained_content: None,
    }
}
