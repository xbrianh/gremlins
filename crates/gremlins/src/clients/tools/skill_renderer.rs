use std::path::Path;

use super::runtime::{AgentLoopRuntime, ToolOutcome};
use super::shell_command::{run_bound_shell_command, CommandResult, BASH_TIMEOUT_SECS};
use super::CommandContext;
use crate::events::ToolStatus;
use crate::skills::{command_allows_exit_one, LoadedSkill, SkillCommand};

/// Operator requests are directly cancellable by the admitting turn.
pub(crate) async fn render_skill(
    ctx: &CommandContext,
    loaded: &LoadedSkill,
    raw_arguments: &str,
    project_root: &Path,
    run_id: &str,
) -> Result<String, String> {
    crate::skills::render_loaded_skill(
        loaded,
        raw_arguments,
        project_root,
        run_id,
        |command| async move {
            let result = execute(ctx, &command).await;
            accepted(loaded, &command, result)
        },
    )
    .await
}

pub(super) async fn render_model_skill(
    ctx: &AgentLoopRuntime,
    loaded: &LoadedSkill,
    raw_arguments: &str,
    project_root: &Path,
    run_id: &str,
) -> Result<String, String> {
    crate::skills::render_loaded_skill(
        loaded,
        raw_arguments,
        project_root,
        run_id,
        |command| async move {
            // A roots sandbox cannot inspect expansion into a bound operand. Never
            // authorize a template then substitute an unchecked path after preflight.
            if !command.bindings.is_empty() && ctx.sandbox.roots().is_some() {
                return Err("Error: sandbox cannot validate bound skill command operands".into());
            }
            let args =
                serde_json::json!({"command": command.source, "bound_inputs": command.bindings})
                    .to_string();
            let (outcome, result) =
                super::dispatch::guarded_operation("Bash", ctx, &args, |_, _| async {
                    let result = execute(&ctx.command_context, &command).await;
                    let outcome = ToolOutcome {
                        text: result.text.clone(),
                        status: result.status,
                        retained_content: None,
                    };
                    Ok((outcome, result))
                })
                .await
                .map_err(|error| error.to_string())?;
            let mut result = result;
            result.text = outcome.text;
            accepted(loaded, &command, result)
        },
    )
    .await
}

async fn execute(ctx: &CommandContext, command: &SkillCommand) -> CommandResult {
    run_bound_shell_command(
        ctx,
        &command.source,
        None,
        BASH_TIMEOUT_SECS,
        false,
        &command.bindings,
    )
    .await
}

fn accepted(
    loaded: &LoadedSkill,
    command: &SkillCommand,
    result: CommandResult,
) -> Result<String, String> {
    if result.status == ToolStatus::Running
        || result.exit_code == Some(0)
        || (result.exit_code == Some(1) && command_allows_exit_one(&command.source))
    {
        Ok(result.text)
    } else {
        Err(format!(
            "Error: skill {:?} command {:?} failed:\n{}",
            loaded.skill.name, command.source, result.text
        ))
    }
}
