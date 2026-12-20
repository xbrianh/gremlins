use std::path::Path;

use super::shell_command::{run_shell_command, BASH_TIMEOUT_SECS};
use super::CommandContext;
use crate::events::ToolStatus;
use crate::skills::{
    command_allows_exit_one, finish_loaded_skill, prepare_loaded_skill, LoadedSkill, SkillPiece,
};

pub(crate) async fn render_skill(
    ctx: &CommandContext,
    loaded: &LoadedSkill,
    raw_arguments: &str,
    project_root: &Path,
    run_id: &str,
) -> Result<String, String> {
    let pieces = prepare_loaded_skill(loaded, raw_arguments, project_root, run_id);
    let mut outputs = Vec::new();
    for piece in &pieces {
        let SkillPiece::Command(command) = piece else {
            continue;
        };
        let result = run_shell_command(ctx, command, None, BASH_TIMEOUT_SECS, false).await;
        let accepted = result.status == ToolStatus::Running
            || result.exit_code == Some(0)
            || (result.exit_code == Some(1) && command_allows_exit_one(command));
        if !accepted {
            return Err(format!(
                "Error: skill {:?} command {:?} failed:\n{}",
                loaded.skill.name, command, result.text
            ));
        }
        outputs.push(result.text);
    }
    Ok(finish_loaded_skill(loaded, &pieces, &outputs))
}
