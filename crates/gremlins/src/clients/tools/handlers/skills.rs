use async_trait::async_trait;

use crate::clients::conversation::{Conversation, RetainedContent};
use crate::clients::tools::registry::ToolHandler;
use crate::clients::tools::runtime::{AgentLoopRuntime, ToolOutcome, ToolResult};
use crate::clients::tools::util::parse_args;
use crate::clients::tools::Invocation;
use crate::events::ToolStatus;

pub(crate) struct LoadSkillTool;

#[async_trait]
impl ToolHandler for LoadSkillTool {
    async fn invoke(
        &self,
        _id: &str,
        ctx: &AgentLoopRuntime,
        invocation: &Invocation<'_>,
        args_json: &str,
    ) -> ToolResult {
        let result = async {
            let args = parse_args(args_json)?;
            load_skill_invoke(ctx, invocation.conversation(), &args).await
        }
        .await;
        Ok(result.unwrap_or_else(|error| ToolOutcome::from(Err(error))))
    }
}

pub(crate) async fn load_skill_invoke(
    ctx: &AgentLoopRuntime,
    conv: &dyn Conversation,
    args: &serde_json::Value,
) -> Result<ToolOutcome, String> {
    let name = args
        .get("name")
        .and_then(|v| v.as_str())
        .ok_or("Error: missing 'name' for LoadSkill tool")?;
    if args.get("recall").and_then(|value| value.as_bool()) == Some(true) {
        if args.get("arguments").is_some() {
            return Err("Error: LoadSkill recall does not accept arguments".into());
        }
        let item = conv
            .retained_by_key(name)
            .ok_or_else(|| format!("Error: no retained instructions for skill {name:?}"))?;
        return Ok(ToolOutcome {
            display: crate::events::ToolDisplay::from(item.text.as_str()),
            text: item.text.clone(),
            status: ToolStatus::Succeeded,
            retained_content: None,
        });
    }
    let loaded = crate::skills::find_skill(ctx.policy.session.catalog(), name, true)
        .ok_or_else(|| format!("Error: skill {name:?} not found"))?;
    if loaded.skill.disable_model_invocation {
        return Err(format!(
            "Error: skill {name:?} is not available for model invocation"
        ));
    }
    let arguments = args.get("arguments").and_then(|v| v.as_str()).unwrap_or("");
    let project_root = ctx
        .command_context
        .cwd
        .as_deref()
        .ok_or("Error: missing working directory for LoadSkill tool")?;
    let run_id = ctx
        .route
        .corr_id
        .run()
        .ok_or("Error: missing run ID for LoadSkill tool")?;
    let item = RetainedContent {
        key: loaded.skill.name.clone(),
        text: crate::clients::tools::skill_renderer::render_model_skill(
            ctx,
            loaded,
            arguments,
            project_root,
            run_id,
        )
        .await?,
    };
    let already_loaded = conv.contains_retained(&item);
    let text = if already_loaded {
        format!(
            "Skill {:?} is already loaded; its instructions still apply.",
            loaded.skill.name
        )
    } else {
        item.text.clone()
    };
    Ok(ToolOutcome {
        display: crate::events::ToolDisplay::from(text.as_str()),
        text,
        status: ToolStatus::Succeeded,
        retained_content: Some(item),
    })
}
