use async_trait::async_trait;

use crate::events::EventKind;

use crate::clients::conversation::Conversation;
use crate::clients::tools::registry::ToolHandler;
use crate::clients::tools::runtime::{AgentLoopRuntime, ToolOutcome, ToolResult};
use crate::clients::tools::util::parse_args;

pub(crate) struct LoadSkillTool;

#[async_trait]
impl ToolHandler for LoadSkillTool {
    fn skills_gated(&self) -> bool {
        true
    }

    async fn invoke(
        &self,
        _id: &str,
        ctx: &AgentLoopRuntime,
        _conv: &dyn Conversation,
        args_json: &str,
    ) -> ToolResult {
        let result = async {
            let args = parse_args(args_json)?;
            load_skill_invoke(ctx, &args).await
        }
        .await;
        Ok(ToolOutcome::from(result))
    }
}

/// Invoke handler for the LoadSkill tool.
pub(crate) async fn load_skill_invoke(
    ctx: &AgentLoopRuntime,
    args: &serde_json::Value,
) -> Result<String, String> {
    let name = args
        .get("name")
        .and_then(|v| v.as_str())
        .ok_or("Error: missing 'name' for LoadSkill tool")?;

    let discovered = ctx
        .discovered_skills
        .as_ref()
        .ok_or("Error: LoadSkill is only available in chat sessions")?;
    // Look up the skill by name.
    let loaded = crate::skills::find_skill(discovered, name, true)
        .ok_or_else(|| format!("Error: skill {name:?} not found"))?;

    // Reject skills that disable model invocation. Discovery retains them
    // and `render_index` only hides them, so a model that learns the name
    // from a file or user message could otherwise load and activate an
    // operator-only skill. `user-invocable: false` is still allowed — the
    // model self-selects skills.
    if loaded.skill.disable_model_invocation {
        return Err(format!(
            "Error: skill {name:?} is not available for model invocation"
        ));
    }

    // Announce the activation on the bus. The supervisor subscribes and
    // folds the skill body into the next turn's system prompt. The actor
    // deduplicates by name, so repeated LoadSkill calls for the same skill
    // are idempotent (though the model receives a success acknowledgement
    // each time — there is no "already active" error in this design).
    //
    // Emit the canonical name from the resolved skill, not the raw
    // invocation argument, in case find_skill resolved an alias.
    ctx.route
        .emit_async(EventKind::SkillLoaded {
            name: loaded.skill.name.clone(),
        })
        .await;

    // Return a body-free acknowledgement. The skill body is injected as a
    // trusted system-prompt amendment at the next turn boundary, not written
    // into the transcript. Putting the body here would leak it into archived
    // records and cross-turn history, where later turns would replay it
    // alongside the trusted amendment (doubling the body in context).
    let n_files = loaded.files.len();
    let mut result = format!("Skill {name:?} loaded successfully.");
    if n_files > 0 {
        result.push_str(&format!(" {n_files} bundled file(s) available."));
    }
    result.push_str(&format!(
        "\n\n**Skill directory:** `{}`\n",
        loaded.skill.dir.display()
    ));
    Ok(result)
}
