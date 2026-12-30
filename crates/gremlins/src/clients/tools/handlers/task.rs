use crate::events::{DisplayEnd, ToolDisplay};
use crate::task_kind::TaskKind;
use async_trait::async_trait;

use crate::clients::conversation::Conversation;
use crate::clients::format::trunc;
use crate::clients::tools::registry::ToolHandler;
use crate::clients::tools::runtime::{AgentLoopRuntime, TaskLaunch, ToolOutcome, ToolResult};
use crate::clients::tools::util::{parse_args, preview_str};
use crate::clients::tools::Invocation;

/// The Task tool. Fans out to a child agent loop and returns the child's
/// prose output for the parent loop. Seeding happens here: `Fork` gets a copy
/// of the parent conversation, Scout/Implement get a fresh child prompt.
pub(crate) struct TaskTool;

#[async_trait]
impl ToolHandler for TaskTool {
    fn title_detail(&self, args: &serde_json::Value) -> Option<String> {
        let kind = args.get("kind")?.as_str()?;
        let prompt = args.get("prompt")?.as_str()?;
        let line = prompt
            .lines()
            .map(str::trim)
            .find(|line| !line.is_empty())?;
        Some(format!("{kind}: {}", trunc(line, 200)))
    }

    fn max_per_message(&self) -> Option<usize> {
        Some(crate::clients::tools::tool_specs::TASK_MAX_PER_TURN)
    }

    async fn invoke(
        &self,
        id: &str,
        ctx: &AgentLoopRuntime,
        invocation: &Invocation<'_>,
        args_json: &str,
    ) -> ToolResult {
        let args = match parse_args(args_json) {
            Ok(v) => v,
            Err(e) => return Ok(ToolOutcome::from(Err(e))),
        };

        let Some(f) = &ctx.task_fn else {
            return Ok(ToolOutcome::from(Err(
                "Error: Task not available for this backend".into(),
            )));
        };

        let kind_str = args.get("kind").and_then(|v| v.as_str()).unwrap_or("");
        let prompt = args.get("prompt").and_then(|v| v.as_str()).unwrap_or("");
        if prompt.is_empty() {
            return Ok(ToolOutcome::from(Err(
                "Error: Task prompt is required".into()
            )));
        }
        let Some(kind) = TaskKind::parse(kind_str) else {
            return Ok(ToolOutcome::from(Err(format!(
                "Error: unknown Task kind {kind_str:?}. Expected one of: {}",
                TaskKind::ALL
                    .iter()
                    .map(|k| k.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ))));
        };

        let model = match args.get("model") {
            None => None,
            Some(serde_json::Value::String(model)) => Some(model.clone()),
            Some(_) => {
                return Ok(ToolOutcome::from(Err(
                    "Error: Task model must be a string".into()
                )));
            }
        };
        if kind == TaskKind::Fork && model.is_some() {
            return Ok(ToolOutcome::from(Err(
                "Error: model is not available for Fork because a fork continues the parent's conversation"
                    .into(),
            )));
        }

        let background = match args.get("run_in_background") {
            None => false,
            Some(serde_json::Value::Bool(background)) => *background,
            Some(_) => {
                return Ok(ToolOutcome::from(Err(
                    "Error: Task run_in_background must be a boolean".into(),
                )));
            }
        };
        if background && ctx.task_jobs.is_none() {
            return Ok(ToolOutcome::from(Err(
                "Error: background Task not available in this runtime".into(),
            )));
        }

        // Seed the child conversation here so the task runner does not
        // need to clone again. Fork inherits parent history (via fork());
        // Scout/Implement get a fresh conversation (via spawn()).
        let conversation: Box<dyn Conversation> = if kind == TaskKind::Fork {
            let mut c = invocation.conversation().fork();
            c.set_next_prompt(prompt);
            c
        } else {
            invocation.conversation().spawn_child(prompt)
        };
        let launch = TaskLaunch {
            cancel: if background
                && ctx
                    .task_jobs
                    .as_ref()
                    .is_some_and(|jobs| jobs.is_borrowed())
            {
                crate::clients::cancel::CancelToken::new()
            } else {
                invocation.child_token()
            },
            kind,
            model,
            prompt: prompt.to_string(),
            raw_tool_call_id: id.to_string(),
            turn: ctx.turn,
        };
        if background {
            let job = crate::clients::tools::jobs::task::spec(launch, conversation, f.clone());
            let task_id = ctx
                .task_jobs
                .as_ref()
                .expect("checked task ownership")
                .table()
                .start(job, ctx.route.clone());
            return Ok(ToolOutcome {
                text: format!("[running in background]\ntask://{task_id}\n"),
                display: ToolDisplay::new(format!("task://{task_id}"), DisplayEnd::Start, None),
                status: crate::events::ToolStatus::Running,
                retained_content: None,
            });
        }
        let child_outcome = f(launch, conversation).await?;
        // Label the result so concurrent Task outputs can be told apart.
        let final_output = child_outcome.task_report(kind);
        log::info!(
            "task dispatch complete: kind={kind} prompt_len={p_len} prompt_preview={p_preview:?} output_len={o_len} output_preview={o_preview:?}",
            p_len = prompt.len(),
            p_preview = preview_str(prompt, 120),
            o_len = final_output.len(),
            o_preview = preview_str(&final_output, 300),
        );
        Ok(ToolOutcome {
            text: final_output,
            display: child_outcome.display,
            status: child_outcome.status,
            retained_content: None,
        })
    }
}
