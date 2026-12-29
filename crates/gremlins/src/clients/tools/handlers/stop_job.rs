use async_trait::async_trait;

use crate::clients::tools::registry::{str_detail, ToolHandler};
use crate::clients::tools::runtime::{AgentLoopRuntime, ToolOutcome, ToolResult};
use crate::clients::tools::util::{parse_args, req_str};
use crate::clients::tools::Invocation;

pub(crate) struct StopJobTool;

#[async_trait]
impl ToolHandler for StopJobTool {
    fn title_detail(&self, args: &serde_json::Value) -> Option<String> {
        str_detail(args, "id")
    }

    async fn invoke(
        &self,
        _id: &str,
        ctx: &AgentLoopRuntime,
        _invocation: &Invocation<'_>,
        args_json: &str,
    ) -> ToolResult {
        let args = match parse_args(args_json) {
            Ok(args) => args,
            Err(message) => return Ok(ToolOutcome::from(Err(message))),
        };
        let id = match req_str(&args, "id") {
            Ok(id) => id,
            Err(message) => return Ok(ToolOutcome::from(Err(message))),
        };
        let Some(jobs) = &ctx.task_jobs else {
            return Ok(ToolOutcome::from(Err("Error: unknown tool StopJob".into())));
        };
        jobs.stop_and_report(id).await
    }
}
