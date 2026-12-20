use std::path::{Path, PathBuf};

use async_trait::async_trait;

use crate::clients::tools::registry::{str_detail, ToolHandler};
use crate::clients::tools::runtime::{AgentLoopRuntime, ToolOutcome, ToolResult};
use crate::clients::tools::util::{blocking_result, parse_args, req_str};
use crate::core::paths::{enforce, io_enforce, resolve};

pub(crate) struct WriteTool;

#[async_trait]
impl ToolHandler for WriteTool {
    fn title_detail(&self, args: &serde_json::Value) -> Option<String> {
        str_detail(args, "file_path")
    }

    fn sandbox_check(&self, ctx: &AgentLoopRuntime, args: &serde_json::Value) -> Option<String> {
        let roots = ctx.sandbox.roots()?;
        enforce(
            roots,
            args.get("file_path")
                .and_then(|v| v.as_str())
                .unwrap_or("."),
            ctx.command_context.cwd.as_deref(),
        )
    }

    async fn invoke(
        &self,
        _id: &str,
        ctx: &AgentLoopRuntime,
        _conv: &dyn crate::clients::conversation::Conversation,
        args_json: &str,
    ) -> ToolResult {
        Ok(ToolOutcome::from(write_invoke(ctx, args_json).await))
    }
}

pub(crate) async fn write_invoke(
    ctx: &AgentLoopRuntime,
    args_json: &str,
) -> Result<String, String> {
    let cwd = ctx.command_context.cwd.clone();
    let roots = ctx.sandbox.roots().map(|r| r.to_vec());
    let args_json = args_json.to_string();
    blocking_result(move || write_sync(cwd.as_deref(), roots.as_deref(), &args_json)).await
}

fn write_sync(
    cwd: Option<&Path>,
    roots: Option<&[PathBuf]>,
    args_json: &str,
) -> Result<String, String> {
    let args = parse_args(args_json)?;
    let file_path = req_str(&args, "file_path")?;
    let content = req_str(&args, "content")?;
    let path = resolve(file_path, cwd);
    if let Some(roots) = roots {
        if let Some(err) = io_enforce(&path, roots) {
            return Err(err);
        }
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("Error: {e}"))?;
    }
    std::fs::write(&path, content).map_err(|e| format!("Error: {e}"))?;
    Ok("OK".into())
}
