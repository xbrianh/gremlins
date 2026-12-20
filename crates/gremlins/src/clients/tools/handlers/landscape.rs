use std::path::{Path, PathBuf};

use async_trait::async_trait;

use crate::clients::conversation::Conversation;
use crate::clients::tools::registry::ToolHandler;
use crate::clients::tools::runtime::{AgentLoopRuntime, ToolOutcome, ToolResult};
use crate::clients::tools::util::{blocking_result, parse_args, req_str};
use crate::core::paths::{enforce, io_enforce, resolve};
use crate::landscape::{format_landscape_block_tool, format_outline_items, LandscapeExplorer};

pub(crate) struct LandscapeTool;

#[async_trait]
impl ToolHandler for LandscapeTool {
    fn title_detail(&self, args: &serde_json::Value) -> Option<String> {
        let path = args
            .get("file_path")
            .and_then(|v| v.as_str())
            .map(|s| format!("file_path={s:?}"));
        let depth = args
            .get("depth")
            .and_then(|v| v.as_u64())
            .map(|d| format!("depth={d}"));
        match (path, depth) {
            (Some(p), Some(d)) => Some(format!("{p}, {d}")),
            (Some(p), None) => Some(p),
            _ => None,
        }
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

    fn output_cap(&self) -> bool {
        true
    }

    async fn invoke(
        &self,
        _id: &str,
        ctx: &AgentLoopRuntime,
        _conv: &dyn Conversation,
        args_json: &str,
    ) -> ToolResult {
        // This registry handler only runs when no LandscapeContext served the
        // call. Provide the same directory/file outline behavior as the context
        // so Landscape keeps working even for a stage without that context.
        let cwd = ctx.command_context.cwd.clone();
        let roots = ctx.sandbox.roots().map(|r| r.to_vec());
        let args_json = args_json.to_string();
        let token_budget = ctx.max_landscape_tool_tokens;
        let out = blocking_result(move || {
            landscape_sync(cwd.as_deref(), roots.as_deref(), &args_json, token_budget)
        })
        .await;
        Ok(ToolOutcome::from(out))
    }
}

fn landscape_sync(
    cwd: Option<&Path>,
    roots: Option<&[PathBuf]>,
    args_json: &str,
    default_token_budget: Option<u64>,
) -> Result<String, String> {
    let args = parse_args(args_json)?;
    let file_path = req_str(&args, "file_path")?;
    let path = resolve(file_path, cwd);
    if let Some(roots) = roots {
        if let Some(err) = io_enforce(&path, roots) {
            return Err(err);
        }
    }

    let depth = args
        .get("depth")
        .map(|v| {
            v.as_u64()
                .map(|n| n as usize)
                .ok_or("Error: 'depth' must be a non-negative integer")
        })
        .transpose()?;
    let token_budget = args
        .get("token_budget")
        .filter(|v| !v.is_null())
        .map(|v| {
            v.as_u64()
                .map(|n| n as usize)
                .ok_or("Error: 'token_budget' must be a non-negative integer")
        })
        .transpose()?
        .or(default_token_budget.map(|n| n as usize));

    let meta = path.symlink_metadata().map_err(|e| format!("Error: {e}"))?;
    if meta.is_symlink() {
        return Err(format!(
            "Error: Landscape does not follow symlinks: {}",
            path.display()
        ));
    }

    if meta.is_dir() {
        let build = LandscapeExplorer
            .build_with_failures(&path, depth.unwrap_or(usize::MAX))
            .map_err(|e| format!("Error: {e}"))?;
        if build.outlines.is_empty() && build.failures.is_empty() {
            return Ok("(empty directory)".into());
        }
        match format_landscape_block_tool(&build, &path, token_budget) {
            Ok(block) => Ok(if block.block.is_empty() {
                "(empty directory)".into()
            } else {
                block.block
            }),
            Err(crate::landscape::LandscapeError::BudgetExceeded) => {
                Err("Error: budget exceeded".into())
            }
            Err(e) => Err(format!("Error: {e}")),
        }
    } else {
        match LandscapeExplorer.outline_file(&path, false) {
            Ok(items) => Ok(if items.is_empty() {
                path.display().to_string()
            } else {
                format_outline_items(&items)
            }),
            Err(crate::landscape::LandscapeError::Utf8(e)) => {
                Err(format!("Error: file is not valid UTF-8: {e}"))
            }
            Err(crate::landscape::LandscapeError::Read(e)) => Err(format!("Error: {e}")),
            Err(crate::landscape::LandscapeError::BudgetExceeded) => {
                Err("Error: budget exceeded".into())
            }
            Err(crate::landscape::LandscapeError::Tokenizer(e)) => {
                Err(format!("Error: tokenizer init failed: {e}"))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// No default and no explicit `token_budget` → unlimited (no cap error).
    #[test]
    fn token_budget_no_config_no_explicit_is_unlimited() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.rs"), "fn main() {}").unwrap();
        let result = landscape_sync(Some(dir.path()), None, r#"{"file_path":"."}"#, None).unwrap();
        assert!(!result.is_empty());
    }

    /// Caller supplies `token_budget` → it overrides the default.
    #[test]
    fn token_budget_explicit_overrides() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("a.rs"),
            "fn main() {}\nstruct S;\nimpl S {}",
        )
        .unwrap();
        let result = landscape_sync(
            Some(dir.path()),
            None,
            r#"{"file_path":".","token_budget":999999}"#,
            Some(0),
        )
        .unwrap();
        assert!(!result.is_empty());
    }

    /// Token budget of zero returns `Error: budget exceeded`.
    #[test]
    fn token_budget_zero_exceeds() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.rs"), "fn main() {}").unwrap();
        let result = landscape_sync(
            Some(dir.path()),
            None,
            r#"{"file_path":".","token_budget":0}"#,
            None,
        )
        .unwrap_err();
        assert!(result.contains("Error: budget exceeded"), "{result}");
    }

    /// With no explicit `token_budget`, the supplied default applies.
    /// A zero default caps everything, proving the fallback is consulted.
    #[test]
    fn token_budget_falls_back_to_config_default() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.rs"), "fn main() {}").unwrap();
        let result =
            landscape_sync(Some(dir.path()), None, r#"{"file_path":"."}"#, Some(0)).unwrap_err();
        assert!(result.contains("Error: budget exceeded"), "{result}");
    }
}
