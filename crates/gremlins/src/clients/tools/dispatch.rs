use super::defaults::global_registry;
use super::runtime::{AgentLoopRuntime, ToolOutcome, ToolResult};
use super::sandbox::check_tool;
use super::schema::validate_tool_args;
use super::tool_specs::always_available;
use super::util::{parse_args, truncate_with_marker};
use crate::clients::conversation::Conversation;
use crate::clients::tools::util::req_str;
use crate::core::paths::resolve;
use crate::events::ToolStatus;

/// Dispatch a single tool call. `conv` is the parent conversation;
/// fan-out handlers (`Task`) use it to seed a child loop.
pub(crate) async fn invoke_with_conversation(
    id: &str,
    name: &str,
    ctx: &AgentLoopRuntime,
    args_json: &str,
    conv: &dyn Conversation,
) -> ToolResult {
    let (handler, repaired_json) = match preflight(name, ctx, args_json) {
        Ok(prepared) => prepared,
        Err(text) => {
            return Ok(ToolOutcome {
                text,
                status: ToolStatus::Rejected,
                retained_content: None,
            })
        }
    };
    let args_json = repaired_json.as_deref().unwrap_or(args_json);

    if let Some(text) = super::hooks::run_hooks(ctx, name, args_json, None).await? {
        return Ok(ToolOutcome {
            text,
            status: ToolStatus::Rejected,
            retained_content: None,
        });
    }

    // Short-circuit Landscape when PathContext has a pre-resolved outline
    // for the requested file path. This runs after chat-only gating,
    // argument parsing/validation, and sandbox checks so malformed or
    // out-of-sandbox calls still fail normally; only a call that would
    // otherwise be dispatched is served from the cache (skipping the I/O of
    // `outline_file`).
    let cached = (!ctx.path_context.is_empty() && name == "Landscape")
        .then(|| path_context_serve(ctx, args_json))
        .flatten();
    let mut outcome = match cached {
        Some(outcome) => outcome,
        None => {
            let mut outcome = handler.invoke(id, ctx, conv, args_json).await?;
            outcome.text = cap_output(
                name,
                outcome.text,
                ctx.command_context.max_tool_output_bytes,
            );
            outcome
        }
    };
    if let Some(reason) = super::hooks::run_hooks(ctx, name, args_json, Some(&outcome)).await? {
        outcome.text.push_str("\n\n");
        outcome.text.push_str(&reason);
    }
    Ok(outcome)
}

fn preflight(
    name: &str,
    ctx: &AgentLoopRuntime,
    args_json: &str,
) -> Result<(&'static dyn super::registry::ToolHandler, Option<String>), String> {
    let unknown = || format!("Error: unknown tool {name}");
    let handler = global_registry().handlers.get(name);
    let is_chat_turn = ctx.is_chat_turn;
    let chat_only = handler.is_some_and(|handler| handler.chat_only());
    if chat_only && !is_chat_turn {
        return Err(unknown());
    }
    if let Some(allowed) = &ctx.allowed_tools {
        let chat_bypass = chat_only && is_chat_turn;
        if !always_available(name) && !chat_bypass && !allowed.iter().any(|n| n == name) {
            return Err(unknown());
        }
    }
    let mut args = parse_args(args_json).map_err(|_| "Error: invalid arguments".to_string())?;
    let repaired_json = handler
        .map(|handler| handler.repair_args(&mut args))
        .transpose()?
        .unwrap_or(false)
        .then(|| args.to_string());
    if let Some(err) = validate_tool_args(name, &args).or_else(|| check_tool(name, ctx, &args)) {
        return Err(err);
    }
    Ok((handler.ok_or_else(unknown)?.as_ref(), repaired_json))
}

/// Cap output for tools that can produce unbounded results. Per-tool policy
/// (`output_cap` + `output_marker`) lives on each handler.
pub(crate) fn cap_output(name: &str, output: String, cap: u64) -> String {
    let handler = match global_registry().handlers.get(name) {
        Some(h) => h,
        None => return output,
    };
    if !handler.output_cap() {
        return output;
    }
    if cap > 0 && output.len() as u64 > cap {
        let marker = handler.output_marker(cap);
        truncate_with_marker(&output, cap as usize, &marker)
    } else {
        output
    }
}

/// Try to serve a Landscape call from [`PathContext`].
///
/// Returns `Some(ToolOutcome)` when the requested file path matches a
/// pre-resolved entry. Returns `None` when the path is not in the context
/// or args can't be parsed.
fn path_context_serve(ctx: &AgentLoopRuntime, args_json: &str) -> Option<ToolOutcome> {
    let args: serde_json::Value = serde_json::from_str(args_json).ok()?;
    let file_path = req_str(&args, "file_path").ok()?;
    let cwd: Option<&std::path::Path> = ctx.command_context.cwd.as_deref();
    let resolved = resolve(file_path, cwd);

    let outline = ctx.path_context.get(&resolved)?;

    // Mark the output as pre-resolved so the agent knows the outline may be
    // stale after edits and can re-run Landscape to refresh it.
    Some(Ok(format!("[pre-resolved]\n{outline}")).into())
}

/// Convenience wrapper for tests that don't need conversation contexts.
#[cfg(test)]
pub(crate) async fn invoke(
    id: &str,
    name: &str,
    ctx: &AgentLoopRuntime,
    args_json: &str,
) -> String {
    let conv = Box::new(crate::clients::conversation::ConversationStub::new(""));
    invoke_with_conversation(id, name, ctx, args_json, &*conv)
        .await
        .unwrap()
        .text
}
