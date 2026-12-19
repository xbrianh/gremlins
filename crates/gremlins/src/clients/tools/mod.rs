pub(crate) mod background_commands;
mod command_output;
pub(crate) mod command_streams;
pub(crate) mod defaults;
pub(crate) mod definitions;
pub(crate) mod dispatch;
pub(crate) mod handlers;
pub(crate) mod registry;
mod running_command;
pub(crate) mod runtime;
pub(crate) mod sandbox;
pub(crate) mod schema;
pub(crate) mod tool_specs;
pub(crate) mod util;

// Re-exports for crate-internal consumers that use `tools::`-prefixed paths.
pub(crate) use background_commands::BackgroundCommands;
pub(crate) use defaults::{
    display_truncation, is_completion, max_per_message, secondary_args, title_detail,
};
pub(crate) use definitions::tool_definitions;
pub(crate) use dispatch::invoke_with_conversation;
pub(crate) use runtime::{AgentLoopRuntime, SandboxMode, TaskFn, TaskLaunch, ToolOutcome};
pub(crate) use tool_specs::MAX_CONCURRENT_TOOLS;
pub(crate) use util::preview_str;

#[cfg(test)]
mod tests;

/// Ask the handler what this call observed without coupling the loop to tools.
pub(crate) fn evidence_target(name: &str, args_json: &str) -> Option<String> {
    let args = serde_json::from_str(args_json).ok()?;
    defaults::global_registry()
        .handlers
        .get(name)?
        .evidence_target(&args)
}
