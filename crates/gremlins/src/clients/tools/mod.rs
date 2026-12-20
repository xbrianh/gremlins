pub(crate) mod background_commands;
mod command_context;
mod command_output;
pub(crate) mod command_streams;
pub(crate) mod defaults;
pub(crate) mod definitions;
pub(crate) mod dispatch;
pub(crate) mod handlers;
mod hooks;
pub(crate) mod registry;
mod running_command;
pub(crate) mod runtime;
pub(crate) mod sandbox;
pub(crate) mod schema;
mod shell_command;
mod skill_renderer;
pub(crate) mod tool_specs;
pub(crate) mod util;

// Re-exports for crate-internal consumers that use `tools::`-prefixed paths.
pub(crate) use background_commands::BackgroundCommands;
pub(crate) use command_context::CommandContext;
pub(crate) use defaults::{
    display_truncation, is_completion, max_per_message, secondary_args, title_detail,
};
#[cfg(test)]
pub(crate) use definitions::definitions_for_policy as tool_definitions;
pub(crate) use dispatch::invoke_with_conversation;
pub(crate) use hooks::run_stop_hooks;
pub(crate) use runtime::{AgentLoopRuntime, SandboxMode, TaskFn, TaskLaunch, ToolOutcome};
pub(crate) use skill_renderer::render_skill;
pub(crate) use tool_specs::MAX_CONCURRENT_TOOLS;
pub(crate) use util::preview_str;

#[cfg(test)]
mod tests;

/// Ask the handler what this call observed without coupling the loop to tools.
pub(crate) fn evidence_target(name: &str, args_json: &str) -> Option<String> {
    defaults::global_registry()
        .handlers
        .get(name)?
        .evidence_target(args_json)
}
