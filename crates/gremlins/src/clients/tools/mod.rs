mod background_commands;
mod command_context;
mod command_output;
mod command_streams;
mod defaults;
mod definitions;
mod dispatch;
mod handlers;
mod hooks;
mod registry;
mod running_command;
mod runtime;
mod sandbox;
mod schema;
mod shell_command;
mod skill_renderer;
mod tool_specs;
mod util;

// The tools surface for crate-internal consumers.
pub(crate) use background_commands::{BackgroundCommands, NoticeReceipt};
pub(crate) use command_context::CommandContext;
pub(crate) use command_streams::CommandStreams;
pub(crate) use defaults::{
    display_truncation, evidence_target, is_completion, max_per_message, secondary_args,
    title_detail,
};
pub(crate) use definitions::definitions_for_policy;
pub(crate) use dispatch::invoke_with_conversation;
pub(crate) use hooks::run_stop_hooks;
pub(crate) use registry::Invocation;
pub(crate) use runtime::{
    AgentLoopRuntime, SandboxMode, SessionAccess, TaskFn, TaskLaunch, ToolOutcome, ToolPolicy,
};
pub(crate) use skill_renderer::render_skill;
pub(crate) use tool_specs::{ToolMode, MAX_CONCURRENT_TOOLS};
pub(crate) use util::preview_str;

#[cfg(test)]
mod file_tool_tests;
#[cfg(test)]
mod tests;
