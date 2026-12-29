use std::collections::HashMap;
use std::sync::Arc;

use super::runtime::{AgentLoopRuntime, ToolResult};
use crate::clients::cancel::CancelToken;
use crate::clients::conversation::Conversation;

/// Borrowed conversation and cancellation context for one tool call.
pub(crate) struct Invocation<'a> {
    conversation: &'a dyn Conversation,
    cancel: &'a CancelToken,
}

impl<'a> Invocation<'a> {
    pub(crate) fn new(conversation: &'a dyn Conversation, cancel: &'a CancelToken) -> Self {
        Self {
            conversation,
            cancel,
        }
    }

    pub(in crate::clients::tools) fn conversation(&self) -> &dyn Conversation {
        self.conversation
    }

    pub(in crate::clients::tools) fn child_token(&self) -> Arc<CancelToken> {
        self.cancel.child_token()
    }
}

// === Tool handler registry =============================================================

/// Opaque handler dispatched by `invoke`. Implementations live in `crate::clients::tools::handlers`.
///
/// The invocation lends the parent conversation, used by fan-out tools (`Task`) to seed a
/// child loop — fork inherits the parent history, Scout/Implement get a fresh
/// conversation. Handlers return [`super::runtime::ToolOutcome`] carrying the prose the
/// model sees and its structured status; the loop never names a tool to decide how to dispatch.
#[async_trait::async_trait]
pub(crate) trait ToolHandler: Send + Sync {
    async fn invoke(
        &self,
        id: &str,
        ctx: &AgentLoopRuntime,
        invocation: &Invocation<'_>,
        args_json: &str,
    ) -> ToolResult;

    /// Target observed by this call, retained as evidence when it succeeds.
    fn evidence_target(&self, _args_json: &str) -> Option<String> {
        None
    }

    /// Per-message concurrency budget for fan-out tools. `None` means uncapped.
    /// The loop consults this to reject excess calls *without* naming the tool.
    fn max_per_message(&self) -> Option<usize> {
        None
    }

    /// Display-truncation length for live ToolResult previews. Read uses a
    /// larger preview (500) than the 200-char default because its body is
    /// already a focal artifact of every turn.
    fn display_truncation(&self) -> usize {
        200
    }

    /// Sandbox the tool's path arguments against the run's containment roots.
    /// Returns an error string on denial; `None` when allowed. `AllowAll` is
    /// expressed as `roots() == None`, which each implementation must honor by
    /// returning `None` (allowed) — mirroring the old `check_tool` early return.
    fn sandbox_check(&self, _ctx: &AgentLoopRuntime, _args: &serde_json::Value) -> Option<String> {
        None
    }

    /// Whether this tool's output is subject to the byte cap. Read/Bash/Grep/
    /// Glob/Landscape/WebSearch are capped; Edit/Write/Done/Task/Mischief/LoadSkill
    /// are not.
    fn output_cap(&self) -> bool {
        false
    }

    /// The truncation-marker suffix used when [`ToolHandler::output_cap`]
    /// truncates. `cap` is the configured byte budget.
    fn output_marker(&self, cap: u64) -> String {
        format!("\n[...truncated at {cap} bytes...]")
    }

    /// Whether this tool is the loop's completion signal. The loop consults
    /// this to detect a completion request (solo-only validation, expected
    /// artifact check) without naming the tool. Exactly one tool returns
    /// `true`; every other tool keeps the default.
    fn completion(&self) -> bool {
        false
    }

    /// Presentation: the primary `key=value` detail shown in a tool's TUI
    /// title and log label. `None` falls back to the formatter's key argument.
    fn title_detail(&self, _args: &serde_json::Value) -> Option<String> {
        None
    }

    /// Presentation: full, ordered secondary `key=value` args shared by titles
    /// and log labels. String values are debug quoted without truncation.
    fn secondary_args(&self, _args: &serde_json::Value) -> Vec<String> {
        Vec::new()
    }

    /// Normalize arguments before schema validation. Return whether they changed,
    /// or a validation diagnostic if they could not be decoded.
    fn repair_args(&self, _args: &mut serde_json::Value) -> Result<bool, String> {
        Ok(false)
    }
}

/// Registry of tool name → handler. Created once by `handlers::default_registry`.
#[allow(dead_code)]
pub(crate) struct ToolRegistry {
    pub(super) handlers: HashMap<&'static str, Arc<dyn ToolHandler>>,
}

impl std::fmt::Debug for ToolRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ToolRegistry")
            .field("handlers", &self.handlers.keys())
            .finish()
    }
}

impl ToolRegistry {
    pub(crate) fn new(handlers: Vec<(&'static str, Arc<dyn ToolHandler>)>) -> Self {
        Self {
            handlers: handlers.into_iter().collect(),
        }
    }
}

// --- Presentation helpers shared by handlers and the agent loop ---

/// `key="value"` detail for a single string argument, used by handlers that
/// present one primary path/command/pattern.
pub(crate) fn str_detail(args: &serde_json::Value, key: &str) -> Option<String> {
    args.get(key)
        .and_then(|v| v.as_str())
        .map(|s| format!("{key}={s:?}"))
}

/// Push `key=value` for a non-zero unsigned argument, used by handlers
/// assembling their secondary args.
pub(crate) fn push_u64_arg(out: &mut Vec<String>, args: &serde_json::Value, key: &str) {
    if let Some(v) = args.get(key).and_then(|v| v.as_u64()).filter(|v| *v > 0) {
        out.push(format!("{key}={v}"));
    }
}

/// Push `key="value"` for a non-empty string argument, fully debug quoted.
pub(crate) fn push_str_arg(out: &mut Vec<String>, args: &serde_json::Value, key: &str) {
    if let Some(v) = args
        .get(key)
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
    {
        out.push(format!("{key}={v:?}"));
    }
}
