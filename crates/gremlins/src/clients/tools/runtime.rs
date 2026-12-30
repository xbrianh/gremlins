use std::num::NonZeroU64;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;

use crate::clients::conversation::{Conversation, RetainedContent};
use crate::clients::path_context::PathContext;
use crate::events::{EventKind, EventRoute, ToolStatus};
use crate::task_kind::TaskKind;

pub(crate) type ToolResult = Result<ToolOutcome, crate::clients::error::ClientError>;

type ToolFuture = Pin<Box<dyn std::future::Future<Output = ToolResult> + Send>>;

/// Display text and structured status of a tool invocation.
#[derive(Debug)]
pub(crate) struct ToolOutcome {
    pub text: String,
    pub display: crate::events::ToolDisplay,
    pub status: ToolStatus,
    pub retained_content: Option<RetainedContent>,
}

impl ToolOutcome {
    pub(super) fn task_report(&self, kind: TaskKind) -> String {
        format!("# {kind}\n\n{}", self.text)
    }
}

impl From<Result<String, String>> for ToolOutcome {
    fn from(result: Result<String, String>) -> Self {
        match result {
            Ok(text) => Self {
                display: text.as_str().into(),
                text,
                status: ToolStatus::Succeeded,
                retained_content: None,
            },
            Err(text) => Self {
                display: text.as_str().into(),
                text,
                status: ToolStatus::Failed,
                retained_content: None,
            },
        }
    }
}

pub(crate) struct TaskLaunch {
    pub(crate) cancel: Arc<crate::clients::cancel::CancelToken>,
    pub(crate) kind: TaskKind,
    pub(crate) model: Option<String>,
    pub(crate) prompt: String,
    /// Original provider tool-call ID, without the display prefix.
    pub(crate) raw_tool_call_id: String,
    pub(crate) turn: usize,
}

/// Callback that `invoke` calls for Task tool invocations.
///
/// Fork receives a clone of the parent conversation; Scout/Implement
/// receive a fresh conversation seeded from the parent's contexts.
pub(crate) type TaskFn = Arc<dyn Fn(TaskLaunch, Box<dyn Conversation>) -> ToolFuture + Send + Sync>;

/// How tool-path sandboxing is applied for a stage's agent loop.
///
/// `Roots` is the default: every path is canonicalized and must fall under one
/// of the listed roots (empty roots deny everything). `AllowAll` disables
/// containment entirely — every check short-circuits to "allowed" without
/// canonicalizing or comparing paths. It is a hidden, programmatic-only mode
/// (not exposed in authored Markdown `.gremlin.md` definitions) used by the chat gremlin.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum SandboxMode {
    Roots(Vec<PathBuf>),
    AllowAll,
}

impl SandboxMode {
    /// The containment roots, or `None` when containment is disabled.
    pub(crate) fn roots(&self) -> Option<&[PathBuf]> {
        match self {
            SandboxMode::Roots(roots) => Some(roots),
            SandboxMode::AllowAll => None,
        }
    }
}

#[derive(Clone, Default)]
pub(crate) enum SessionAccess {
    #[default]
    Ordinary,
    Session(Arc<Vec<crate::skills::LoadedSkill>>),
}
impl SessionAccess {
    pub(crate) fn catalog(&self) -> &[crate::skills::LoadedSkill] {
        match self {
            Self::Ordinary => &[],
            Self::Session(catalog) => catalog,
        }
    }
}
#[derive(Clone)]
pub(crate) struct ToolPolicy {
    pub(crate) session: SessionAccess,
    pub(crate) mode: super::tool_specs::ToolMode,
    pub(crate) allowed_tools: Option<Vec<String>>,
}
impl Default for ToolPolicy {
    fn default() -> Self {
        Self {
            session: SessionAccess::Ordinary,
            mode: super::tool_specs::ToolMode::Full,
            allowed_tools: None,
        }
    }
}
impl ToolPolicy {
    pub(super) fn available(
        &self,
        spec: &crate::tool_catalog::ToolSpec,
        task_background_available: bool,
    ) -> bool {
        self.allows(spec) && (spec.name != "StopJob" || task_background_available)
    }

    pub(crate) fn allows(&self, spec: &crate::tool_catalog::ToolSpec) -> bool {
        if self.mode == super::tool_specs::ToolMode::NoTools {
            return false;
        }
        if spec.chat_only {
            return matches!(self.session, SessionAccess::Session(_));
        }
        self.allowed_tools.as_ref().is_none_or(|names| {
            super::tool_specs::always_available(spec.name)
                || names.iter().any(|name| name == spec.name)
        })
    }
    pub(crate) fn restricted_child(&self) -> Self {
        Self {
            session: SessionAccess::Ordinary,
            ..self.clone()
        }
    }
}

#[derive(Clone)]
pub(crate) struct AgentLoopRuntime {
    pub(crate) max_read_tokens: NonZeroU64,
    pub(crate) max_landscape_tool_tokens: Option<u64>,
    pub(crate) command_context: super::CommandContext,
    pub(crate) tool_hooks: Option<crate::config::ToolHooks>,
    pub(crate) sandbox: SandboxMode,
    pub(crate) policy: ToolPolicy,
    pub(crate) task_fn: Option<TaskFn>,
    /// Background task ownership; nested task runtimes clear this capability.
    pub(crate) task_jobs: Option<super::TaskJobs>,
    /// Turn of the loop currently dispatching tools.
    pub(crate) turn: usize,
    /// Prefix prepended to tool call IDs emitted on the shared event stream.
    ///
    /// Nested Task conversations run on the parent's stream but reuse raw
    /// provider call IDs (`call_0`, …). Two independent tasks would then share
    /// one TUI live slot and the second result would be dropped, so each nested
    /// loop sets its own task-chain prefix to keep IDs unique. Empty at the top
    /// level, so top-level IDs are unchanged.
    pub(crate) id_prefix: String,
    /// Structured event payload id (gremlin_id), independent of `route.corr_id` routing.
    /// A nonempty value also enables live output. Empty in tests / naked runs.
    pub(crate) event_payload_id: String,
    /// Event attribution, independent of payload and nested tool-call IDs.
    pub(crate) route: EventRoute,
    /// Pre-resolved file-path context for short-circuiting discovery tools.
    /// Populated by the chat supervisor from the operator prompt and project
    /// root; empty for headless pipelines.
    pub(crate) path_context: PathContext,
}

pub(super) struct LiveOutputTarget {
    route: EventRoute,
    id: String,
    name: String,
    call: String,
}
impl LiveOutputTarget {
    pub(super) async fn emit(&self, text: &str) {
        self.route
            .emit_async(EventKind::ToolOutputChunk {
                id: self.id.clone(),
                name: self.name.clone(),
                call: self.call.clone(),
                text: text.to_owned(),
            })
            .await;
    }
}
impl AgentLoopRuntime {
    pub(super) fn output_target(&self, id: &str, name: &str, call: &str) -> LiveOutputTarget {
        LiveOutputTarget {
            route: self.route.clone(),
            id: format!("{}{}", self.id_prefix, id),
            name: name.to_owned(),
            call: call.to_owned(),
        }
    }
    pub(crate) async fn emit_output(&self, id: &str, name: &str, call: &str, text: &str) {
        self.output_target(id, name, call).emit(text).await;
    }
}
