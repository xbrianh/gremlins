use crate::tool_catalog::TOOL_SPECS;

/// Whether tools are available to the model. NoTools mode produces zero
/// tool definitions, so the model cannot call any tool — including Task and
/// Done. Used by single-turn naked completions (local compaction, etc.).
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ToolMode {
    Full,
    NoTools,
}

/// Maximum number of concurrent tool calls the harness will execute from a
/// single model message. General tools (Read, Write, Grep, Glob, etc.) queue
/// when this limit is exceeded — only Task calls are subject to a hard
/// rejection cap (`TASK_MAX_PER_TURN`).
pub(crate) const MAX_CONCURRENT_TOOLS: usize = 8;
/// Cap on Task calls spawned from a single model message. Without this, one
/// response could fan out unbounded child loops and overflow the context.
pub(crate) const TASK_MAX_PER_TURN: usize = 8;

/// Tools that stay available even when a tool filter is set. `task_fn`
/// re-applies both the tool filter and the sandbox mode to every nested agent,
/// so bypassing the filter here cannot escape containment.
const ALWAYS_AVAILABLE: &[&str] = &["Task", "Done"];

pub(crate) fn always_available(name: &str) -> bool {
    ALWAYS_AVAILABLE.contains(&name)
}

/// Whether a tool is skills-gated, looked up from the [`TOOL_SPECS`] table.
/// Returns `false` for unknown names.
pub(super) fn is_skills_gated(name: &str) -> bool {
    TOOL_SPECS
        .iter()
        .find(|s| s.name == name)
        .map(|s| s.skills_gated)
        .unwrap_or(false)
}

/// Used by `validate_tool_args` to produce rich error messages when
/// the model sends malformed tool-call arguments. The boolean marks whether
/// the parameter is required; optional parameters are type-checked only when
/// present. Fields are drawn from [`TOOL_SPECS`], keeping the advertised and
/// validated contracts in lockstep.
pub(super) fn tool_param_schema(name: &str) -> Option<Vec<(&'static str, &'static str, bool)>> {
    let spec = TOOL_SPECS.iter().find(|s| s.name == name)?;
    Some(
        spec.fields
            .iter()
            .filter(|f| f.validated)
            .map(|f| (f.name, f.ty, f.required))
            .collect(),
    )
}
