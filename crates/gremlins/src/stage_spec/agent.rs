use std::collections::HashMap;

use super::done_check::DoneCheck;

// ---------------------------------------------------------------------------
// Agent struct
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub struct Agent {
    pub name: String,
    pub prompts: Vec<String>,
    /// Already-rendered instructions delivered with these prompts, never interpolated.
    pub(crate) retained_inputs: Vec<crate::clients::conversation::RetainedContent>,
    /// Whether this stage originated in a DSL definition.
    pub(crate) dsl_stage: bool,
    pub options: HashMap<String, serde_json::Value>,
    pub interpolation_map: HashMap<String, String>,
    pub outputs_map: HashMap<String, String>,
    /// Whether to load root project guidance for this stage. Never serialized.
    pub project_guidance: bool,
    /// Native in-process assessor of a proposed `Done`. Never serialized.
    pub done_check: Option<DoneCheck>,
    /// Tool hooks captured for this chat turn.
    pub(crate) tool_hooks: Option<crate::config::StageHooks>,
}
