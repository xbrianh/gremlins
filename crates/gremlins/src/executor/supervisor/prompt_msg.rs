//! State-layer-neutral per-turn payload for a session's persistent
//! chat-gremlin task.
//!
//! Shared by [`super::chat_handle::ChatGremlinHandle`] and the `chat` module.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use crate::model_uri::ModelURI;
use crate::skills::{LoadedSkill, SkillInvocation};

pub(crate) enum WakeDecision {
    Empty,
    Admitted(tokio::sync::oneshot::Sender<()>),
}

/// One operator turn queued to a
/// [`super::chat_handle::ChatGremlinHandle`]'s task.
///
/// Carries everything the task needs to run a single turn without reaching
/// back into the request handler: the raw prompt text (the dynamic preamble is
/// assembled inside the task), the repository-context snapshot, the model and
/// system prompt for the turn, the operator environment, and the skill set. The gremlin
/// itself is taken out of the session by the task at turn start.
pub(crate) struct PromptMsg {
    /// Present only for wakes, which require a completion receipt.
    /// The handler owns replies; admission waits for its release before events.
    pub(crate) wake_decision: Option<tokio::sync::oneshot::Sender<WakeDecision>>,
    /// The operator's raw prompt text (before the dynamic preamble is added).
    pub(crate) text: String,
    pub(crate) context: String,
    pub(crate) turn: Option<String>,
    pub(crate) chat_model: ModelURI,
    pub(crate) task_models: Option<indexmap::IndexMap<String, String>>,
    pub(crate) limits: crate::config::RunLimits,
    pub(crate) clear_scratchpad: bool,
    pub(crate) tool_hooks: Option<crate::config::StageHooks>,
    pub(crate) system_prompt: String,
    pub(crate) project_root: PathBuf,
    pub(crate) env: HashMap<String, String>,
    pub(crate) requested_skills: Vec<SkillInvocation>,
    pub(crate) all_skills: Arc<Vec<LoadedSkill>>,
}
