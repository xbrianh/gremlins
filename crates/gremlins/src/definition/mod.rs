//! The `GremlinDefinition` trait — the abstraction boundary between the
//! executor run-loop and concrete definition sources (authored Markdown
//! `.gremlin.md`, expanded JSON, Python plugins, etc.).
//!
//! This module defines the trait and the `ExecutorStage` enum the trait
//! returns.  `StaticDefinition` is a cursor-driven implementation that owns
//! the definition data directly and converts one top-level
//! [`crate::stage_spec::node::StageSpec`] into an [`ExecutorStage`] per
//! `next_stage()` call.

use std::path::Path;

use async_trait::async_trait;
use indexmap::IndexMap;
use thiserror::Error;

use crate::clients::conversation::{CompactionState, PromptCacheKey, RetainedContent};
use crate::model_uri::ModelURI;
use crate::schemas::bootstrap::Bootstrap;
use crate::schemas::error::SchemaError;
pub use crate::stage_spec::agent::Agent;
pub use crate::stage_spec::exec::Exec;
pub use crate::stage_spec::node::StageSpec;
pub use crate::stage_spec::parallel::{ErrorPolicy, ForkSpec, JoinSpec};

pub(crate) mod chat;
pub use chat::ChatDefinition;
pub mod r#static;
pub use r#static::bundle::bundle_definition;
pub use r#static::StaticDefinition;

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

/// The name a not-yet-loaded definition carries. [`Gremlin::init_runtime`]
/// treats it as "nothing loaded yet", so it must never be a real definition's
/// name — file-backed definitions derive that from the definition file stem.
pub const UNLOADED_NAME: &str = "unknown";

// ---------------------------------------------------------------------------
// Sequence — repeating-stage pipeline payload
// ---------------------------------------------------------------------------

/// A sequence of stages with an optional scope, artifact guard, and
/// repetition controls.  When `max_iterations > 1` the body repeats up to
/// that many times, sleeping `interval` seconds between iterations, and
/// stopping early when `skip_if_exists` is satisfied.
pub struct Sequence {
    pub name: String,
    pub stages: Vec<ExecutorStage>,
    pub scope: Option<String>,
    pub skip_if_exists: String,
    pub model: Option<ModelURI>,
    pub task_models: Option<IndexMap<String, String>>,
    pub max_iterations: u32,
    pub interval: Option<f64>,
}

// ---------------------------------------------------------------------------
// ExecutorStage — what next_stage() returns
// ---------------------------------------------------------------------------

/// The next stage (or stages) the executor should run.
/// Converted from [`crate::stage_spec::node::StageSpec`] by
/// [`StaticDefinition::convert_stage`].
pub enum ExecutorStage {
    /// Run an agent stage.
    Agent {
        stage: Agent,
        skip_if_exists: String,
        model: Option<ModelURI>,
        task_models: Option<IndexMap<String, String>>,
    },
    /// Run an exec stage.
    Exec {
        stage: Exec,
        skip_if_exists: String,
        model: Option<ModelURI>,
        task_models: Option<IndexMap<String, String>>,
    },
    /// Run a sequence of stages in order.
    Sequence(Sequence),
    /// Run children in parallel.
    Parallel {
        name: String,
        max_concurrent: Option<u32>,
        cancel_on_error: bool,
        error_policy: ErrorPolicy,
        model: Option<ModelURI>,
        task_models: Option<IndexMap<String, String>>,
        children: Vec<Box<dyn GremlinDefinition>>,
        skip_if_exists: String,
        fork: Option<ForkSpec>,
        join: Option<JoinSpec>,
    },
    /// No more stages — the gremlin is done.
    Done,
}

impl ExecutorStage {
    /// The stage's name.
    pub fn name(&self) -> &str {
        match self {
            ExecutorStage::Agent { stage, .. } => &stage.name,
            ExecutorStage::Exec { stage, .. } => &stage.name,
            ExecutorStage::Sequence(seq) => &seq.name,
            ExecutorStage::Parallel { name, .. } => name,
            ExecutorStage::Done => "",
        }
    }

    /// The stage's type as a static string.
    pub fn stage_type(&self) -> &str {
        match self {
            ExecutorStage::Agent { .. } => "agent",
            ExecutorStage::Exec { .. } => "exec",
            ExecutorStage::Sequence(_) => "sequence",
            ExecutorStage::Parallel { .. } => "parallel",
            ExecutorStage::Done => "done",
        }
    }

    /// The stage's own model, if it declared one.
    pub fn model(&self) -> Option<&ModelURI> {
        match self {
            ExecutorStage::Agent { model, .. }
            | ExecutorStage::Exec { model, .. }
            | ExecutorStage::Parallel { model, .. } => model.as_ref(),
            ExecutorStage::Sequence(seq) => seq.model.as_ref(),
            ExecutorStage::Done => None,
        }
    }

    /// The stage's own task-model overrides, if any.
    pub fn task_models(&self) -> Option<&IndexMap<String, String>> {
        match self {
            ExecutorStage::Agent { task_models, .. }
            | ExecutorStage::Exec { task_models, .. }
            | ExecutorStage::Parallel { task_models, .. } => task_models.as_ref(),
            ExecutorStage::Sequence(seq) => seq.task_models.as_ref(),
            ExecutorStage::Done => None,
        }
    }

    /// The artifact guard that makes the stage a conditional producer.
    pub fn skip_if_exists(&self) -> &str {
        match self {
            ExecutorStage::Agent { skip_if_exists, .. }
            | ExecutorStage::Exec { skip_if_exists, .. } => skip_if_exists,
            ExecutorStage::Sequence(seq) => &seq.skip_if_exists,
            ExecutorStage::Parallel { skip_if_exists, .. } => skip_if_exists,
            ExecutorStage::Done => "",
        }
    }
}

/// Opaque cache identity shared across a chat session's turns.
#[derive(Clone)]
pub struct SessionCacheKey(PromptCacheKey);

impl SessionCacheKey {
    pub(crate) fn into_inner(self) -> PromptCacheKey {
        self.0
    }
}

/// Opaque shared compaction state for a chat session.
#[derive(Clone)]
pub struct SessionCompaction(CompactionState);

impl SessionCompaction {
    pub(crate) fn into_inner(self) -> CompactionState {
        self.0
    }
}

/// Opaque runtime additions to a chat turn; defaults to no hooks or content.
#[derive(Default)]
pub struct TurnExtras {
    tool_hooks: Option<crate::config::StageHooks>,
    retained_content: Vec<RetainedContent>,
}

impl TurnExtras {
    pub(crate) fn new(
        tool_hooks: Option<crate::config::StageHooks>,
        retained_content: Vec<RetainedContent>,
    ) -> Self {
        Self {
            tool_hooks,
            retained_content,
        }
    }
}

// ---------------------------------------------------------------------------
// GremlinDefinition trait
// ---------------------------------------------------------------------------

/// The interface every gremlin definition must satisfy.
/// `Send + Sync` is required because the executor holds one definition per gremlin
/// and may move it across threads.
#[async_trait]
pub trait GremlinDefinition: Send + Sync {
    /// The definition's identity (the definition file stem, or equivalent).
    fn name(&self) -> &str;

    /// The model every stage uses unless it declares its own.
    /// Absent for unloaded stubs and clean-only definitions.
    fn default_model(&self) -> Option<&ModelURI>;

    /// Bootstrap commands and input sources.
    fn bootstrap(&self) -> &Bootstrap;

    /// The optional `land` stage — always an exec stage named `land`.
    fn land(&self) -> Option<ExecutorStage>;

    /// Clean commands to run during `gremlins clean`, before workspace
    /// removal. Defaults to an empty slice.
    fn clean_cmds(&self) -> &[String] {
        &[]
    }

    /// Whether the cursor is at position 0 (a fresh start, not a resume).
    fn is_at_start(&self) -> bool;

    /// Whether this definition is a stub (not yet loaded).
    fn is_stub(&self) -> bool;

    /// Bake an overriding model spec into this provider so that
    /// [`default_model`](Self::default_model) returns it.
    ///
    /// Called during child construction when an effective model
    /// propagates from an enclosing group.
    fn with_model(&mut self, model: &ModelURI);

    /// Clone this provider into a new heap-allocated box.
    fn clone_box(&self) -> Box<dyn GremlinDefinition>;

    /// The name of the first stage in this provider, for child identification
    /// in parallel groups. Defaults to [`Self::name`].
    fn first_stage_name(&self) -> &str {
        self.name()
    }

    /// The ordered list of stage names in this definition.
    ///
    /// Returns an empty slice when the definition cannot enumerate its
    /// stages statically (chat gremlins, where chat-* stage names already
    /// sort correctly).
    fn stage_names(&self) -> &[String] {
        &[]
    }

    /// The filesystem path the definition was loaded from.
    fn path(&self) -> &Path;

    /// Jump the cursor to a named top-level stage.
    ///
    /// If the name is not found, the cursor resets to position 0 (the start).
    fn goto(&mut self, stage: &str);

    /// Return the next stage(s) to run.
    ///
    /// Returns `Ok(ExecutorStage::Done)` when the definition has no more stages.
    async fn next_stage(&mut self) -> Result<ExecutorStage, DefinitionError>;

    /// Session cache identity, when this definition supports chat turns.
    fn prompt_cache_key(&self) -> Option<SessionCacheKey> {
        None
    }

    fn compaction_state(&self) -> Option<SessionCompaction> {
        None
    }

    fn interrupted(&self) -> Option<bool> {
        None
    }

    #[cfg(test)]
    fn turn_count(&self) -> Option<usize> {
        None
    }

    /// Queue a chat turn, or reject definitions that do not support chat.
    fn set_pending_with_hooks(
        &mut self,
        _prompt: &str,
        _model: &ModelURI,
        _system_prompt: &str,
        _task_models: Option<IndexMap<String, String>>,
        _extras: TurnExtras,
    ) -> Result<(), DefinitionError> {
        Err(DefinitionError::Message(
            "definition does not support chat turns".into(),
        ))
    }

    fn clear_interrupted(&mut self) {}

    fn clear_interrupted_for(&mut self, _turn: Option<&str>) {}

    fn mark_interrupted_for(&mut self, _turn: Option<&str>) {}

    fn save_compaction_prompt_tokens(&self) {}

    fn restore_compaction_prompt_tokens(&self) {}

    /// Validate a persisted cursor against this definition's stage structure.
    fn validate_resume_cursor(&self, _cursor: &serde_json::Value) -> Result<(), String> {
        Ok(())
    }

    /// Serialize this definition to bytes.
    ///
    /// Stub — returns `Err(DefinitionError::Message("not implemented"))`.
    fn serialize(&self) -> Result<Vec<u8>, DefinitionError> {
        Err(DefinitionError::Message("not implemented".into()))
    }

    /// Deserialize a definition from bytes.
    ///
    /// Stub — returns `Err(DefinitionError::Message("not implemented"))`.
    fn deserialize(_data: &[u8]) -> Result<Box<dyn GremlinDefinition>, DefinitionError>
    where
        Self: Sized,
    {
        Err(DefinitionError::Message("not implemented".into()))
    }
}

// ---------------------------------------------------------------------------
// Blanket impl for Box<dyn GremlinDefinition>
// ---------------------------------------------------------------------------

#[async_trait]
impl GremlinDefinition for Box<dyn GremlinDefinition> {
    fn name(&self) -> &str {
        self.as_ref().name()
    }

    fn default_model(&self) -> Option<&ModelURI> {
        self.as_ref().default_model()
    }

    fn bootstrap(&self) -> &Bootstrap {
        self.as_ref().bootstrap()
    }

    fn land(&self) -> Option<ExecutorStage> {
        self.as_ref().land()
    }

    fn clean_cmds(&self) -> &[String] {
        self.as_ref().clean_cmds()
    }

    fn is_at_start(&self) -> bool {
        self.as_ref().is_at_start()
    }

    fn is_stub(&self) -> bool {
        self.as_ref().is_stub()
    }

    fn with_model(&mut self, model: &ModelURI) {
        self.as_mut().with_model(model)
    }

    fn clone_box(&self) -> Box<dyn GremlinDefinition> {
        self.as_ref().clone_box()
    }

    fn first_stage_name(&self) -> &str {
        self.as_ref().first_stage_name()
    }

    fn stage_names(&self) -> &[String] {
        self.as_ref().stage_names()
    }

    fn path(&self) -> &Path {
        self.as_ref().path()
    }

    fn goto(&mut self, stage: &str) {
        self.as_mut().goto(stage)
    }

    async fn next_stage(&mut self) -> Result<ExecutorStage, DefinitionError> {
        self.as_mut().next_stage().await
    }

    fn prompt_cache_key(&self) -> Option<SessionCacheKey> {
        self.as_ref().prompt_cache_key()
    }

    fn compaction_state(&self) -> Option<SessionCompaction> {
        self.as_ref().compaction_state()
    }

    fn interrupted(&self) -> Option<bool> {
        self.as_ref().interrupted()
    }

    #[cfg(test)]
    fn turn_count(&self) -> Option<usize> {
        self.as_ref().turn_count()
    }

    fn set_pending_with_hooks(
        &mut self,
        prompt: &str,
        model: &ModelURI,
        system_prompt: &str,
        task_models: Option<IndexMap<String, String>>,
        extras: TurnExtras,
    ) -> Result<(), DefinitionError> {
        self.as_mut()
            .set_pending_with_hooks(prompt, model, system_prompt, task_models, extras)
    }

    fn clear_interrupted(&mut self) {
        self.as_mut().clear_interrupted()
    }

    fn clear_interrupted_for(&mut self, turn: Option<&str>) {
        self.as_mut().clear_interrupted_for(turn)
    }

    fn mark_interrupted_for(&mut self, turn: Option<&str>) {
        self.as_mut().mark_interrupted_for(turn)
    }

    fn save_compaction_prompt_tokens(&self) {
        self.as_ref().save_compaction_prompt_tokens()
    }

    fn restore_compaction_prompt_tokens(&self) {
        self.as_ref().restore_compaction_prompt_tokens()
    }

    fn validate_resume_cursor(&self, cursor: &serde_json::Value) -> Result<(), String> {
        self.as_ref().validate_resume_cursor(cursor)
    }

    fn serialize(&self) -> Result<Vec<u8>, DefinitionError> {
        self.as_ref().serialize()
    }

    fn deserialize(_data: &[u8]) -> Result<Box<dyn GremlinDefinition>, DefinitionError>
    where
        Self: Sized,
    {
        Err(DefinitionError::Message("not implemented".into()))
    }
}

// ---------------------------------------------------------------------------
// DefinitionError
// ---------------------------------------------------------------------------

/// Errors that can arise from [`GremlinDefinition::next_stage`].
#[derive(Error, Debug)]
pub enum DefinitionError {
    /// A schema-level problem (missing keys, type mismatches, etc.).
    #[error(transparent)]
    Schema(#[from] SchemaError),

    /// A registry-level problem.
    #[error("{0}")]
    Registry(String),

    /// A free-form message for definition-specific failures.
    #[error("{0}")]
    Message(String),
}
