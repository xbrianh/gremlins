use std::path::Path;

use indexmap::IndexMap;

use super::{Gremlin, RuntimeDefinition};
use crate::clients::conversation::{CompactionState, PromptCacheKey, RetainedContent};
#[cfg(test)]
use crate::definition::GremlinDefinition;
use crate::definition::{
    DefinitionError, ExecutorStage, SessionCacheKey, SessionCompaction, TurnExtras,
};
use crate::model_uri::ModelURI;
use crate::schemas::bootstrap::Bootstrap;

/// A saved turn position whose definition remains owned by Gremlin.
pub(in crate::executor) struct TurnCheckpoint(RuntimeDefinition);

impl Gremlin {
    #[cfg(test)]
    pub(in crate::executor) fn name(&self) -> &str {
        self.definition.name()
    }

    pub(in crate::executor) fn path(&self) -> &Path {
        self.definition.path()
    }

    pub(in crate::executor) fn default_model(&self) -> Option<&ModelURI> {
        self.definition.default_model()
    }

    pub(in crate::executor) fn bootstrap(&self) -> &Bootstrap {
        self.definition.bootstrap()
    }

    pub(in crate::executor) fn clean_cmds(&self) -> &[String] {
        self.definition.clean_cmds()
    }

    pub(in crate::executor) fn is_stub(&self) -> bool {
        self.definition.is_stub()
    }

    pub(in crate::executor) fn goto(&mut self, stage: &str) -> Result<(), DefinitionError> {
        self.definition.goto(stage)
    }

    pub(in crate::executor) fn with_model(&mut self, model: &ModelURI) {
        self.definition.with_model(model);
    }

    pub(in crate::executor) async fn next_stage(
        &mut self,
    ) -> Result<ExecutorStage, DefinitionError> {
        self.definition.next_stage().await
    }

    #[cfg(test)]
    pub(in crate::executor) fn clone_definition(&self) -> Box<dyn GremlinDefinition> {
        self.definition.clone_box()
    }

    #[cfg(test)]
    pub(in crate::executor) fn serialize_definition(&self) -> Result<Vec<u8>, DefinitionError> {
        self.definition.serialize()
    }

    pub(in crate::executor) fn turn_checkpoint(&self) -> TurnCheckpoint {
        TurnCheckpoint(self.definition.clone())
    }

    pub(in crate::executor) fn restore_turn_checkpoint(&mut self, checkpoint: TurnCheckpoint) {
        self.definition = checkpoint.0;
    }

    pub(in crate::executor) fn prompt_cache_key(&self) -> Option<PromptCacheKey> {
        self.definition
            .prompt_cache_key()
            .map(SessionCacheKey::into_inner)
    }

    pub(in crate::executor) fn compaction_state(&self) -> Option<CompactionState> {
        self.definition
            .compaction_state()
            .map(SessionCompaction::into_inner)
    }

    pub(in crate::executor) fn interrupted(&self) -> Option<bool> {
        self.definition.interrupted()
    }

    #[cfg(test)]
    pub(in crate::executor) fn turn_count(&self) -> Option<usize> {
        self.definition.turn_count()
    }

    pub(in crate::executor) fn set_pending_with_hooks(
        &mut self,
        prompt: &str,
        model: &ModelURI,
        system_prompt: &str,
        task_models: Option<IndexMap<String, String>>,
        tool_hooks: Option<crate::config::StageHooks>,
        retained_content: Vec<RetainedContent>,
    ) -> Result<(), DefinitionError> {
        self.definition.set_pending_with_hooks(
            prompt,
            model,
            system_prompt,
            task_models,
            TurnExtras::new(tool_hooks, retained_content),
        )
    }

    pub(in crate::executor) fn clear_interrupted(&mut self) {
        self.definition.clear_interrupted();
    }

    pub(in crate::executor) fn clear_interrupted_for(&mut self, turn: Option<&str>) {
        self.definition.clear_interrupted_for(turn);
    }

    pub(in crate::executor) fn mark_interrupted_for(&mut self, turn: Option<&str>) {
        self.definition.mark_interrupted_for(turn);
    }

    pub(in crate::executor) fn save_compaction_prompt_tokens(&self) {
        self.definition.save_compaction_prompt_tokens();
    }

    pub(in crate::executor) fn restore_compaction_prompt_tokens(&self) {
        self.definition.restore_compaction_prompt_tokens();
    }

    pub(in crate::executor) fn validate_resume_cursor(
        &self,
        cursor: &serde_json::Value,
    ) -> Result<(), String> {
        self.definition.validate_resume_cursor(cursor)
    }

    #[cfg(test)]
    pub(in crate::executor) fn set_fixture_definition(
        &mut self,
        definition: Box<dyn GremlinDefinition>,
    ) {
        self.definition = RuntimeDefinition::Provider(definition);
    }
}
