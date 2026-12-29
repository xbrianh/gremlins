use crate::executor::state::contracts::ArtifactRead;
use serde_json::Value;

use super::{Gremlin, RuntimeDefinition};
use crate::definition::GremlinDefinition;
use crate::executor::RunError;

impl Gremlin {
    pub(in crate::executor) async fn prepare_run(
        &mut self,
        resume_from: Option<&str>,
    ) -> Result<(), RunError> {
        self.ensure_run_log();
        self.clear_stale_active_invocations();
        crate::executor::accounting::journal::recover(self.state.clone()).await?;
        self.init_runtime(resume_from).await?;
        if resume_from.is_some() {
            let cursor = self
                .resume_cursor
                .as_ref()
                .ok_or_else(|| RunError::Message("missing planned start cursor".into()))?
                .clone();
            self.enter_cursor(&[], cursor)?;
        } else if let Some(cursor) = &self.resume_cursor {
            let name = cursor["name"]
                .as_str()
                .ok_or_else(|| RunError::Message("invalid resume cursor".into()))?
                .to_owned();
            self.goto(&name)
                .map_err(|error| RunError::Message(error.to_string()))?;
        }
        Ok(())
    }

    pub(in crate::executor) async fn skip_guard_exists(
        &self,
        text: &str,
        scope: &str,
    ) -> Result<bool, RunError> {
        let Some(key) = crate::artifacts::loop_refs::replace_loop_references(text, scope) else {
            return Ok(false);
        };
        if key.is_empty() {
            return Ok(false);
        }
        let store = self.state.as_ref();
        Ok(crate::executor::gremlin::ArtifactReader::new(store)
            .contains(&key)
            .await
            .map_err(|error| RunError::Message(error.to_string()))?
            || crate::executor::gremlin::ArtifactReader::new(store)
                .contains(&format!("artifact://{key}"))
                .await
                .map_err(|error| RunError::Message(error.to_string()))?)
    }

    pub(in crate::executor) async fn run_applicable_bootstrap(
        &mut self,
        resume_from: Option<&str>,
    ) -> Result<(), RunError> {
        if self.workdir.is_none() || resume_from.is_some() || self.resume_cursor.is_some() {
            return Ok(());
        }
        let is_fork = !super::recorded_parent_id(self.state.as_ref())?.is_empty();
        let bootstrap = self.bootstrap();
        let has_bootstrap = !bootstrap.cmds.is_empty()
            || (!is_fork
                && (!bootstrap.bind.is_empty()
                    || !bootstrap.launch_cmds.is_empty()
                    || !bootstrap.outputs.is_empty()));
        if has_bootstrap {
            crate::executor::bootstrap::run_definition_bootstrap(self, is_fork).await?;
        }
        Ok(())
    }

    /// Load the definition, build the registry, and resolve the
    /// environment — everything a handle needs before it can run a stage.
    ///
    /// Deferred out of the constructors so that a handle which is only read (or
    /// only cleaned up) never pays for it. Idempotent: a run loop that is
    /// re-entered, or a forked child whose parent already did the work, finds a
    /// loaded definition and returns immediately.
    ///
    /// The stub definition is the "not initialized yet" marker, so every
    /// fallible step builds locals before the runtime is installed. The resolved
    /// model selection is set early, before environment resolution; the definition
    /// remains a stub until all fallible steps succeed. A failed initialization
    /// leaves the handle a stub, and a retry — `resume` re-entering the run loop after a
    /// transient bootstrap failure — starts the whole sequence over instead of
    /// finding a half-built runtime it believes is finished.
    pub async fn init_runtime(&mut self, resume_from: Option<&str>) -> Result<(), RunError> {
        let state = if resume_from.is_some() {
            super::history::read_planning_state(self.state.as_ref())?
        } else {
            super::strict_checkpoint(self.state.as_ref())?
        };
        let (loop_iter, mut resume_cursor) = self.read_runtime_position(&state, resume_from)?;
        let register_inputs = resume_cursor.is_none();
        if !self.is_stub() {
            if let Some(path) = resume_from {
                self.goto(path)
                    .map_err(|error| RunError::Message(error.to_string()))?;
                let RuntimeDefinition::Pipeline(definition) = &self.definition else {
                    return Err(RunError::Message(
                        "explicit stage start requires a pipeline tree; opaque provider accepted goto but exposes no tree".into(),
                    ));
                };
                resume_cursor = Some(Self::plan_start_cursor(definition, &state, path).await?);
            }
            if let Some(cursor) = &resume_cursor {
                self.validate_resume_cursor(cursor)
                    .map_err(RunError::Message)?;
            }
            self.loop_iter = loop_iter;
            self.resume_cursor = resume_cursor;
            return Ok(());
        }

        let mut definition = self.load_runtime_definition(resume_cursor.as_ref())?;
        if let Some(path) = resume_from {
            definition
                .goto(path)
                .map_err(|error| RunError::Message(error.to_string()))?;
            let cursor = Self::plan_start_cursor(&definition, &state, path).await?;
            definition
                .validate_resume_cursor(&cursor)
                .map_err(RunError::Message)?;
            resume_cursor = Some(cursor);
        }
        let scripts = self.materialize_scripts()?;
        let env = self
            .resolve_runtime_inputs(definition.as_ref(), register_inputs, scripts.path())
            .await?;

        self.scripts = Some(scripts);
        self.install_runtime(definition, loop_iter, resume_cursor, env);
        Ok(())
    }

    fn read_runtime_position(
        &self,
        state: &serde_json::Map<String, Value>,
        resume_from: Option<&str>,
    ) -> Result<(String, Option<Value>), RunError> {
        let loop_iter = match state.get("parallel_loop_iter") {
            Some(Value::String(scope)) if !scope.is_empty() => scope.clone(),
            None | Some(Value::Null)
                if state.get("parallel_admitted").is_none_or(Value::is_null) =>
            {
                self.loop_iter.clone()
            }
            _ => {
                return Err(RunError::Message(format!(
                    "child {} has missing or invalid parallel_loop_iter",
                    self.id
                )))
            }
        };
        let resume_cursor = if resume_from.is_none() {
            state
                .get("cursor")
                .filter(|value| !value.is_null())
                .cloned()
        } else {
            None
        };
        Ok((loop_iter, resume_cursor))
    }
}
