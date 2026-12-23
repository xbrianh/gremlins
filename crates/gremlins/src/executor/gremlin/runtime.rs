use crate::executor::state::contracts::ArtifactRead;
use std::collections::HashMap;

use serde_json::Value;

use super::{bootstrap_script, register_stage_inputs, resolve_env, Gremlin};
use crate::definition::{GremlinDefinition, StaticDefinition};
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
        if let Some(cursor) = &self.resume_cursor {
            let name = cursor["name"]
                .as_str()
                .ok_or_else(|| RunError::Message("invalid resume cursor".into()))?;
            self.definition.goto(name);
        }
        Ok(())
    }

    pub(in crate::executor) async fn skip_guard_exists(&self, text: &str, scope: &str) -> bool {
        let Some(key) = crate::artifacts::loop_refs::replace_loop_references(text, scope) else {
            return false;
        };
        if key.is_empty() {
            return false;
        }
        let store = self.state.as_ref();
        crate::executor::gremlin::ArtifactReader::new(store)
            .data_uri(&key)
            .await
            .is_ok()
            || crate::executor::gremlin::ArtifactReader::new(store)
                .data_uri(&format!("artifact://{key}"))
                .await
                .is_ok()
    }

    pub(in crate::executor) async fn run_applicable_bootstrap(
        &mut self,
        resume_from: Option<&str>,
    ) -> Result<(), RunError> {
        if self.workdir.is_none() || resume_from.is_some() || self.resume_cursor.is_some() {
            return Ok(());
        }
        let is_fork = !super::recorded_parent_id(self.state.as_ref()).is_empty();
        let bootstrap = self.definition.bootstrap();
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
        let (loop_iter, resume_cursor) = self.read_runtime_position(resume_from)?;
        // Apply goto before checking is_stub — a resume must position the
        // cursor even when the definition is already loaded (e.g. test
        // helpers that pre-seed a real definition).
        if let Some(name) = resume_from {
            self.definition.goto(name);
        }

        if !self.definition.is_stub() {
            if let Some(definition) = self
                .definition
                .as_any_mut()
                .and_then(|value| value.downcast_mut::<StaticDefinition>())
            {
                if let Some(cursor) = &resume_cursor {
                    crate::executor::run::validate_resume_cursor(&definition.stages, cursor)
                        .map_err(RunError::Message)?;
                }
                self.runtime_config.resolved_model_selection =
                    definition.resolved_model_selection.clone();
            }
            self.loop_iter = loop_iter;
            self.resume_cursor = resume_cursor;
            return Ok(());
        }

        let definition = self.load_runtime_definition(resume_cursor.as_ref())?;
        self.runtime_config.resolved_model_selection = definition.resolved_model_selection.clone();
        let scripts = self.materialize_scripts()?;
        let env = self
            .resolve_runtime_inputs(&definition, resume_cursor.is_none(), scripts.path())
            .await?;

        self.scripts = Some(scripts);
        self.install_runtime(definition, loop_iter, resume_cursor, resume_from, env);
        Ok(())
    }

    fn read_runtime_position(
        &self,
        resume_from: Option<&str>,
    ) -> Result<(String, Option<Value>), RunError> {
        let Ok(state) = self
            .state
            .as_ref()
            .read_checkpoint()
            .and_then(|snapshot| snapshot.decode_object())
        else {
            return Ok((self.loop_iter.clone(), None));
        };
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

    fn load_runtime_definition(
        &self,
        resume_cursor: Option<&Value>,
    ) -> Result<StaticDefinition, RunError> {
        let native = self.native_definition.clone();
        let mut definition = if let Some(live) = &native {
            live.reload_keeping_native_checks(
                self.model_override.as_deref(),
                self.runtime_config.default_model.as_deref(),
            )
            .map_err(|error| RunError::Message(error.to_string()))?
        } else {
            // Parse the committed hermetic snapshot's already-expanded bytes.
            let bytes = self.live_worker_definition_bytes("definition snapshot is missing")?;
            StaticDefinition::from_expanded_bytes(
                &bytes,
                self.model_override.as_deref(),
                self.runtime_config.default_model.as_deref(),
            )
            .map_err(|error| RunError::Message(error.to_string()))?
        };

        if let Some(cursor) = resume_cursor {
            crate::executor::run::validate_resume_cursor(&definition.stages, cursor)
                .map_err(RunError::Message)?;
        }

        // Persist the loaded definition's path so `definition.path()` still
        // names the definition this run used, even when it was loaded from the
        // hermetic snapshot blob.
        if let Some(path) = &self.definition_path {
            definition.path = path.clone();
        }
        Ok(definition)
    }

    async fn resolve_runtime_inputs(
        &self,
        definition: &StaticDefinition,
        register_inputs: bool,
        bin: &std::path::Path,
    ) -> Result<HashMap<String, String>, RunError> {
        if register_inputs {
            register_stage_inputs(
                self.state.as_ref(),
                &definition.bootstrap,
                &self.stage_inputs,
            )
            .await;
        }

        let env = resolve_env(
            bootstrap_script(&definition.bootstrap),
            self.id.as_str(),
            &self.project_root,
            self.workdir.as_ref().map(|w| w.path()),
            &self.runtime_config.base_process_env,
            &self.stage_inputs,
            bin,
        )?;
        Ok(env)
    }

    fn install_runtime(
        &mut self,
        mut definition: StaticDefinition,
        loop_iter: String,
        resume_cursor: Option<Value>,
        resume_from: Option<&str>,
        env: HashMap<String, String>,
    ) {
        // Nothing below this line can fail, so this is the commit point.
        let default_model = definition
            .default_model
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_default();
        if let Some(name) = resume_from {
            definition.goto(name);
        }
        self.definition = Box::new(definition);
        self.loop_iter = loop_iter;
        self.resume_cursor = resume_cursor;
        self.native_definition = None;

        // Populate clean commands from the definition if not already set
        // (forked children inherit them from the parent).
        if self.clean_cmds.is_empty() {
            let cmds = self.definition.clean_cmds();
            if !cmds.is_empty() {
                self.clean_cmds = cmds.to_vec();
            }
        }

        // The Python launcher sources bootstrap.env before the workspace
        // exists, so GREMLIN_WORKDIR (and any variable the script
        // derives from it) is absent. resolve_env produces the correct map now
        // that the workspace is real.
        self.env = env;

        // The resolved label is only knowable once the definition is loaded.
        self.save_model_label(default_model);
    }
}
