use std::collections::HashMap;

use serde_json::{Map, Value};

use super::{bootstrap_script, register_stage_inputs, resolve_env, Gremlin};
use crate::clients::client::Client;
use crate::definition::{GremlinDefinition, StaticDefinition};
use crate::executor::state;
use crate::executor::RunError;

impl Gremlin {
    /// Load the definition, build the registry, create the client, and resolve the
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
        let (client, env) = self
            .resolve_runtime_inputs(&definition, resume_cursor.is_none())
            .await?;

        self.install_runtime(
            definition,
            loop_iter,
            resume_cursor,
            resume_from,
            client,
            env,
        );
        Ok(())
    }

    fn read_runtime_position(
        &self,
        resume_from: Option<&str>,
    ) -> Result<(String, Option<Value>), RunError> {
        let loop_iter = match self.state.read_field("parallel_loop_iter") {
            Some(Value::String(scope)) if !scope.is_empty() => scope,
            None if self.state.read_field("parallel_admitted").is_none() => self.loop_iter.clone(),
            _ => {
                return Err(RunError::Message(format!(
                    "child {} has missing or invalid parallel_loop_iter",
                    self.id
                )))
            }
        };
        let resume_cursor = if resume_from.is_none() {
            self.state.read_field("cursor")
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
        } else if self.state.read_field("definition_revision").is_some() {
            // Read the hermetic snapshot through the store's name-validated
            // blob path, then parse the already-expanded bytes directly.
            let bytes = {
                let mut blob = self
                    .state
                    .open_blob("definition.json", state::contracts::BlobMode::Read)
                    .map_err(|error| RunError::Message(error.to_string()))?;
                let mut bytes = Vec::new();
                use std::io::Read;
                blob.read_to_end(&mut bytes)
                    .map_err(|error| RunError::Message(error.to_string()))?;
                bytes
            };
            StaticDefinition::from_expanded_bytes(
                &bytes,
                self.model_override.as_deref(),
                self.runtime_config.default_model.as_deref(),
            )
            .map_err(|error| RunError::Message(error.to_string()))?
        } else {
            return Err(RunError::Message(format!(
                "gremlin {}: definition snapshot is missing",
                self.id
            )));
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
    ) -> Result<(Client, HashMap<String, String>), RunError> {
        // An unusable client must not abort a run: the state directory, the
        // workspace and the artifacts all have to exist before any stage can
        // run, and failing here would leave the operator with no run at all to
        // debug. `cmd/true` is the harness's own no-op client, so a bad spec
        // degrades to a run that does nothing rather than one that never starts,
        // while the definition's
        // declared `default_model` stays on record in `state.json`.
        let client = Client::from_uri(definition.default_model.clone()).unwrap_or_else(|_| {
            Client::parse("cmd/true").expect("'cmd/true' is always a valid model spec")
        });

        if register_inputs {
            register_stage_inputs(
                self.state.store_ref(),
                &definition.bootstrap,
                &self.stage_inputs,
            )
            .await;
        }

        let state_dir = self.state.state_dir();
        let env = resolve_env(
            bootstrap_script(&definition.bootstrap),
            self.id.as_str(),
            &self.project_root,
            self.workdir.as_ref().map(|w| w.path()),
            &state_dir,
            &self.runtime_config.base_process_env,
            &self.stage_inputs,
        )?;
        Ok((client, env))
    }

    #[allow(clippy::too_many_arguments)]
    fn install_runtime(
        &mut self,
        mut definition: StaticDefinition,
        loop_iter: String,
        resume_cursor: Option<Value>,
        resume_from: Option<&str>,
        client: Client,
        env: HashMap<String, String>,
    ) {
        // Nothing below this line can fail, so this is the commit point.
        let default_model = definition.default_model.to_string();
        if let Some(name) = resume_from {
            definition.goto(name);
        }
        self.definition = Box::new(definition);
        self.loop_iter = loop_iter;
        self.resume_cursor = resume_cursor;
        self.native_definition = None;
        self.client = client;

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

        // The model label is only knowable once the definition is loaded; the
        // initial write left it blank and this is the patch that fills it in.
        let mut fields = Map::new();
        fields.insert("model".to_string(), Value::String(default_model));
        self.state.patch(&[], &fields);
    }
}
