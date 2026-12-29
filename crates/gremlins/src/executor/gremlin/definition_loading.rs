use std::collections::HashMap;

use serde_json::Value;

use super::{bootstrap_script, register_stage_inputs, resolve_env, Gremlin};
use crate::definition::{GremlinDefinition, StaticDefinition};
use crate::executor::RunError;

impl Gremlin {
    pub(super) fn load_runtime_definition(
        &self,
        resume_cursor: Option<&Value>,
    ) -> Result<Box<dyn GremlinDefinition>, RunError> {
        let native = self.native_definition.clone();
        let mut definition = if let Some(live) = &native {
            live.reload_keeping_native_checks()
                .map_err(|error| RunError::Message(error.to_string()))?
        } else {
            // Parse the committed hermetic snapshot's already-expanded bytes.
            let bytes = self.read_snapshot()?;
            StaticDefinition::from_expanded_bytes(&bytes)
                .map_err(|error| RunError::Message(error.to_string()))?
        };

        if let Some(cursor) = resume_cursor {
            definition
                .validate_resume_cursor(cursor)
                .map_err(RunError::Message)?;
        }

        // Persist the loaded definition's path so `definition.path()` still
        // names the definition this run used, even when it was loaded from the
        // hermetic snapshot blob.
        if let Some(path) = &self.definition_path {
            definition.path = path.clone();
        }
        Ok(Box::new(definition))
    }

    pub(super) async fn resolve_runtime_inputs(
        &self,
        definition: &dyn GremlinDefinition,
        register_inputs: bool,
        bin: &std::path::Path,
    ) -> Result<HashMap<String, String>, RunError> {
        if register_inputs {
            register_stage_inputs(
                self.state.as_ref(),
                definition.bootstrap(),
                &self.stage_inputs,
            )
            .await?;
        }

        let env = resolve_env(
            bootstrap_script(definition.bootstrap()),
            self.id.as_str(),
            &self.project_root,
            self.workdir.as_ref().map(|w| w.path()),
            &self.runtime_config.base_process_env,
            &self.stage_inputs,
            bin,
        )?;
        Ok(env)
    }

    pub(super) fn install_runtime(
        &mut self,
        mut definition: Box<dyn GremlinDefinition>,
        loop_iter: String,
        resume_cursor: Option<Value>,
        resume_from: Option<&str>,
        env: HashMap<String, String>,
    ) {
        // Nothing below this line can fail, so this is the commit point.
        let default_model = definition
            .default_model()
            .map(ToString::to_string)
            .unwrap_or_default();
        if let Some(name) = resume_from {
            definition.goto(name);
        }
        self.definition = definition;
        self.loop_iter = loop_iter;
        self.resume_cursor = resume_cursor;
        self.native_definition = None;

        // Populate clean commands from the definition if not already set
        // (forked children inherit them from the parent).
        if self.clean_cmds.is_empty() {
            let cmds = self.clean_cmds();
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
