use std::path::Path;
use std::sync::Arc;

use indexmap::IndexMap;
use serde_json::{Map, Value};

use super::{
    inherit, validate_gremlin_id, Gremlin, GremlinId, InactiveRunClaim, RewindSeed, WorkDir,
};
use crate::clients::client::Client;
use crate::config;
use crate::definition::{GremlinDefinition, StaticDefinition};
use crate::executor::state;
use crate::executor::state::contracts::{CheckpointWrite, StateError, StateStore, FINISHED_MARKER};
use crate::executor::{str_field, RunError};
use crate::model_uri::ModelURI;

impl Gremlin {
    /// Compute the complete child model scope before fork commands can run.
    pub(in crate::executor) fn parallel_child_scope(&self, usage_scope: &str) -> String {
        let checkpoint = super::raw_checkpoint(self.state.as_ref());
        let prefix = super::scalar_string(checkpoint.get("model_stage_prefix"));
        crate::executor::stage_boundary::stage_key(&prefix, usage_scope)
    }

    pub(super) async fn select_child_inputs(
        store: &super::ArtifactReader<'_>,
        requested: &[String],
    ) -> Result<Vec<String>, RunError> {
        let registered = store.keys().await;
        if requested.is_empty() {
            return Ok(registered);
        }
        for key in requested {
            if !registered.contains(key) {
                return Err(RunError::Message(format!(
                    "rewind seed artifact is not registered: {key}"
                )));
            }
        }
        Ok(requested.to_vec())
    }

    #[cfg(test)]
    pub(in crate::executor) async fn assert_registered_inputs(&self, expected: &[&str]) {
        let mut actual = crate::executor::gremlin::ArtifactReader::new(self.state.as_ref())
            .keys()
            .await;
        actual.sort();
        assert_eq!(actual, expected);
    }

    /// Admit a fresh, unregistered child on its retained backing under its claim.
    pub(in crate::executor) fn admit_fresh_child_claimed(
        &mut self,
        claim: &InactiveRunClaim,
        model_stage_prefix: &str,
        seed: Option<&RewindSeed>,
    ) -> Result<(), RunError> {
        if claim.id() != self.id.as_str() {
            return Err(RunError::Message(format!(
                "fresh child claim identity mismatch: worker {}, claim {}",
                self.id,
                claim.id()
            )));
        }
        let store = self.state.as_ref();
        store
            .recover_checkpoint()
            .map_err(|error| RunError::Message(error.to_string()))?;
        let checkpoint = store.read_checkpoint()?;
        let mut candidate = checkpoint.decode_object()?;
        if candidate.get("id").and_then(Value::as_str) != Some(self.id.as_str())
            || candidate.get("status").and_then(Value::as_str) != Some("running")
        {
            return Err(RunError::Message(
                "fresh child checkpoint identity or running status mismatch".into(),
            ));
        }
        let alias_present = state::definition_alias_present(store)?;
        if candidate.contains_key("definition_revision") || alias_present {
            self.selected_definition_bytes(&candidate)
                .map_err(RunError::Message)?;
        }
        candidate.insert("parallel_admitted".into(), Value::Bool(seed.is_none()));
        candidate.insert(
            "model_stage_prefix".into(),
            Value::String(model_stage_prefix.to_owned()),
        );
        let bytes = serde_json::to_vec(&candidate).map_err(StateError::from)?;
        match store.replace_checkpoint(checkpoint.version(), &bytes)? {
            CheckpointWrite::Applied => Ok(()),
            CheckpointWrite::Conflict => Err(RunError::Message(
                "fresh child admission conflict: checkpoint changed".into(),
            )),
        }
    }

    /// Fork a child gremlin: copy artifacts, create a workspace, and seed a
    /// fresh `state.json` carrying the child's identity.
    ///
    /// `child_definition_path` is the branch's hermetic `definition.json`; pass
    /// `None` to inherit the parent's persisted `definition_path`.
    ///
    /// When `effective_model` is `Some`, the child's provider is mutated via
    /// [`GremlinDefinition::with_model`] so `default_model()` reflects
    /// the override, and the child also stores it as its inherited
    /// `enclosing_model` so it is consulted before profile
    /// `model-by-stage` resolution during dispatch.
    ///
    /// Fork creates the child state directory, copies artifacts, seeds the
    /// registry, and writes an initial state.json. It does **not** populate
    /// the child workspace — call [`run_fork_cmds`] afterwards.
    #[allow(clippy::too_many_arguments)]
    pub async fn fork(
        &self,
        child_id: &str,
        parent_id: &str,
        group_name: &str,
        child_key: &str,
        child_definition_path: Option<&Path>,
        child_provider: Box<dyn GremlinDefinition>,
        effective_model: Option<&ModelURI>,
    ) -> Result<Gremlin, RunError> {
        self.fork_with_context(
            child_id,
            parent_id,
            group_name,
            child_key,
            child_definition_path,
            child_provider,
            effective_model,
            self.enclosing_task_models.as_ref(),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn fork_with_context(
        &self,
        child_id: &str,
        parent_id: &str,
        group_name: &str,
        child_key: &str,
        child_definition_path: Option<&Path>,
        child_provider: Box<dyn GremlinDefinition>,
        effective_model: Option<&ModelURI>,
        enclosing_task_models: Option<&IndexMap<String, String>>,
    ) -> Result<Gremlin, RunError> {
        log::debug!(
            "fork: child_id={child_id}, parent_id={parent_id}, group_name={group_name}, child_key={child_key}"
        );
        let child_gremlin_id = Self::validate_fork_id(child_id, parent_id)?;

        // Allow effective_model mutation via with_model.
        let mut child_provider = child_provider;
        let effective_model = self.select_fork_model(child_provider.as_mut(), effective_model)?;

        let child_workdir = self.create_child_workspace(&child_gremlin_id)?;
        let child_workdir_str = child_workdir.path().to_string_lossy().into_owned();

        let child_state = self
            .write_fork_state(
                &child_gremlin_id,
                parent_id,
                group_name,
                child_key,
                child_definition_path,
                child_workdir_str,
                effective_model,
                enclosing_task_models,
            )
            .await?;
        Self::persist_fork_snapshot(
            child_state.as_ref(),
            child_provider.as_ref(),
            &child_workdir,
        )
        .await?;

        log::debug!("fork: child {child_id} ready (parent {parent_id})");

        let scratchpad = super::scratchpad(
            &child_gremlin_id,
            matches!(&self.scratchpad, WorkDir::Temp(_)),
        )
        .map_err(|error| {
            RunError::Message(format!("failed to allocate child scratchpad: {error}"))
        })?;
        Ok(Gremlin {
            scratchpad,
            session_access: Default::default(),
            id: child_gremlin_id,
            definition_path: child_definition_path
                .map(Path::to_path_buf)
                .or_else(|| self.definition_path.clone()),
            model_override: self.model_override.clone(),
            definition: child_provider,
            workdir: Some(child_workdir),
            project_root: self.project_root.clone(),
            state: child_state,
            env: self.env.clone(),
            scripts: self.scripts.clone(),
            loop_iter: self.loop_iter.clone(),
            // A child inherits the parent's source values: its bootstrap binds
            // the same inputs the parent launched with.
            stage_inputs: self.stage_inputs.clone(),
            runtime_config: self.runtime_config.clone(),
            cancel_token: self.cancel_token.clone(),
            background_commands: None,
            interactive_sessions: None,
            is_daemon_run: false,
            execution_inputs: self.execution_inputs.clone(),
            clean_cmds: self.clean_cmds.clone(),
            enclosing_task_models: enclosing_task_models.cloned(),
            enclosing_model: effective_model.cloned(),
            extra_sandbox_roots: self.extra_sandbox_roots.clone(),
            native_definition: None,
            accounting: Default::default(),
            run_log: None,
            resume_cursor: None,
        })
    }

    fn create_child_workspace(&self, child_gremlin_id: &GremlinId) -> Result<WorkDir, RunError> {
        // Give each fork a fresh workdir so fork commands never see
        // stale state from a prior run (e.g. leftover git worktree
        // metadata after a bail and cleanup).
        let child_workdir = match &self.workdir {
            Some(WorkDir::Temp(_)) => {
                let temp = tempfile::TempDir::new().map_err(|e| {
                    RunError::Message(format!("failed to create temp child workdir: {e}"))
                })?;
                WorkDir::Temp(temp)
            }
            _ => {
                let path = config::work_root().join(format!(
                    "{}-{}",
                    child_gremlin_id.as_str(),
                    state::token_hex(4)
                ));
                std::fs::create_dir_all(&path).map_err(|e| {
                    RunError::Message(format!(
                        "failed to create child workdir {}: {e}",
                        path.display()
                    ))
                })?;
                WorkDir::Persistent(path)
            }
        };
        Ok(child_workdir)
    }

    fn validate_fork_id(child_id: &str, parent_id: &str) -> Result<GremlinId, RunError> {
        let child_gremlin_id = validate_gremlin_id(child_id).map_err(RunError::Message)?;

        // Reject accidental `-` vs `.` confusion: `parent-0001` conflicts
        // with the parent's attempt naming scheme, unlike `parent.0001`.
        if !parent_id.is_empty() {
            let parent_prefix = format!("{parent_id}-");
            if let Some(suffix) = child_id.strip_prefix(&parent_prefix) {
                if suffix.len() == 4 && suffix.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(RunError::Message(format!(
                        "child id {child_id:?} conflicts with parent {parent_id:?} attempt naming",
                    )));
                }
            }
        }
        Ok(child_gremlin_id)
    }

    fn select_fork_model<'a>(
        &self,
        child_provider: &mut dyn GremlinDefinition,
        effective_model: Option<&'a ModelURI>,
    ) -> Result<Option<&'a ModelURI>, RunError> {
        let effective_model = if let Some(selection) = &self.runtime_config.resolved_model_selection
        {
            let definition = child_provider
                .as_any_mut()
                .and_then(|value| value.downcast_mut::<StaticDefinition>())
                .ok_or_else(|| {
                    RunError::Message(
                        "cannot apply resolved model selection to unsupported child definition; expected StaticDefinition".into(),
                    )
                })?;
            definition
                .apply_resolved_model_selection(selection.clone())
                .map_err(|error| RunError::Message(error.to_string()))?;
            None
        } else {
            effective_model
        };
        if let Some(model_spec) = effective_model {
            Client::from_uri(model_spec.clone()).map_err(|e| {
                RunError::Message(format!("invalid model spec '{model_spec}': {e}"))
            })?;
            child_provider.with_model(model_spec);
        }
        Ok(effective_model)
    }

    #[allow(clippy::too_many_arguments)]
    async fn write_fork_state(
        &self,
        child_gremlin_id: &GremlinId,
        parent_id: &str,
        group_name: &str,
        child_key: &str,
        child_definition_path: Option<&Path>,
        child_workdir_str: String,
        effective_model: Option<&ModelURI>,
        enclosing_task_models: Option<&IndexMap<String, String>>,
    ) -> Result<Arc<dyn StateStore + Send + Sync>, RunError> {
        // Invalidate completion before copying bindings; initialize the child below.
        let forked_store = crate::executor::gremlin::prepare_binding_namespace(
            self.state.as_ref(),
            child_gremlin_id.as_str(),
            FINISHED_MARKER,
        )
        .await
        .map_err(|error| RunError::Message(error.to_string()))?;

        let parent = super::raw_checkpoint(self.state.as_ref());
        let mut child = Map::new();
        for (name, default) in [
            ("attempt", Value::String(String::new())),
            ("kind", Value::String(String::new())),
            ("project_root", Value::String(String::new())),
            ("started_at", Value::String(String::new())),
            ("description", Value::String(String::new())),
            ("parent_id", Value::String(String::new())),
            ("definition_args", Value::Array(Vec::new())),
            ("model", Value::String(String::new())),
            ("definition_path", Value::String(String::new())),
            ("stage_inputs", Value::Object(Map::new())),
            ("metadata", Value::Object(Map::new())),
            ("group_name", Value::String(String::new())),
            ("child_key", Value::String(String::new())),
        ] {
            child.insert(
                name.to_string(),
                parent.get(name).cloned().unwrap_or(default),
            );
        }

        // A fresh branch has its own complete publication timeline; inherited
        // parent artifacts are its bootstrap inputs, not branch publications.
        child.insert(
            "parallel_loop_iter".into(),
            Value::String(self.loop_iter.clone()),
        );
        Self::initialize_progress(&mut child);
        child.insert(
            "id".to_string(),
            Value::String(child_gremlin_id.to_string()),
        );
        child.insert(
            "parent_id".to_string(),
            Value::String(inherit(parent_id, &parent, "parent_id")),
        );
        child.insert(
            "group_name".to_string(),
            Value::String(inherit(group_name, &parent, "group_name")),
        );
        child.insert(
            "child_key".to_string(),
            Value::String(inherit(child_key, &parent, "child_key")),
        );
        child.insert(
            "definition_path".to_string(),
            Value::String(match child_definition_path {
                Some(path) => path.to_string_lossy().into_owned(),
                None => str_field(&parent, "definition_path"),
            }),
        );
        // Always write the child's own workspace path.
        child.insert("workdir".to_string(), Value::String(child_workdir_str));

        child.insert("status".to_string(), Value::String("running".to_string()));
        child.insert("pid".to_string(), Value::Null);
        child.insert("exit_code".to_string(), Value::Null);

        // ID-based resume must retain the child's enclosing selection context:
        // replacing its fallback must not erase composite/task-model precedence.
        child.insert(
            "model_selection_profile".into(),
            parent
                .get("model_selection_profile")
                .cloned()
                .unwrap_or_else(|| Value::String(str_field(&parent, "model_override"))),
        );
        child.insert(
            "enclosing_model".into(),
            effective_model
                .map(|model| Value::String(model.to_string()))
                .unwrap_or(Value::Null),
        );
        child.insert(
            "enclosing_task_models".into(),
            serde_json::to_value(enclosing_task_models)
                .map_err(|e| RunError::Message(e.to_string()))?,
        );

        {
            let initialization = forked_store
                .begin_initialization()
                .map_err(|e| RunError::Message(format!("failed to write child state: {e}")))?;
            if let Ok(destination) = initialization
                .read_checkpoint()
                .and_then(|snapshot| snapshot.decode_object())
            {
                for field in ["definition_revision", "definition_history"] {
                    if let Some(value) = destination.get(field).filter(|value| !value.is_null()) {
                        child.insert(field.into(), value.clone());
                    }
                }
            }
            let bytes = serde_json::to_vec(&child)
                .map_err(|e| RunError::Message(format!("failed to write child state: {e}")))?;
            initialization
                .install(&bytes)
                .map_err(|e| RunError::Message(format!("failed to write child state: {e}")))?;
        }
        let forked_store: Box<dyn StateStore + Send + Sync> = forked_store;
        Ok(Arc::from(forked_store))
    }

    async fn persist_fork_snapshot(
        child_state: &(dyn StateStore + Send + Sync),
        child_provider: &dyn GremlinDefinition,
        child_workdir: &WorkDir,
    ) -> Result<(), RunError> {
        // A resumable child needs its branch-local program, not the parent's
        // snapshot: otherwise --model could reload stages outside this branch.
        // Ephemeral/native children retain their live provider instead.
        if matches!(child_workdir, WorkDir::Persistent(_)) {
            let snapshot = child_provider.serialize().map_err(|e| {
                RunError::Message(format!("failed to serialize child definition: {e}"))
            })?;
            let mut expanded: Value =
                serde_json::from_slice(&snapshot).map_err(|e| RunError::Message(e.to_string()))?;
            let mut inherited_inputs = Self::select_child_inputs(
                &crate::executor::gremlin::ArtifactReader::new(child_state),
                &[],
            )
            .await?;
            inherited_inputs.sort();
            expanded["inherited_artifact_inputs"] = serde_json::to_value(inherited_inputs)
                .map_err(|e| RunError::Message(e.to_string()))?;
            let snapshot =
                serde_json::to_vec(&expanded).map_err(|e| RunError::Message(e.to_string()))?;
            super::publication::initialize(child_state, &snapshot).map_err(RunError::Message)?;
        }
        Ok(())
    }
}
