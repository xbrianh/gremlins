use super::checkpoint_edit::{edit_checkpoint, Change};
use std::path::Path;
use std::sync::Arc;

use serde_json::{Map, Value};

use super::str_field;
use super::{inherit, validate_gremlin_id, Gremlin, GremlinId, RewindSeed, WorkDir};
use crate::definition::GremlinDefinition;
use crate::executor::RunError;
use gremlins_state::contracts::{CheckpointWrite, StateError, StateStore};

impl Gremlin {
    /// Compute the complete child model scope before fork commands can run.
    pub(in crate::executor) async fn parallel_child_scope(
        &self,
        usage_scope: &str,
    ) -> Result<String, RunError> {
        let checkpoint = super::strict_checkpoint(self.state.as_ref()).await?;
        let prefix = super::scalar_string(checkpoint.get("model_stage_prefix"));
        Ok(crate::executor::stage_boundary::stage_key(
            &prefix,
            usage_scope,
        ))
    }

    pub(super) async fn select_child_inputs(
        store: &super::ArtifactReader<'_>,
        requested: &[String],
    ) -> Result<Vec<String>, RunError> {
        let registered = store
            .keys()
            .await
            .map_err(|error| RunError::Message(error.to_string()))?;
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
            .await
            .unwrap();
        actual.sort();
        assert_eq!(actual, expected);
    }

    /// Admit a fresh, unregistered child on its retained backing.
    pub(in crate::executor) async fn admit_fresh_child(
        &mut self,
        model_stage_prefix: &str,
        seed: Option<&RewindSeed>,
    ) -> Result<(), RunError> {
        edit_checkpoint(self.state.as_ref(), |tree| {
            tree.insert("parallel_admitted".into(), Value::Bool(seed.is_none()));
            tree.insert(
                "model_stage_prefix".into(),
                Value::String(model_stage_prefix.to_owned()),
            );
            Ok::<_, RunError>(Change::Write(()))
        })
        .await
    }

    /// Construct child `child_id`: copy artifacts, create a workspace, and seed
    /// a fresh `state.json`. The caller holds the child's ID lock through setup
    /// and registration.
    ///
    /// `child_definition_path` is the branch's hermetic `definition.json`; pass
    /// `None` to inherit the parent's persisted `definition_path`.
    ///
    /// Construction creates the child state directory, copies artifacts, seeds
    /// inherited artifact keys, and writes initial state and the definition snapshot.
    /// It does **not** populate the child workspace; the caller runs fork
    /// commands afterwards, then admits and optionally seeds a rewind before
    /// registration.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::executor) async fn fork_with_context(
        &self,
        child_id: &str,
        parent_id: &str,
        group_name: &str,
        child_key: &str,
        child_definition_path: Option<&Path>,
        child_provider: Box<dyn GremlinDefinition>,
    ) -> Result<Gremlin, RunError> {
        log::debug!(
            "fork: child_id={child_id}, parent_id={parent_id}, group_name={group_name}, child_key={child_key}"
        );
        let child_gremlin_id = Self::validate_fork_id(child_id, parent_id)?;

        let destination_key = super::discovery::first_key(child_id);
        let scratchpad = super::scratchpad(&child_gremlin_id, self.work_root.path());
        let child_workdir = self.create_child_workspace(&child_gremlin_id)?;
        let child_state = match self
            .write_fork_state(
                &child_gremlin_id,
                &destination_key,
                parent_id,
                group_name,
                child_key,
                child_definition_path,
                &child_workdir,
                child_provider.as_ref(),
            )
            .await
        {
            Ok(store) => store,
            Err(failure) => {
                self.cleanup_failed_fork(
                    &child_gremlin_id,
                    &destination_key,
                    &child_workdir,
                    failure.backing,
                )
                .await;
                return Err(failure.error);
            }
        };

        log::debug!("fork: child {child_id} ready (parent {parent_id})");
        let child = Gremlin {
            scratchpad,
            session_access: Default::default(),
            id: child_gremlin_id,
            definition_path: child_definition_path
                .map(Path::to_path_buf)
                .or_else(|| self.definition_path.clone()),
            definition: child_provider,
            workdir: Some(child_workdir),
            project_root: self.project_root.clone(),
            state: child_state,
            location: (self.location.0.clone(), destination_key),
            work_root: self.work_root.clone(),
            env: self.env.clone(),
            scripts: self.scripts.clone(),
            loop_iter: self.loop_iter.clone(),
            // A child inherits the parent's source values: its bootstrap binds
            // the same inputs the parent launched with.
            stage_inputs: self.stage_inputs.clone(),
            runtime_config: self.runtime_config.clone(),
            cancel_token: self.cancel_token.clone(),
            jobs: None,
            turn_notice_receipts: Default::default(),
            interactive_sessions: None,
            is_daemon_run: false,
            execution_inputs: self.execution_inputs.clone(),
            clean_cmds: self.clean_cmds.clone(),
            extra_sandbox_roots: self.extra_sandbox_roots.clone(),
            native_definition: None,
            accounting: Default::default(),
            run_log: None,
            invocation_cleanup: Default::default(),
            resume_cursor: None,
        };
        Ok(child)
    }

    async fn cleanup_failed_fork(
        &self,
        id: &GremlinId,
        destination_key: &str,
        workdir: &WorkDir,
        backing: Option<FailedForkBacking>,
    ) {
        workdir.remove_workspace();
        if let Some(proposed) = backing {
            super::discovery::remove_exact(&self.location.0, destination_key, id, Some(&proposed))
                .await;
        }
    }

    fn create_child_workspace(&self, child_gremlin_id: &GremlinId) -> Result<WorkDir, RunError> {
        // Give each fork a fresh workdir so fork commands never see
        // stale state from a prior run (e.g. leftover git worktree
        // metadata after a bail and cleanup).
        let path = self.work_root.path().join(format!(
            "{}-{}",
            child_gremlin_id.as_str(),
            crate::core::entropy::token_hex(4)
        ));
        std::fs::create_dir_all(&path).map_err(|error| {
            RunError::Message(format!(
                "failed to create child workdir {}: {error}",
                path.display()
            ))
        })?;
        Ok(WorkDir(path))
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

    #[allow(clippy::too_many_arguments)]
    async fn write_fork_state(
        &self,
        child_gremlin_id: &GremlinId,
        destination_key: &str,
        parent_id: &str,
        group_name: &str,
        child_key: &str,
        child_definition_path: Option<&Path>,
        child_workdir: &WorkDir,
        child_provider: &dyn GremlinDefinition,
    ) -> Result<Arc<dyn StateStore + Send + Sync>, ForkStateError> {
        let parent = self
            .state
            .read_checkpoint()
            .await
            .and_then(|snapshot| snapshot.decode_object())
            .map_err(|error| {
                RunError::Message(format!("failed to read parent state for fork: {error}"))
            })?;
        let inherited = super::artifact_reads::listed_keys(&parent).map_err(RunError::from)?;
        let definition = Self::prepare_fork_snapshot(child_provider, &inherited)?;

        let mut child = Map::new();
        for (name, default) in [
            ("attempt", Value::String(String::new())),
            ("kind", Value::String(String::new())),
            ("project", Value::String(String::new())),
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
        super::artifact_reads::set_listed_keys(&mut child, inherited);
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
        child.insert(
            "workdir".to_string(),
            Value::String(child_workdir.path().to_string_lossy().into_owned()),
        );

        child.insert("status".to_string(), Value::String("running".to_string()));
        child.insert("pid".to_string(), Value::Null);
        child.insert("exit_code".to_string(), Value::Null);

        let failed = |e: &dyn std::fmt::Display| {
            RunError::Message(format!("failed to write child state: {e}"))
        };
        self.clear_child_completion(destination_key).await?;
        let forked_store = crate::executor::gremlin::prepare_binding_namespace(
            self.state.as_ref(),
            destination_key,
        )
        .await
        .map_err(|error| RunError::Message(error.to_string()))?;
        let existing = match forked_store.read_checkpoint().await {
            Ok(snapshot) => Some(snapshot),
            Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(failed(&error).into()),
        };
        if let Some(snapshot) = &existing {
            let previous = snapshot.decode_object().map_err(|error| failed(&error))?;
            if let Some(closed) = previous.get("closed") {
                child.insert("closed".into(), closed.clone());
            }
        }
        let bytes = serde_json::to_vec(&child).map_err(|e| failed(&e))?;
        let summary = crate::executor::gremlin::checkpoint_summary(&child);
        if let Some(existing) = existing {
            if let Some(definition) = &definition {
                super::snapshot::recreate(forked_store.as_ref(), definition)
                    .await
                    .map_err(RunError::from)?;
            }
            match forked_store
                .replace_checkpoint(existing.version().clone(), bytes.to_vec(), &summary)
                .await
            {
                Ok(CheckpointWrite::Applied) => {}
                Ok(CheckpointWrite::Conflict) => {
                    return Err(failed(&"checkpoint changed during fork").into());
                }
                Err(error) => return Err(failed(&error).into()),
            }
        } else {
            match forked_store
                .create_checkpoint(bytes.to_vec(), &summary)
                .await
            {
                Ok(CheckpointWrite::Conflict) => {
                    return Err(failed(&"checkpoint changed during fork").into());
                }
                Err(error) => {
                    return Err(ForkStateError {
                        error: failed(&error),
                        backing: Some(child),
                    });
                }
                Ok(CheckpointWrite::Applied) => {}
            }
            if let Some(definition) = &definition {
                if let Err(error) =
                    super::snapshot::recreate(forked_store.as_ref(), definition).await
                {
                    return Err(ForkStateError {
                        error: error.into(),
                        backing: Some(child),
                    });
                }
            }
        }
        let forked_store: Box<dyn StateStore + Send + Sync> = forked_store;
        Ok(Arc::from(forked_store))
    }

    async fn clear_child_completion(&self, destination_key: &str) -> Result<(), RunError> {
        let store = match self.location.0.open(destination_key).await {
            Ok(store) => store,
            Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        };
        match store.read_checkpoint().await {
            Ok(_) => {}
            Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        }
        edit_checkpoint(store.as_ref(), |checkpoint| {
            checkpoint.remove("finished");
            Ok::<_, RunError>(Change::Write(()))
        })
        .await
    }

    fn prepare_fork_snapshot(
        child_provider: &dyn GremlinDefinition,
        inherited: &std::collections::BTreeSet<String>,
    ) -> Result<Option<Vec<u8>>, RunError> {
        if child_provider
            .stages()
            .iter()
            .any(|stage| stage.native_check_stage().is_some())
        {
            return Ok(None);
        }
        let snapshot = child_provider
            .serialize()
            .map_err(|e| RunError::Message(format!("failed to serialize child definition: {e}")))?;
        let mut expanded: Value =
            serde_json::from_slice(&snapshot).map_err(|e| RunError::Message(e.to_string()))?;
        expanded["inherited_artifact_inputs"] =
            serde_json::to_value(inherited).map_err(|e| RunError::Message(e.to_string()))?;
        serde_json::to_vec(&expanded)
            .map(Some)
            .map_err(|e| RunError::Message(e.to_string()))
    }
}

type FailedForkBacking = Map<String, Value>;

struct ForkStateError {
    error: RunError,
    backing: Option<FailedForkBacking>,
}

impl From<RunError> for ForkStateError {
    fn from(error: RunError) -> Self {
        Self {
            error,
            backing: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::definition::StaticDefinition;
    use crate::executor::test_harness::GremlinBuilder;

    #[tokio::test]
    async fn retried_child_is_not_finished_when_staging_fails() {
        let (_sandbox, parent) = GremlinBuilder::new([]).build().await;
        let child_id = "gr-test.child";
        let child = parent
            .fork_with_context(
                child_id,
                parent.id().as_str(),
                "group",
                "child",
                None,
                Box::new(StaticDefinition::stub()),
            )
            .await
            .unwrap();
        edit_checkpoint(child.state.as_ref(), |checkpoint| {
            checkpoint.insert("finished".into(), Value::Bool(true));
            Ok::<_, StateError>(Change::Write(()))
        })
        .await
        .unwrap();

        let _failure = child.fail_next_staging();
        let result = parent
            .fork_with_context(
                child_id,
                parent.id().as_str(),
                "group",
                "child",
                None,
                Box::new(StaticDefinition::stub()),
            )
            .await;
        assert!(result.is_err());
        let checkpoint = child
            .state
            .read_checkpoint()
            .await
            .unwrap()
            .decode_object()
            .unwrap();
        assert!(!checkpoint.contains_key("finished"));
    }
}
