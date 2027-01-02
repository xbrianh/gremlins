use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::{Map, Value};

use super::{
    project_root_for, validate_gremlin_id, Gremlin, GremlinConfig, GremlinId, RuntimeConfig,
    WorkDir, WorkRoot,
};
use crate::clients::client::Client as ModelClient;
use crate::clients::execution_input::InputRegistry;
use crate::config;
use crate::definition::{ChatDefinition, StaticDefinition};
use crate::executor::RunError;
use crate::model_uri::ModelURI;
use gremlins_state::contracts::StateStore;

use crate::events::RunLogLevel;
use crate::executor::supervisor::run_registry::{IdLock, RunRegistry};

/// An initialized worker that still holds its run's ID lock until registration.
pub(in crate::executor) struct PreparedPipeline {
    gremlin: Gremlin,
    lock: Arc<IdLock>,
}

/// Only successful options publication makes a pipeline ready for admission.
pub(in crate::executor) struct ReadyPipeline {
    prepared: PreparedPipeline,
}

impl std::fmt::Debug for PreparedPipeline {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PreparedPipeline")
            .field("id", &self.gremlin.id())
            .finish_non_exhaustive()
    }
}

impl PreparedPipeline {
    pub(in crate::executor) async fn save_options(
        self,
        command: &str,
        level: Option<RunLogLevel>,
    ) -> Result<ReadyPipeline, (Box<Self>, gremlins_state::contracts::StateError)> {
        let saved = gremlins_state::contracts::storage_work_scope(
            self.lock.clone(),
            self.gremlin.save_launch_options(command, level),
        )
        .await;
        match saved {
            Ok(()) => Ok(ReadyPipeline { prepared: self }),
            Err(error) => Err((Box::new(self), error)),
        }
    }

    pub(in crate::executor) async fn cleanup_failed_options(self) {
        let Self { gremlin, lock } = self;
        gremlins_state::contracts::storage_work_scope(lock, gremlin.clean(true)).await;
    }
}

impl ReadyPipeline {
    pub(in crate::executor) fn into_parts(self) -> (Gremlin, Arc<IdLock>) {
        (self.prepared.gremlin, self.prepared.lock)
    }
}

impl Gremlin {
    /// Create chat `id`. The caller holds its ID lock through registration.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::executor) async fn init_chat(
        id: &str,
        default_model: &ModelURI,
        _system_prompt: &str,
        project_root: &Path,
        env: &HashMap<String, String>,
        cfg: Arc<config::Config>,
        project: &str,
    ) -> Result<Gremlin, String> {
        let gremlin_id = validate_gremlin_id(id).map_err(|e| format!("invalid id: {e}"))?;
        Self::initialize_chat_worker(gremlin_id, default_model, project_root, env, cfg, project)
            .await
    }

    async fn initialize_chat_worker(
        gremlin_id: GremlinId,
        default_model: &ModelURI,
        project_root: &Path,
        env: &HashMap<String, String>,
        cfg: Arc<config::Config>,
        project: &str,
    ) -> Result<Gremlin, String> {
        ModelClient::from_uri(default_model.clone())
            .map_err(|e| format!("invalid default model '{default_model}': {e}"))?;
        Self::create_chat_worker(gremlin_id, default_model, project_root, env, cfg, project).await
    }

    async fn create_chat_worker(
        gremlin_id: GremlinId,
        default_model: &ModelURI,
        project_root: &Path,
        env: &HashMap<String, String>,
        cfg: Arc<config::Config>,
        project: &str,
    ) -> Result<Gremlin, String> {
        let project_root = project_root.to_path_buf();

        // Create the selected backing with the complete initial checkpoint.
        let mut initial: Map<String, Value> = serde_json::json!({
            "id": gremlin_id.as_str(),
            "kind": "chat",
            "project": project,
            "project_root": project_root.to_string_lossy(),
            "workdir": "",
            "status": "running",
            "started_at": crate::core::clock::now_stamp(),
            "model": default_model.to_string(),
            "stage": "chat",
            "pid": std::process::id(),
            "pid_recorded_at": crate::core::clock::now_stamp(),
            "attempt": "",
            "exit_code": null,
            "definition_path": "",
            "description": "",
            "parent_id": "",
            "definition_args": [],
            "stage_inputs": {},
            "group_name": "",
            "child_key": "",
            "metadata": {},
        })
        .as_object()
        .unwrap()
        .clone();

        Gremlin::initialize_progress(&mut initial);
        let work_root = WorkRoot::Persistent(config::work_root());
        let scratchpad = super::scratchpad(&gremlin_id, work_root.path());
        let namespace = crate::executor::gremlin::namespace();
        let key = super::discovery::first_key(gremlin_id.as_str());
        let state = create_initial_state(&namespace, &key, &initial)
            .await
            .map_err(|e| format!("failed to write state: {e}"))?;

        Self::assemble_chat(
            gremlin_id,
            default_model,
            project_root,
            env,
            cfg,
            state,
            (namespace, key),
            work_root,
            scratchpad,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn assemble_chat(
        gremlin_id: GremlinId,
        default_model: &ModelURI,
        project_root: PathBuf,
        env: &HashMap<String, String>,
        cfg: Arc<config::Config>,
        state: Arc<dyn StateStore + Send + Sync>,
        location: (gremlins_state::Namespace, String),
        work_root: WorkRoot,
        scratchpad: WorkDir,
    ) -> Result<Gremlin, String> {
        // Chat definitions are never serialized — skip the definition.json blob.

        let runtime_config = RuntimeConfig::snapshot(cfg);

        Ok(Gremlin {
            id: gremlin_id,
            definition_path: None,
            definition: Box::new(ChatDefinition::new(
                "chat".to_string(),
                PathBuf::from("."),
                default_model.clone(),
            )),
            workdir: None,
            scratchpad,
            project_root,
            state,
            location,
            work_root,
            env: env.clone(),
            scripts: None,
            loop_iter: "1".to_string(),
            stage_inputs: HashMap::new(),
            runtime_config,
            cancel_token: None,
            jobs: Some(crate::clients::tools::JobTable::new()),
            turn_notice_receipts: Default::default(),
            interactive_sessions: None,
            is_daemon_run: false,
            execution_inputs: Default::default(),
            accounting: Arc::new(std::sync::OnceLock::new()),
            run_log: None,
            invocation_cleanup: Default::default(),
            clean_cmds: Vec::new(),
            session_access: Default::default(),
            extra_sandbox_roots: Vec::new(),
            native_definition: None,
            resume_cursor: None,
        })
    }

    /// Start a fresh pipeline run: generate an id, conditionally create the checkpoint, create
    /// a workspace directory, write `state.json` and a hermetic `definition.json`,
    /// and return a handle ready for [`Gremlin::run`].
    ///
    /// Standalone creation shares candidate generation, exclusive disk creation and worker
    /// assembly with daemon preparation, without taking a daemon ID lock.
    ///
    /// `definition_name` seeds the generated id (`<name>-<4-hex>`).
    /// `definition` is the already-loaded [`StaticDefinition`] (the CLI parses
    /// it for arg validation). Serializable definitions are saved in a hermetic
    /// snapshot and loaded by [`Gremlin::init_runtime`] when [`Gremlin::run`] is
    /// called. Ephemeral definitions with native stages are retained in memory
    /// instead; the handle carries a stub until runtime initialization.
    #[allow(clippy::too_many_arguments)]
    pub async fn init(
        definition_name: &str,
        definition_path: &Path,
        definition: &StaticDefinition,
        stage_inputs: &HashMap<String, String>,
        model_override: Option<&str>,
        config: &GremlinConfig,
        settings: std::sync::Arc<config::Config>,
        project: &str,
    ) -> Result<Gremlin, RunError> {
        let (definition, has_native_stage) = validate_launch(
            definition_name,
            definition,
            model_override,
            config,
            &settings,
        )?;
        let (definition_path, project_root) = resolve_launch_paths(definition_path);
        let (namespace, work_root) = launch_backing(config)?;
        loop {
            let candidate = generate_launch_candidate(definition_name, config.ephemeral);
            if let Some(worker) = Self::assemble_launch(
                &namespace,
                &work_root,
                candidate,
                &definition_path,
                &project_root,
                &definition,
                stage_inputs,
                config,
                settings.clone(),
                has_native_stage,
                project,
            )
            .await?
            {
                return Ok(worker);
            }
        }
    }

    /// Prepare a daemon launch while holding the new run's ID lock.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::executor) async fn prepare_daemon(
        registry: &Arc<RunRegistry>,
        definition_name: &str,
        definition_path: &Path,
        definition: &StaticDefinition,
        stage_inputs: &HashMap<String, String>,
        model_override: Option<&str>,
        config: &GremlinConfig,
        settings: Arc<config::Config>,
    ) -> Result<PreparedPipeline, RunError> {
        let (definition, has_native_stage) = validate_launch(
            definition_name,
            definition,
            model_override,
            config,
            &settings,
        )?;
        let (definition_path, project_root) = resolve_launch_paths(definition_path);
        let project = config::resolve_project_identifier(
            &project_root,
            &StaticDefinition::overlay_for(&definition_path),
        )
        .map_err(|error| RunError::Message(error.to_string()))?;
        let (namespace, work_root) = launch_backing(config)?;
        loop {
            let candidate = generate_launch_candidate(definition_name, config.ephemeral);
            let Some(lock) = registry.lock_inactive(candidate.as_str()).await else {
                continue;
            };
            let lock = Arc::new(lock);
            let Some(gremlin) = gremlins_state::contracts::storage_work_scope(
                lock.clone(),
                Self::assemble_launch(
                    &namespace,
                    &work_root,
                    candidate,
                    &definition_path,
                    &project_root,
                    &definition,
                    stage_inputs,
                    config,
                    settings.clone(),
                    has_native_stage,
                    &project,
                ),
            )
            .await?
            else {
                continue;
            };
            return Ok(PreparedPipeline { gremlin, lock });
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn assemble_launch(
        namespace: &gremlins_state::Namespace,
        work_root: &WorkRoot,
        gremlin_id: GremlinId,
        definition_path: &Path,
        project_root: &Path,
        definition: &StaticDefinition,
        stage_inputs: &HashMap<String, String>,
        config: &GremlinConfig,
        settings: Arc<config::Config>,
        has_native_stage: bool,
        project: &str,
    ) -> Result<Option<Gremlin>, RunError> {
        let scratchpad = super::scratchpad(&gremlin_id, work_root.path());
        let workdir = create_launch_workspace(&gremlin_id, work_root.path());
        let workdir_str = workdir.path().to_string_lossy().into_owned();

        let key = super::discovery::first_key(gremlin_id.as_str());
        let (state, initial) = match create_launch_state(
            namespace,
            &key,
            &gremlin_id,
            definition_path,
            project_root,
            &workdir_str,
            stage_inputs,
            project,
        )
        .await
        {
            Ok(created) => created,
            Err(gremlins_state::CreateError::Conflict) => return Ok(None),
            Err(gremlins_state::CreateError::Storage(error)) => return Err(error.into()),
        };
        {
            let path = workdir.path();
            if let Err(error) = std::fs::create_dir_all(path) {
                super::discovery::remove_exact(namespace, &key, &gremlin_id, Some(&initial)).await;
                return Err(RunError::Message(format!(
                    "failed to create workdir {}: {error}",
                    path.display()
                )));
            }
        }
        let mut stub = StaticDefinition::stub();
        stub.path = definition_path.to_path_buf();
        let gremlin = Gremlin {
            scratchpad,
            id: gremlin_id,
            definition_path: Some(definition_path.to_path_buf()),
            definition: Box::new(stub),
            workdir: Some(workdir),
            project_root: project_root.to_path_buf(),
            state,
            location: (namespace.clone(), key),
            work_root: work_root.clone(),
            env: HashMap::new(),
            scripts: None,
            loop_iter: "1".to_string(),
            stage_inputs: stage_inputs.clone(),
            runtime_config: RuntimeConfig::snapshot(settings),
            cancel_token: None,
            jobs: None,
            turn_notice_receipts: Default::default(),
            interactive_sessions: None,
            is_daemon_run: false,
            execution_inputs: InputRegistry::default(),
            clean_cmds: Vec::new(),
            session_access: Default::default(),
            extra_sandbox_roots: config.extra_sandbox_roots.clone(),
            native_definition: has_native_stage.then(|| definition.clone()),
            accounting: Default::default(),
            run_log: None,
            invocation_cleanup: Default::default(),
            resume_cursor: None,
        };

        let saved = super::scripts::save_scripts(
            gremlin
                .definition_path
                .as_deref()
                .expect("launch definition path"),
            gremlin.state.as_ref(),
        )
        .await;
        let saved = match saved {
            Ok(()) => {
                write_launch_snapshot(definition, has_native_stage, gremlin.state.as_ref()).await
            }
            Err(error) => Err(error),
        };
        if let Err(error) = saved {
            gremlin.clean(true).await;
            return Err(error);
        }
        Ok(Some(gremlin))
    }
}

fn launch_backing(
    config: &GremlinConfig,
) -> Result<(gremlins_state::Namespace, WorkRoot), RunError> {
    if config.ephemeral {
        let root = tempfile::TempDir::new()?;
        Ok((
            gremlins_state::Namespace::in_memory(),
            WorkRoot::Temporary(Arc::new(root)),
        ))
    } else {
        Ok((
            crate::executor::gremlin::namespace(),
            WorkRoot::Persistent(config::work_root()),
        ))
    }
}

fn resolve_launch_paths(definition_path: &Path) -> (PathBuf, PathBuf) {
    let definition_path = definition_path
        .canonicalize()
        .unwrap_or_else(|_| definition_path.to_path_buf());
    let project_root = project_root_for(&definition_path);
    (definition_path, project_root)
}

fn validate_launch(
    definition_name: &str,
    definition: &StaticDefinition,
    model_override: Option<&str>,
    config: &GremlinConfig,
    settings: &config::Config,
) -> Result<(StaticDefinition, bool), RunError> {
    // Validate definition_name as a safe gremlin-id component before
    // touching the filesystem. The hex suffix only adds alphanumeric
    // chars, so a valid name guarantees a valid candidate.
    validate_gremlin_id(definition_name).map_err(RunError::Message)?;

    // A native function cannot be persisted: only an in-process
    // (ephemeral) run may carry one, and it keeps the live definition.
    let native_stage = definition.native_check_stage();
    if let (Some(stage), false) = (native_stage, config.ephemeral) {
        return Err(RunError::Message(format!(
            "stage {stage:?} has a native done check and cannot be launched from a persisted definition; use an ephemeral run"
        )));
    }
    let has_native_stage = native_stage.is_some();
    let mut definition = definition.clone();
    definition
        .resolve_models(&settings.stage_models(model_override))
        .map_err(|error| RunError::Message(error.to_string()))?;
    Ok((definition, has_native_stage))
}

fn generate_launch_candidate(definition_name: &str, ephemeral: bool) -> GremlinId {
    if !ephemeral {
        return GremlinId(format!(
            "{definition_name}-{}",
            crate::core::entropy::token_hex(2)
        ));
    }
    static SEEN: std::sync::Mutex<Option<std::collections::HashSet<String>>> =
        std::sync::Mutex::new(None);
    loop {
        let candidate = format!("{definition_name}-{}", crate::core::entropy::token_hex(8));
        let mut seen = SEEN.lock().unwrap();
        if seen
            .get_or_insert_with(Default::default)
            .insert(candidate.clone())
        {
            return GremlinId(candidate);
        }
    }
}

fn create_launch_workspace(gremlin_id: &GremlinId, work_root: &Path) -> WorkDir {
    WorkDir(work_root.join(gremlin_id.as_str()))
}

type InitialState = (Arc<dyn StateStore + Send + Sync>, Map<String, Value>);

#[allow(clippy::too_many_arguments)]
async fn create_launch_state(
    namespace: &gremlins_state::Namespace,
    key: &str,
    gremlin_id: &GremlinId,
    definition_path: &Path,
    project_root: &Path,
    workdir_str: &str,
    stage_inputs: &HashMap<String, String>,
    project: &str,
) -> Result<InitialState, gremlins_state::CreateError> {
    let definition_path_str = definition_path.to_string_lossy().into_owned();

    let inputs: Map<String, Value> = stage_inputs
        .iter()
        .map(|(key, value)| (key.clone(), Value::String(value.clone())))
        .collect();

    let mut initial = Map::new();
    initial.insert("id".to_string(), Value::String(gremlin_id.to_string()));
    initial.insert("project".to_string(), project.into());
    initial.insert("kind".to_string(), Value::String(String::new()));
    initial.insert(
        "project_root".to_string(),
        Value::String(project_root.to_string_lossy().into_owned()),
    );
    initial.insert(
        "workdir".to_string(),
        Value::String(workdir_str.to_string()),
    );
    initial.insert("status".to_string(), Value::String("running".to_string()));
    initial.insert(
        "started_at".to_string(),
        Value::String(crate::core::clock::now_stamp()),
    );
    initial.insert("description".to_string(), Value::String(String::new()));
    initial.insert("parent_id".to_string(), Value::String(String::new()));
    initial.insert("definition_args".to_string(), Value::Array(Vec::new()));
    initial.insert("model".to_string(), Value::String(String::new()));
    initial.insert(
        "definition_path".to_string(),
        Value::String(definition_path_str.clone()),
    );
    initial.insert("stage".to_string(), Value::String("starting".to_string()));
    initial.insert("pid".to_string(), Value::from(std::process::id() as i64));
    initial.insert(
        "pid_recorded_at".to_string(),
        Value::from(crate::core::clock::now_stamp()),
    );
    initial.insert("stage_inputs".to_string(), Value::Object(inputs));
    initial.insert("attempt".to_string(), Value::String(String::new()));
    initial.insert("group_name".to_string(), Value::String(String::new()));
    initial.insert("child_key".to_string(), Value::String(String::new()));
    initial.insert("exit_code".to_string(), Value::Null);
    initial.insert("metadata".to_string(), Value::Object(Map::new()));

    Gremlin::initialize_progress(&mut initial);
    let store = create_initial_state(namespace, key, &initial).await?;
    Ok((store, initial))
}

async fn create_initial_state(
    namespace: &gremlins_state::Namespace,
    key: &str,
    initial: &Map<String, Value>,
) -> Result<Arc<dyn StateStore + Send + Sync>, gremlins_state::CreateError> {
    namespace
        .create(key, initial, &super::checkpoint_summary(initial))
        .await
        .map(Arc::from)
}

/// Save the run's definition snapshot before the handle is returned.
/// Definitions with native stages cannot be serialized and have none.
async fn write_launch_snapshot(
    definition: &StaticDefinition,
    has_native_stage: bool,
    state: &(dyn StateStore + Send + Sync),
) -> Result<(), RunError> {
    if has_native_stage {
        return Ok(());
    }
    let bytes = serde_json::to_vec(&definition.to_expanded_json())
        .map_err(|e| RunError::Message(format!("failed to serialize definition: {e}")))?;
    super::snapshot::save(state, &bytes)
        .await
        .map_err(|e| RunError::Message(format!("failed to save definition snapshot: {e}")))
}

#[cfg(test)]
impl Gremlin {
    pub(in crate::executor) fn arrange_pipeline_preparation_for_test(
        gremlin: Gremlin,
        lock: IdLock,
    ) -> PreparedPipeline {
        PreparedPipeline {
            gremlin,
            lock: Arc::new(lock),
        }
    }

    pub(in crate::executor) async fn arrange_registered_artifact_chat(
        id: &str,
        project_root: &Path,
    ) -> (Gremlin, Gremlin) {
        let model = ModelURI::parse("openai/echo").unwrap();
        let cfg = Arc::new(config::Config::default());
        let env = HashMap::new();
        let disk = Self::init_chat(
            id,
            &model,
            "helpful",
            project_root,
            &env,
            cfg.clone(),
            "test",
        )
        .await
        .unwrap();
        let id = disk.id().to_string();
        let definition = serde_json::json!({"default_model": "openai/echo", "stages": [
            {"name": "persisted-only", "type": "exec", "options": {"cmds": ["true"]}}
        ]});
        super::snapshot::save(
            disk.state.as_ref(),
            &serde_json::to_vec(&definition).unwrap(),
        )
        .await
        .unwrap();
        crate::executor::gremlin::publish_bytes(
            disk.state.as_ref(),
            &gremlins_state::Uri::parse("artifact://disk").unwrap(),
            b"persisted artifact",
        )
        .await
        .unwrap();

        let initial = serde_json::json!({"id": id, "status": "stopped", "model": "openai/echo", "project": "test"});
        let namespace = gremlins_state::Namespace::in_memory();
        let state: Arc<dyn StateStore + Send + Sync> = Arc::from(
            namespace
                .create(
                    &id,
                    initial.as_object().unwrap(),
                    &super::checkpoint_summary(initial.as_object().unwrap()),
                )
                .await
                .unwrap(),
        );
        let definition = serde_json::json!({"default_model": "openai/echo", "stages": [
            {"name": "registered-only", "type": "exec", "options": {"cmds": ["true"]}}
        ]});
        super::snapshot::save(state.as_ref(), &serde_json::to_vec(&definition).unwrap())
            .await
            .unwrap();
        crate::executor::gremlin::publish_bytes(
            state.as_ref(),
            &gremlins_state::Uri::parse("artifact://live").unwrap(),
            br#"{"message":"live artifact"}"#,
        )
        .await
        .unwrap();
        let worker = Self::assemble_chat(
            validate_gremlin_id(&id).unwrap(),
            &model,
            project_root.to_path_buf(),
            &env,
            cfg,
            state,
            (namespace, id.clone()),
            WorkRoot::Persistent(config::work_root()),
            super::scratchpad(&validate_gremlin_id(&id).unwrap(), &config::work_root()),
        )
        .unwrap();
        (worker, disk)
    }

    /// Dotted child destination for the run-log inheritance fixture only.
    pub(in crate::executor) async fn arrange_dotted_chat_log_policy(
        id: &str,
        default_model: &ModelURI,
        project_root: &Path,
    ) -> Gremlin {
        assert!(id.contains('.'));
        Self::initialize_chat_worker(
            validate_gremlin_id(id).unwrap(),
            default_model,
            project_root,
            &HashMap::new(),
            Arc::new(config::Config::default()),
            "test",
        )
        .await
        .unwrap()
    }

    pub(in crate::executor) async fn assert_chat_project_root(&self, expected: &str) {
        let pin = super::Attempt::select(self.id()).await;
        pin.assert_worker_backing(self.state.as_ref()).await;
        pin.assert_recorded_project_root(expected).await;
    }

    pub(in crate::executor) async fn arrange_chat_launch_persistence(
        &self,
    ) -> impl FnOnce() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + 'static
    {
        let observation = super::Attempt::select(self.id()).await;
        self.assert_attempt(&observation).await;
        observation.assert_first_attempt().await;
        let mut log = self
            .state
            .as_ref()
            .append_stream(crate::executor::run_log::RUN_LOG)
            .await
            .unwrap();
        log.write(b"persisted log\n").await.unwrap();
        log.close().await.unwrap();
        observation.write_conversation(b"conversation").await;
        move || {
            Box::pin(async move {
                observation
                    .assert_chat_bytes(b"persisted log\n", b"conversation")
                    .await;
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builders::agent::AgentBuilder;
    use crate::test_support::Sandbox;

    fn registry() -> Arc<RunRegistry> {
        Arc::new(RunRegistry::new(tokio::sync::watch::channel(false).0))
    }

    #[tokio::test]
    async fn pipeline_launch_uses_the_definitions_project_settings() {
        let sandbox = Sandbox::new();
        let shared_overlay = sandbox.join("shared-overlay");
        std::fs::create_dir_all(&shared_overlay).unwrap();
        let shared_settings = "# shared recipe settings\nproject: shared\nmodel: openai/echo\n";
        std::fs::write(shared_overlay.join("settings.yaml"), shared_settings).unwrap();
        std::fs::create_dir_all(sandbox.join("config")).unwrap();
        std::fs::write(
            sandbox.join("config/settings.yaml"),
            format!("paths:\n  overlay-dir: {}\n", shared_overlay.display()),
        )
        .unwrap();
        config::init_global().unwrap();

        let project_root = sandbox.join("another-project");
        let overlay = project_root.join(".gremlins");
        std::fs::create_dir_all(&overlay).unwrap();
        std::fs::write(
            overlay.join("settings.yaml"),
            "project: owning-project\nmodel: openai/echo\n",
        )
        .unwrap();
        let definition_path = overlay.join("demo.json");
        std::fs::write(&definition_path, r#"{"stages": []}"#).unwrap();
        let settings = Arc::new(
            config::Config::load_for_overlay(&StaticDefinition::overlay_for(&definition_path))
                .unwrap(),
        );
        let definition =
            StaticDefinition::from_source_file(&definition_path, None, &settings).unwrap();
        let registry = registry();
        let prepared = Gremlin::prepare_daemon(
            &registry,
            "project-settings",
            &definition_path,
            &definition,
            &HashMap::new(),
            None,
            &GremlinConfig::default(),
            settings,
        )
        .await
        .unwrap();
        let ready = prepared.save_options("test launch", None).await.unwrap();
        let (gremlin, _lock) = ready.into_parts();
        let checkpoint = super::super::strict_checkpoint(gremlin.state.as_ref())
            .await
            .unwrap();
        assert_eq!(checkpoint["project"], "owning-project");
        assert_eq!(
            std::fs::read_to_string(shared_overlay.join("settings.yaml")).unwrap(),
            shared_settings
        );
        gremlin.clean(true).await;
    }

    async fn assert_no_launch_remains(prefix: &str) {
        assert!(super::super::discovery::occupied_ids(prefix)
            .await
            .unwrap()
            .is_empty());
        assert!(!std::fs::read_dir(config::work_root())
            .into_iter()
            .flatten()
            .any(|entry| entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(prefix)));
    }

    #[tokio::test]
    async fn pipeline_creation_rejects_invalid_models_without_creating_a_run() {
        let sandbox = Sandbox::with_config(Some("model-by-stage:\n  plan: invalid\n"));
        let settings = Arc::new(config::Config::load().unwrap());
        let mut definition = StaticDefinition::stub();
        definition.stages = vec![AgentBuilder::new("plan").prompt("plan").build().unwrap()];
        let config = GremlinConfig::default();
        let path = sandbox.join(".gremlins/demo.json");
        let inputs = HashMap::new();
        for daemon in [false, true] {
            let result = if daemon {
                Gremlin::prepare_daemon(
                    &registry(),
                    "invalid-model",
                    &path,
                    &definition,
                    &inputs,
                    None,
                    &config,
                    settings.clone(),
                )
                .await
                .map(|_| ())
            } else {
                Gremlin::init(
                    "invalid-model",
                    &path,
                    &definition,
                    &inputs,
                    None,
                    &config,
                    settings.clone(),
                    "test",
                )
                .await
                .map(|_| ())
            };
            let error = result.unwrap_err();
            assert!(error.to_string().contains("stage plan"), "{error}");
            assert_no_launch_remains("invalid-model").await;
        }
    }
}
