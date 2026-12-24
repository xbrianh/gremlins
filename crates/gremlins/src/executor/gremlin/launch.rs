use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::{Map, Value};

use super::{
    project_root_for, validate_gremlin_id, Gremlin, GremlinConfig, GremlinId, RuntimeConfig,
    WorkDir,
};
use crate::clients::client::Client as ModelClient;
use crate::clients::execution_input::InputRegistry;
use crate::config;
use crate::definition::{ChatDefinition, GremlinDefinition, StaticDefinition};
use crate::executor::state;
use crate::executor::state::contracts::StateStore;
use crate::executor::RunError;
use crate::model_uri::ModelURI;

use crate::events::RunLogLevel;
use crate::executor::supervisor::run_registry::{
    ClaimedChatAttempt, PipelineClaim, RegistryChatAuthority, RegistryPipelineAuthority,
    RunRegistry,
};

/// An initialized worker whose original allocation and gate remain inseparable.
pub(in crate::executor) struct PreparedPipeline {
    gremlin: Gremlin,
    claim: PipelineClaim,
}

/// Only successful options publication makes a pipeline ready for admission.
pub(in crate::executor) struct ReadyPipeline {
    prepared: PreparedPipeline,
}

impl std::fmt::Debug for PreparedPipeline {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PreparedPipeline")
            .field("id", &self.claim.id())
            .finish_non_exhaustive()
    }
}

impl PreparedPipeline {
    pub(in crate::executor) fn save_options(
        self,
        command: &str,
        level: Option<RunLogLevel>,
    ) -> Result<ReadyPipeline, (Box<Self>, state::contracts::StateError)> {
        match self.gremlin.save_launch_options(command, level) {
            Ok(()) => Ok(ReadyPipeline { prepared: self }),
            Err(error) => Err((Box::new(self), error)),
        }
    }

    pub(in crate::executor) async fn cleanup_failed_options(self) {
        let Self { gremlin, claim } = self;
        claim.scope_preparation(gremlin.clean(true)).await;
    }
}

impl ReadyPipeline {
    pub(in crate::executor) fn unpack(
        self,
        _authority: RegistryPipelineAuthority,
    ) -> (Gremlin, PipelineClaim) {
        (self.prepared.gremlin, self.prepared.claim)
    }
}

/// A worker inseparably paired with its single construction authority.
pub(in crate::executor) struct PreparedChat {
    gremlin: Gremlin,
    claimed: ClaimedChatAttempt,
}

impl PreparedChat {
    pub(in crate::executor) fn id(&self) -> &str {
        self.claimed.id()
    }
    pub(in crate::executor) fn unpack(
        self,
        _authority: RegistryChatAuthority,
    ) -> (Gremlin, ClaimedChatAttempt) {
        (self.gremlin, self.claimed)
    }
    #[cfg(test)]
    pub(in crate::executor) fn worker(&self) -> &Gremlin {
        &self.gremlin
    }
    #[cfg(test)]
    pub(in crate::executor) fn into_fixture_parts(
        self,
    ) -> (
        Gremlin,
        crate::executor::supervisor::run_registry::InactiveRunClaim,
    ) {
        (self.gremlin, self.claimed.into_fixture_claim())
    }
}

impl Gremlin {
    pub(in crate::executor) fn init_chat(
        claimed: ClaimedChatAttempt,
        default_model: &ModelURI,
        system_prompt: &str,
        project_root: &Path,
        env: &HashMap<String, String>,
        cfg: Arc<config::Config>,
    ) -> Result<PreparedChat, String> {
        if !claimed.is_authorized() {
            return Err("session closed".into());
        }
        let gremlin_id =
            validate_gremlin_id(claimed.id()).map_err(|e| format!("invalid id: {e}"))?;
        claimed.retire_workspace_authority();
        let gremlin = Self::initialize_chat_worker(
            gremlin_id,
            default_model,
            system_prompt,
            project_root,
            env,
            cfg,
        )?;
        Ok(PreparedChat { gremlin, claimed })
    }

    fn initialize_chat_worker(
        gremlin_id: GremlinId,
        default_model: &ModelURI,
        system_prompt: &str,
        project_root: &Path,
        env: &HashMap<String, String>,
        cfg: Arc<config::Config>,
    ) -> Result<Gremlin, String> {
        let project_root = project_root.to_path_buf();

        // Create the selected backing with the complete initial checkpoint.
        let mut initial: Map<String, Value> = serde_json::json!({
            "id": gremlin_id.as_str(),
            "kind": "chat",
            "project_root": project_root.to_string_lossy(),
            "workdir": "",
            "status": "running",
            "started_at": state::now_stamp(),
            "model": default_model.to_string(),
            "stage": "chat",
            "pid": std::process::id(),
            "pid_recorded_at": state::now_stamp(),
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
        let state = state::create(gremlin_id.as_str(), &initial, /* ephemeral */ false)
            .map(Arc::from)
            .map_err(|e| format!("failed to write state: {e}"))?;

        Self::assemble_chat(
            gremlin_id,
            default_model,
            system_prompt,
            project_root,
            env,
            cfg,
            state,
        )
    }

    fn assemble_chat(
        gremlin_id: GremlinId,
        default_model: &ModelURI,
        system_prompt: &str,
        project_root: PathBuf,
        env: &HashMap<String, String>,
        cfg: Arc<config::Config>,
        state: Arc<dyn StateStore + Send + Sync>,
    ) -> Result<Gremlin, String> {
        let id = gremlin_id.as_str().to_owned();
        // Chat definitions are never serialized — skip the definition.json blob.

        let runtime_config = RuntimeConfig::snapshot(cfg, None);
        ModelClient::from_uri(default_model.clone())
            .map_err(|e| format!("invalid default model '{default_model}': {e}"))?;

        let scratchpad = crate::executor::gremlin::scratchpad(&gremlin_id, false)
            .map_err(|e| format!("failed to prepare scratchpad: {e}"))?;

        Ok(Gremlin {
            id: gremlin_id,
            definition_path: None,
            model_override: None,
            definition: Box::new(ChatDefinition::new(
                "chat".to_string(),
                PathBuf::from("."),
                default_model.clone(),
                system_prompt.to_string(),
            )),
            workdir: None,
            scratchpad,
            project_root,
            state,
            env: env.clone(),
            scripts: None,
            loop_iter: "1".to_string(),
            stage_inputs: HashMap::new(),
            runtime_config,
            cancel_token: None,
            background_commands: Some(crate::clients::tools::BackgroundCommands::for_run(&id)),
            interactive_sessions: None,
            is_daemon_run: false,
            execution_inputs: Default::default(),
            accounting: Arc::new(std::sync::OnceLock::new()),
            run_log: None,
            clean_cmds: Vec::new(),
            enclosing_task_models: None,
            enclosing_model: None,
            session_access: Default::default(),
            extra_sandbox_roots: Vec::new(),
            native_definition: None,
            resume_cursor: None,
        })
    }

    /// Start a fresh pipeline run: generate an id, reserve the state directory, create
    /// a workspace directory, write `state.json` and a hermetic `definition.json`,
    /// and return a handle ready for [`Gremlin::run`].
    ///
    /// Standalone creation shares candidate generation, exclusive disk creation and worker
    /// assembly with daemon preparation, without taking a daemon registry claim.
    ///
    /// `definition_name` seeds the generated id (`<name>-<4-hex>`).
    /// `definition` is the already-loaded [`GremlinDefinition`] (the CLI parses
    /// it for arg validation); it is serialized into the hermetic snapshot but
    /// the handle itself carries only a stub — [`Gremlin::init_runtime`] loads
    /// the real definition when [`Gremlin::run`] is called.
    pub fn init(
        definition_name: &str,
        definition_path: &Path,
        _definition: &StaticDefinition,
        stage_inputs: &HashMap<String, String>,
        model_override: Option<&str>,
        config: &GremlinConfig,
        settings: std::sync::Arc<config::Config>,
    ) -> Result<Gremlin, RunError> {
        let has_native_stage = validate_launch(definition_name, _definition, config)?;
        let gremlin_id = reserve_launch(definition_name, config)?;
        Self::assemble_launch(
            gremlin_id,
            definition_path,
            _definition,
            stage_inputs,
            model_override,
            config,
            settings,
            has_native_stage,
        )
    }

    /// Prepare a daemon launch under its original exact gate and allocation.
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
        let has_native_stage = validate_launch(definition_name, definition, config)?;
        loop {
            let candidate = generate_launch_candidate(definition_name, config.ephemeral);
            let Some(claim) = reserve_daemon_candidate(registry, &candidate, config).await? else {
                continue;
            };
            let id = validate_gremlin_id(claim.id()).map_err(RunError::Message)?;
            let gremlin = Self::assemble_launch(
                id,
                definition_path,
                definition,
                stage_inputs,
                model_override,
                config,
                settings,
                has_native_stage,
            )?;
            return Ok(PreparedPipeline { gremlin, claim });
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn assemble_launch(
        gremlin_id: GremlinId,
        definition_path: &Path,
        _definition: &StaticDefinition,
        stage_inputs: &HashMap<String, String>,
        model_override: Option<&str>,
        config: &GremlinConfig,
        settings: Arc<config::Config>,
        has_native_stage: bool,
    ) -> Result<Gremlin, RunError> {
        let definition_path = definition_path
            .canonicalize()
            .unwrap_or_else(|_| definition_path.to_path_buf());

        let project_root = project_root_for(&definition_path);

        let workdir = create_launch_workspace(&gremlin_id, config)?;
        let workdir_str = workdir.path().to_string_lossy().into_owned();

        let state = create_launch_state(
            &gremlin_id,
            &definition_path,
            &project_root,
            &workdir_str,
            stage_inputs,
            model_override,
            config,
        )?;

        super::scripts::save_scripts(&definition_path, state.as_ref())?;
        let runtime_config = RuntimeConfig::snapshot(settings, model_override);

        write_launch_snapshot(
            _definition,
            has_native_stage,
            &runtime_config,
            model_override,
            state.as_ref(),
        )?;

        // Retain the source path so `definition.path()` identifies the
        // definition before runtime initialization.
        let mut stub = StaticDefinition::stub();
        stub.path = definition_path.clone();
        let stub: Box<dyn GremlinDefinition> = Box::new(stub);

        let scratchpad = super::scratchpad(&gremlin_id, config.ephemeral).map_err(|error| {
            RunError::Message(format!("failed to allocate scratchpad: {error}"))
        })?;
        let gremlin = Gremlin {
            scratchpad,
            id: gremlin_id,
            definition_path: Some(definition_path),
            model_override: model_override.map(String::from),
            definition: stub,
            workdir: Some(workdir),
            project_root: project_root.to_path_buf(),
            state,
            env: HashMap::new(),
            scripts: None,
            loop_iter: "1".to_string(),
            stage_inputs: stage_inputs.clone(),
            runtime_config,
            cancel_token: None,
            background_commands: None,
            interactive_sessions: None,
            is_daemon_run: false,
            execution_inputs: InputRegistry::default(),
            clean_cmds: Vec::new(),
            enclosing_task_models: None,
            enclosing_model: None,
            session_access: Default::default(),
            extra_sandbox_roots: config.extra_sandbox_roots.clone(),
            native_definition: has_native_stage.then(|| _definition.clone()),
            accounting: Default::default(),
            run_log: None,
            resume_cursor: None,
        };

        Ok(gremlin)
    }
}

fn validate_launch(
    definition_name: &str,
    _definition: &StaticDefinition,
    config: &GremlinConfig,
) -> Result<bool, RunError> {
    // Validate definition_name as a safe gremlin-id component before
    // touching the filesystem. The hex suffix only adds alphanumeric
    // chars, so a valid name guarantees a valid candidate.
    validate_gremlin_id(definition_name).map_err(RunError::Message)?;

    // A native function cannot be persisted: only an in-process
    // (ephemeral) run may carry one, and it keeps the live definition.
    let native_stage = _definition.native_check_stage();
    if let (Some(stage), false) = (native_stage, config.ephemeral) {
        return Err(RunError::Message(format!(
            "stage {stage:?} has a native done check and cannot be launched from a persisted definition; use an ephemeral run"
        )));
    }
    Ok(native_stage.is_some())
}

fn generate_launch_candidate(definition_name: &str, ephemeral: bool) -> GremlinId {
    if !ephemeral {
        return GremlinId(format!("{definition_name}-{}", state::token_hex(2)));
    }
    static SEEN: std::sync::Mutex<Option<std::collections::HashSet<String>>> =
        std::sync::Mutex::new(None);
    loop {
        let candidate = format!("{definition_name}-{}", state::token_hex(8));
        let mut seen = SEEN.lock().unwrap();
        if seen
            .get_or_insert_with(Default::default)
            .insert(candidate.clone())
        {
            return GremlinId(candidate);
        }
    }
}

fn create_launch_entry(id: &GremlinId, config: &GremlinConfig) -> Result<bool, RunError> {
    if config.ephemeral {
        return Ok(true);
    }
    match state::create_first_entry(id.as_str()) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
        Err(error) => Err(RunError::Message(format!(
            "failed to create state dir: {error}"
        ))),
    }
}

fn reserve_launch(definition_name: &str, config: &GremlinConfig) -> Result<GremlinId, RunError> {
    loop {
        let candidate = generate_launch_candidate(definition_name, config.ephemeral);
        if create_launch_entry(&candidate, config)? {
            return Ok(candidate);
        }
    }
}

async fn reserve_daemon_candidate(
    registry: &Arc<RunRegistry>,
    candidate: &GremlinId,
    config: &GremlinConfig,
) -> Result<Option<PipelineClaim>, RunError> {
    let Ok(claim) = registry.claim_pipeline_candidate(candidate.as_str()).await else {
        return Ok(None);
    };
    let id = validate_gremlin_id(claim.id()).map_err(RunError::Message)?;
    if create_launch_entry(&id, config)? {
        claim.retire_workspace_authority();
        Ok(Some(claim))
    } else {
        Ok(None)
    }
}

fn create_launch_workspace(
    gremlin_id: &GremlinId,
    config: &GremlinConfig,
) -> Result<WorkDir, RunError> {
    // 2. Create the workdir.
    let workdir = if config.ephemeral {
        let temp = tempfile::TempDir::new()
            .map_err(|e| RunError::Message(format!("failed to create temp workdir: {e}")))?;
        WorkDir::Temp(temp)
    } else {
        let path = config::work_root().join(gremlin_id.as_str());
        std::fs::create_dir_all(&path).map_err(|e| {
            RunError::Message(format!("failed to create workdir {}: {e}", path.display()))
        })?;
        WorkDir::Persistent(path)
    };
    Ok(workdir)
}

#[allow(clippy::too_many_arguments)]
fn create_launch_state(
    gremlin_id: &GremlinId,
    definition_path: &Path,
    project_root: &Path,
    workdir_str: &str,
    stage_inputs: &HashMap<String, String>,
    model_override: Option<&str>,
    config: &GremlinConfig,
) -> Result<Arc<dyn StateStore + Send + Sync>, RunError> {
    // 3. Create the selected backing with the complete initial checkpoint.
    let definition_path_str = definition_path.to_string_lossy().into_owned();

    let inputs: Map<String, Value> = stage_inputs
        .iter()
        .map(|(key, value)| (key.clone(), Value::String(value.clone())))
        .collect();

    let mut initial = Map::new();
    initial.insert("id".to_string(), Value::String(gremlin_id.to_string()));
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
    initial.insert("started_at".to_string(), Value::String(state::now_stamp()));
    initial.insert("description".to_string(), Value::String(String::new()));
    initial.insert("parent_id".to_string(), Value::String(String::new()));
    initial.insert("definition_args".to_string(), Value::Array(Vec::new()));
    initial.insert("model".to_string(), Value::String(String::new()));
    initial.insert(
        "model_override".to_string(),
        Value::String(model_override.unwrap_or("").to_string()),
    );
    initial.insert(
        "model_selection_profile".to_string(),
        Value::String(model_override.unwrap_or("").to_string()),
    );
    initial.insert(
        "definition_path".to_string(),
        Value::String(definition_path_str.clone()),
    );
    initial.insert("stage".to_string(), Value::String("starting".to_string()));
    initial.insert("pid".to_string(), Value::from(std::process::id() as i64));
    initial.insert(
        "pid_recorded_at".to_string(),
        Value::from(state::now_stamp()),
    );
    initial.insert("stage_inputs".to_string(), Value::Object(inputs));
    initial.insert("attempt".to_string(), Value::String(String::new()));
    initial.insert("group_name".to_string(), Value::String(String::new()));
    initial.insert("child_key".to_string(), Value::String(String::new()));
    initial.insert("exit_code".to_string(), Value::Null);
    initial.insert("metadata".to_string(), Value::Object(Map::new()));

    Gremlin::initialize_progress(&mut initial);
    let state = match state::create(gremlin_id.as_str(), &initial, config.ephemeral) {
        Ok(s) => Arc::from(s),
        Err(error) => {
            return Err(RunError::Message(format!(
                "failed to create state: {error}"
            )));
        }
    };
    Ok(state)
}

fn write_launch_snapshot(
    _definition: &StaticDefinition,
    has_native_stage: bool,
    runtime_config: &RuntimeConfig,
    model_override: Option<&str>,
    state: &(dyn StateStore + Send + Sync),
) -> Result<(), RunError> {
    // Write the hermetic definition.json snapshot now, before we
    // return the handle, so the spawned child always sees the
    // definition as it was at launch time — no TOCTTOU window.
    if !has_native_stage {
        let mut snapshot = _definition.to_expanded_json();
        // Audit only: resolved_model_selection would activate resume's
        // replacement dispatch and override explicit stage/call-site pins.
        snapshot["launch_model_selection"] =
            runtime_config.launch_model_selection(_definition, model_override);
        let json_bytes = serde_json::to_vec(&snapshot)
            .map_err(|e| RunError::Message(format!("failed to serialize definition: {e}")))?;
        super::publication::initialize(state, &json_bytes)
            .map_err(|e| RunError::Message(format!("failed to write hermetic definition: {e}")))?;
    }
    Ok(())
}

#[cfg(test)]
impl Gremlin {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::executor) async fn arrange_daemon_candidate_for_test(
        registry: &Arc<RunRegistry>,
        candidate: &str,
        definition_name: &str,
        definition_path: &Path,
        definition: &StaticDefinition,
        stage_inputs: &HashMap<String, String>,
        model_override: Option<&str>,
        config: &GremlinConfig,
        settings: Arc<config::Config>,
    ) -> Result<Option<PreparedPipeline>, RunError> {
        let native = validate_launch(definition_name, definition, config)?;
        let candidate = validate_gremlin_id(candidate).map_err(RunError::Message)?;
        let Some(claim) = reserve_daemon_candidate(registry, &candidate, config).await? else {
            return Ok(None);
        };
        let id = validate_gremlin_id(claim.id()).map_err(RunError::Message)?;
        let gremlin = Self::assemble_launch(
            id,
            definition_path,
            definition,
            stage_inputs,
            model_override,
            config,
            settings,
            native,
        )?;
        Ok(Some(PreparedPipeline { gremlin, claim }))
    }

    pub(in crate::executor) fn arrange_pipeline_preparation_for_test(
        gremlin: Gremlin,
        claim: PipelineClaim,
    ) -> PreparedPipeline {
        assert_eq!(gremlin.id().as_str(), claim.id());
        PreparedPipeline { gremlin, claim }
    }

    pub(in crate::executor) async fn arrange_registered_artifact_chat(
        claimed: ClaimedChatAttempt,
        project_root: &Path,
    ) -> (Gremlin, PreparedChat) {
        let model = ModelURI::parse("openai/echo").unwrap();
        let cfg = Arc::new(config::Config::default());
        let env = HashMap::new();
        let disk =
            Self::init_chat(claimed, &model, "helpful", project_root, &env, cfg.clone()).unwrap();
        let id = disk.id().to_owned();
        let definition = serde_json::json!({"default_model": "openai/echo", "stages": [
            {"name": "persisted-only", "type": "exec", "options": {"cmds": ["true"]}}
        ]});
        super::publication::initialize(
            disk.worker().state.as_ref(),
            &serde_json::to_vec(&definition).unwrap(),
        )
        .unwrap();
        crate::executor::gremlin::publish_bytes(
            disk.worker().state.as_ref(),
            &crate::artifacts::uri::Uri::parse("artifact://disk").unwrap(),
            b"persisted artifact",
        )
        .await
        .unwrap();

        let initial = serde_json::json!({"id": id, "status": "stopped", "model": "openai/echo"});
        let state: Arc<dyn StateStore + Send + Sync> =
            Arc::from(state::create(&id, initial.as_object().unwrap(), true).unwrap());
        let definition = serde_json::json!({"default_model": "openai/echo", "stages": [
            {"name": "registered-only", "type": "exec", "options": {"cmds": ["true"]}}
        ]});
        super::publication::initialize(state.as_ref(), &serde_json::to_vec(&definition).unwrap())
            .unwrap();
        crate::executor::gremlin::publish_bytes(
            state.as_ref(),
            &crate::artifacts::uri::Uri::parse("artifact://live").unwrap(),
            br#"{"message":"live artifact"}"#,
        )
        .await
        .unwrap();
        let worker = Self::assemble_chat(
            validate_gremlin_id(&id).unwrap(),
            &model,
            "helpful",
            project_root.to_path_buf(),
            &env,
            cfg,
            state,
        )
        .unwrap();
        (worker, disk)
    }

    /// Dotted child destination for the run-log inheritance fixture only.
    pub(in crate::executor) fn arrange_claimed_dotted_chat_log_policy(
        claim: &crate::executor::supervisor::run_registry::InactiveRunClaim,
        default_model: &ModelURI,
        project_root: &Path,
    ) -> Gremlin {
        assert!(claim.id().contains('.'));
        Self::initialize_chat_worker(
            validate_gremlin_id(claim.id()).unwrap(),
            default_model,
            "",
            project_root,
            &HashMap::new(),
            Arc::new(config::Config::default()),
        )
        .unwrap()
    }

    pub(in crate::executor) fn assert_chat_project_root(&self, expected: &str) {
        let pin = state::AttemptPin::select(self.id());
        pin.assert_worker_backing(self.state.as_ref());
        pin.assert_recorded_project_root(expected);
    }

    pub(in crate::executor) async fn arrange_chat_launch_persistence(
        &self,
    ) -> impl FnOnce() + 'static {
        let observation = state::AttemptPin::select(self.id());
        self.assert_attempt_pin(&observation);
        observation.assert_first_attempt(self.id());
        let mut log = state::contracts::AppendSlot::SLOT_0
            .append(self.state.as_ref())
            .await
            .unwrap();
        log.write(b"persisted log\n").await.unwrap();
        log.close().await.unwrap();
        observation.write_conversation(b"conversation");
        move || observation.assert_chat_bytes(b"persisted log\n", b"conversation")
    }
}
