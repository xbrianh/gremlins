use std::collections::HashMap;
use std::path::Path;

use serde_json::{Map, Value};

use super::{
    project_root_for, validate_gremlin_id, Gremlin, GremlinConfig, GremlinId, RuntimeConfig,
    WorkDir,
};
use crate::clients::client::Client;
use crate::clients::execution_input::InputRegistry;
use crate::config;
use crate::definition::{GremlinDefinition, StaticDefinition};
use crate::executor::state::contracts::RUN_LOG_BLOB;
use crate::executor::state::{self, StateData};
use crate::executor::RunError;

impl Gremlin {
    /// Start a fresh run: generate an id, reserve the state directory, create
    /// a workspace directory, write `state.json` and a hermetic `definition.json`,
    /// and return a handle ready for [`Gremlin::run`].
    ///
    /// This is the single library-owned creation path — the CLI calls it and
    /// then spawns the child; nothing else is needed to bootstrap a gremlin.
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
    ) -> Result<Gremlin, RunError> {
        let has_native_stage = validate_launch(definition_name, _definition, config)?;
        let gremlin_id = reserve_launch(definition_name, config)?;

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

        let runtime_config = RuntimeConfig::snapshot(model_override);

        write_launch_snapshot(
            _definition,
            has_native_stage,
            &runtime_config,
            model_override,
            &state,
        )?;

        // Retain the source path so `definition.path()` identifies the
        // definition before runtime initialization.
        let mut stub = StaticDefinition::stub();
        stub.path = definition_path.clone();
        let stub: Box<dyn GremlinDefinition> = Box::new(stub);

        let gremlin = Gremlin {
            id: gremlin_id,
            definition_path: Some(definition_path),
            model_override: model_override.map(String::from),
            definition: stub,
            workdir: Some(workdir),
            project_root: project_root.to_path_buf(),
            state,
            env: HashMap::new(),
            client: Client::parse("cmd/true").expect("'cmd/true' is always a valid model spec"),
            loop_iter: "1".to_string(),
            stage_inputs: stage_inputs.clone(),
            runtime_config,
            cancel_token: None,
            interactive_sessions: None,
            is_daemon_run: false,
            execution_inputs: InputRegistry::default(),
            clean_cmds: Vec::new(),
            enclosing_task_models: None,
            enclosing_model: None,
            discovered_skills: None,
            extra_sandbox_roots: config.extra_sandbox_roots.clone(),
            native_definition: has_native_stage.then(|| _definition.clone()),
            accounting: Default::default(),
            run_log: None,
            resume_cursor: None,
        };

        // 5. Create an empty log file.
        gremlin
            .state
            .open_blob(RUN_LOG_BLOB, state::contracts::BlobMode::Write)
            .map_err(|e| RunError::Message(format!("failed to create log: {e}")))?;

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

fn reserve_launch(definition_name: &str, config: &GremlinConfig) -> Result<GremlinId, RunError> {
    // 1. Generate a gremlin id with collision-avoidance.
    let gremlin_id = if config.ephemeral {
        // Ephemeral: use a large random token (16 hex chars) plus an
        // in-process uniqueness check — no filesystem reservation.
        static SEEN: std::sync::Mutex<Option<std::collections::HashSet<String>>> =
            std::sync::Mutex::new(None);
        loop {
            let hex = state::token_hex(8);
            let candidate = format!("{definition_name}-{hex}");
            let mut seen = SEEN.lock().unwrap();
            let set = seen.get_or_insert_with(std::collections::HashSet::new);
            if set.insert(candidate.clone()) {
                break GremlinId(candidate);
            }
        }
    } else {
        loop {
            let hex = state::token_hex(2);
            let candidate = format!("{definition_name}-{hex}");
            // Reject candidates whose legacy (non-padded) directory
            // already exists so that a new run never reuses a stale id.
            let legacy = config::state_root().join(&candidate);
            if legacy.is_dir() {
                continue;
            }
            match std::fs::create_dir(state::attempt_dir_path(&candidate, 1)) {
                Ok(()) => break GremlinId(candidate),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => {
                    return Err(RunError::Message(format!(
                        "failed to create state dir: {e}"
                    )))
                }
            }
        }
    };
    Ok(gremlin_id)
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
) -> Result<StateData, RunError> {
    // 3. Build initial state and create StateData (which writes state.json).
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

    let state = match StateData::new(gremlin_id.as_str(), &initial, config.ephemeral) {
        Ok(s) => s,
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
    state: &StateData,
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
        state
            .initialize_definition(&json_bytes)
            .map_err(|e| RunError::Message(format!("failed to write hermetic definition: {e}")))?;
    }
    Ok(())
}
