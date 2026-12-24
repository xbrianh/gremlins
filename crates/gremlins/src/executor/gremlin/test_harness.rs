//! Shared seeded executor fixtures.
use super::{validate_gremlin_id, Gremlin, RuntimeConfig, WorkDir};
use crate::executor::{
    state::{
        self,
        contracts::{CheckpointWrite, StateError, StateStore},
    },
    supervisor::run_registry::RunRegistry,
};
use crate::{
    definition::{GremlinDefinition, StageSpec, StaticDefinition},
    model_uri::ModelURI,
    schemas::bootstrap::Bootstrap,
    test_support::Sandbox,
};
use std::{collections::HashMap, path::PathBuf, sync::Arc};

use crate::test_support::Subscription;

impl Subscription {
    pub(crate) fn for_run(gremlin: &Gremlin) -> Self {
        Self::new(crate::events::CorrId::new().with_run(gremlin.id().as_str()))
    }
}

pub(crate) struct GremlinBuilder {
    stages: Vec<StageSpec>,
    land: Option<StageSpec>,
    model: String,
    bootstrap: Bootstrap,
    id: String,
    env: HashMap<String, String>,
    inputs: HashMap<String, String>,
    worktree: bool,
    stub: bool,
}
macro_rules! fluent_setters {
    ($($name:ident($($arg:ident: $ty:ty)?) => $field:ident = $value:expr;)*) => {
        $(pub(crate) fn $name(mut self, $($arg: $ty)?) -> Self {
            self.$field = $value;
            self
        })*
    };
}

impl GremlinBuilder {
    pub(crate) fn new(stages: impl IntoIterator<Item = StageSpec>) -> Self {
        Self {
            stages: stages.into_iter().collect(),
            land: None,
            model: "openai/true".into(),
            bootstrap: Bootstrap::default(),
            id: "gr-test".into(),
            env: HashMap::new(),
            inputs: HashMap::new(),
            worktree: false,
            stub: false,
        }
    }
    fluent_setters! {
        land(stage: Option<StageSpec>) => land = stage;
        model(model: &str) => model = model.into();
        random_id() => id = format!("gr-test-{}", state::secure_token_hex(16).unwrap());
        bootstrap(value: Bootstrap) => bootstrap = value;
        env(value: HashMap<String, String>) => env = value;
        inputs(value: HashMap<String, String>) => inputs = value;
        worktree() => worktree = true;
        stub() => stub = true;
        id(id: &str) => id = id.into();
    }
    pub(crate) fn build(self) -> (Sandbox, Gremlin) {
        let sandbox = Sandbox::new();
        let initial = serde_json::json!({
            "id": self.id, "attempt": "test-0001", "stage": "starting", "model": self.model
        });
        let state = state::create(&self.id, initial.as_object().unwrap(), false).unwrap();
        let workdir = self.worktree.then(|| {
            let path = sandbox.path().join("worktree");
            std::fs::create_dir_all(&path).unwrap();
            WorkDir::Persistent(path)
        });
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let mut config = RuntimeConfig::snapshot(Arc::new(crate::config::Config::default()), None);
        config.registry = Some(Arc::new(RunRegistry::new(shutdown)));
        let gremlin = self.assemble(state, workdir, sandbox.path().to_path_buf(), config);
        (sandbox, gremlin)
    }
    pub(crate) fn task_correlation(
        self,
        workdir: &tempfile::TempDir,
    ) -> (Gremlin, Arc<dyn StateStore + Send + Sync>) {
        let store = state::temporary_store();
        let gremlin = self.assemble(
            Box::new(store.clone()),
            None,
            workdir.path().to_path_buf(),
            RuntimeConfig::default(),
        );
        (gremlin, Arc::new(store))
    }

    pub(in crate::executor) fn failed_boundary(
        self,
        workdir: &tempfile::TempDir,
    ) -> (Gremlin, String, BoundaryEvidence) {
        let initial = format!(
            r#"{{"id":"{}","attempt":"test-0001","stage":"pipeline"}}"#,
            self.id
        );
        let (store, registration) = state::registered_temporary_store(&self.id);
        let empty = store.read_checkpoint().unwrap();
        store
            .replace_checkpoint(empty.version(), initial.as_bytes())
            .unwrap();
        let selected = super::discovery::required(&self.id).unwrap();
        let evidence = BoundaryEvidence {
            obstruction: state::obstruct(&self.id, state::StoredObject::Checkpoint),
            store,
            _registration: registration,
        };
        let worker = self.assemble(
            selected,
            None,
            workdir.path().to_path_buf(),
            RuntimeConfig::default(),
        );
        (worker, initial, evidence)
    }

    pub(super) fn cleanup(
        self,
        state: Box<dyn StateStore + Send + Sync>,
        workdir: Option<WorkDir>,
    ) -> Gremlin {
        self.assemble(state, workdir, PathBuf::new(), RuntimeConfig::default())
    }

    pub(in crate::executor) fn reconstruct(
        mut self,
        seed: &Gremlin,
        project_root: PathBuf,
    ) -> Gremlin {
        self.id = seed.id().to_string();
        let store = super::discovery::required(&self.id).expect("fixture state must open");
        let checkpoint = store
            .read_checkpoint()
            .expect("fixture checkpoint must be readable")
            .decode_object()
            .expect("fixture checkpoint must be an object");
        let mut gremlin = self.assemble(store, None, project_root, RuntimeConfig::default());
        gremlin.resume_cursor = checkpoint.get("cursor").cloned();
        gremlin
    }

    pub(in crate::executor) fn into_definition(mut self) -> Box<dyn GremlinDefinition> {
        self.take_definition()
    }

    fn take_definition(&mut self) -> Box<dyn GremlinDefinition> {
        Box::new(if self.stub {
            StaticDefinition::stub()
        } else {
            StaticDefinition::new(
                "test".into(),
                PathBuf::from("test.yaml"),
                ModelURI::parse(&self.model).unwrap(),
                std::mem::take(&mut self.bootstrap),
                std::mem::take(&mut self.stages),
                self.land.take(),
                vec![],
                serde_json::Value::Null,
                None,
            )
        })
    }

    fn assemble(
        mut self,
        state: Box<dyn StateStore + Send + Sync>,
        workdir: Option<WorkDir>,
        project_root: PathBuf,
        runtime_config: RuntimeConfig,
    ) -> Gremlin {
        let definition = self.take_definition();
        Gremlin {
            scratchpad: super::scratchpad(&validate_gremlin_id(&self.id).unwrap(), false).unwrap(),
            id: validate_gremlin_id(&self.id).unwrap(),
            definition,
            definition_path: None,
            model_override: None,
            workdir,
            project_root,
            state: Arc::from(state),
            env: self.env,
            scripts: None,
            loop_iter: "1".into(),
            stage_inputs: self.inputs,
            runtime_config,
            cancel_token: None,
            background_commands: None,
            interactive_sessions: None,
            is_daemon_run: false,
            execution_inputs: Default::default(),
            clean_cmds: vec![],
            enclosing_task_models: None,
            enclosing_model: None,
            session_access: Default::default(),
            extra_sandbox_roots: vec![],
            native_definition: None,
            resume_cursor: None,
            accounting: Default::default(),
            run_log: None,
        }
    }
}

pub(super) fn log_reader(_sandbox: &Sandbox) -> Gremlin {
    let initial = serde_json::json!({"id": "gr-log-reader"});
    let state = state::create("gr-log-reader", initial.as_object().unwrap(), false).unwrap();
    GremlinBuilder::new([]).stub().id("gr-log-reader").assemble(
        state,
        None,
        crate::config::project_root(),
        RuntimeConfig::default(),
    )
}

pub(in crate::executor) struct LargeLimits<'a> {
    sandbox: &'a Sandbox,
    store: Box<dyn StateStore + Send + Sync>,
}
pub(in crate::executor) fn prepare_large_limits(sandbox: &Sandbox) -> LargeLimits<'_> {
    let initial = serde_json::json!({"id": "gr-large-limits", "attempt": "test-0001"});
    let store = state::temporary_store();
    let empty = store.read_checkpoint().unwrap();
    store
        .replace_checkpoint(empty.version(), &serde_json::to_vec(&initial).unwrap())
        .unwrap();
    LargeLimits {
        sandbox,
        store: Box::new(store),
    }
}
impl LargeLimits<'_> {
    pub(in crate::executor) fn finish(self) -> Gremlin {
        GremlinBuilder::new([]).id("gr-large-limits").assemble(
            self.store,
            None,
            self.sandbox.path().to_path_buf(),
            RuntimeConfig::default(),
        )
    }
}

pub(in crate::executor) struct BoundaryEvidence {
    store: Arc<dyn StateStore>,
    obstruction: state::Obstruction,
    _registration: state::TestRegistration,
}
impl BoundaryEvidence {
    pub(in crate::executor) fn checkpoint_text(self) -> String {
        drop(self.obstruction);
        String::from_utf8(self.store.read_checkpoint().unwrap().bytes().to_vec()).unwrap()
    }
}

pub(crate) fn state_store(gremlin: &Gremlin) -> Arc<dyn StateStore + Send + Sync> {
    gremlin.state.clone()
}

pub(crate) fn usage_rows(gremlin: &Gremlin) -> Vec<serde_json::Value> {
    let bytes = state::contracts::ReservedBlob::SLOT_1
        .read(gremlin.state.as_ref())
        .unwrap();
    let text = String::from_utf8(bytes).unwrap();
    text.lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

pub(crate) fn exec(name: &str, command: &str) -> StageSpec {
    crate::builders::exec::ExecBuilder::new(name)
        .cmd(command)
        .build()
        .unwrap()
}

/// A stopped run's first attempt, prepared and observed through the storage seam.
pub(in crate::executor) struct ResumeFixture {
    id: String,
    store: Box<dyn StateStore + Send + Sync>,
}

const DEFINITION_ALIAS: &str = "definition.json";

impl ResumeFixture {
    pub(in crate::executor) fn new(_owner: &Sandbox, id: &str) -> Self {
        Self {
            id: id.into(),
            store: state::persistent_fixture(id, &serde_json::Map::new()),
        }
    }

    pub(in crate::executor) fn write_alias(&self, bytes: &[u8]) -> Result<(), StateError> {
        self.store.delete_blob(DEFINITION_ALIAS)?;
        self.store
            .publish_blob_if_absent(DEFINITION_ALIAS, bytes)
            .map(drop)
    }

    pub(in crate::executor) fn read_alias(&self) -> Result<Vec<u8>, StateError> {
        self.store.read_blob(DEFINITION_ALIAS)
    }

    /// Whether the run can still be found by its ID.
    pub(in crate::executor) fn exists(&self) -> bool {
        super::discovery::required(&self.id).is_ok()
    }

    pub(in crate::executor) fn read_checkpoint(&self) -> Vec<u8> {
        self.store.read_checkpoint().unwrap().bytes().to_vec()
    }

    pub(in crate::executor) fn write_checkpoint(
        &self,
        object: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<(), StateError> {
        self.overwrite_checkpoint(&serde_json::to_vec(object).unwrap())
    }

    pub(in crate::executor) fn overwrite_checkpoint(&self, bytes: &[u8]) -> Result<(), StateError> {
        let current = self.store.read_checkpoint()?;
        match self.store.replace_checkpoint(current.version(), bytes)? {
            CheckpointWrite::Applied => Ok(()),
            CheckpointWrite::Conflict => Err(StateError::Other("checkpoint conflict".into())),
        }
    }

    /// Publish the alias written so far as the run's first definition revision.
    pub(in crate::executor) fn initialize(&self) {
        let bytes = self.read_alias().unwrap();
        self.store.delete_blob(DEFINITION_ALIAS).unwrap();
        super::publication::initialize(self.store.as_ref(), &bytes).unwrap();
    }

    pub(in crate::executor) fn selected_revision(&self) -> String {
        let selected = super::materialize_history(self.store.as_ref());
        selected["definition_revision"].as_str().unwrap().to_owned()
    }

    pub(in crate::executor) fn write_archive(
        &self,
        revision: &str,
        bytes: &[u8],
    ) -> Result<(), StateError> {
        state::overwrite_definition_archive(self.store.as_ref(), revision, Some(bytes))
    }

    pub(in crate::executor) fn remove_archive(&self, revision: &str) -> Result<(), StateError> {
        state::overwrite_definition_archive(self.store.as_ref(), revision, None)
    }

    pub(in crate::executor) fn write_finished(&self, bytes: &[u8]) -> Result<(), StateError> {
        super::FINISHED_SLOT.delete(self.store.as_ref())?;
        super::FINISHED_SLOT
            .publish_if_absent(self.store.as_ref(), bytes)
            .map(drop)
    }

    pub(in crate::executor) fn read_finished(&self) -> Result<Vec<u8>, StateError> {
        super::FINISHED_SLOT.read(self.store.as_ref())
    }

    pub(in crate::executor) fn finished_exists(&self) -> bool {
        super::FINISHED_SLOT.exists(self.store.as_ref())
    }

    pub(in crate::executor) fn write_diagnostic(
        &self,
        suffix: &str,
        bytes: &[u8],
    ) -> Result<(), StateError> {
        let slot = state::DiagnosticSlot::new(suffix);
        slot.delete(self.store.as_ref())?;
        slot.publish_if_absent(self.store.as_ref(), bytes).map(drop)
    }

    pub(in crate::executor) fn recovery_pending(&self) -> bool {
        self.store.read_recovery().unwrap().is_some()
    }

    /// The run's attempts, oldest first.
    pub(in crate::executor) fn attempts(&self) -> Vec<String> {
        let mut keys: Vec<_> = state::fixture_family_observations(&self.id)
            .map(|(key, _, _)| key)
            .collect();
        keys.sort();
        keys
    }
}
