//! Shared seeded executor fixtures.
use super::{validate_gremlin_id, Gremlin, RuntimeConfig, WorkDir};
use crate::executor::{
    state::{self, contracts::StateStore},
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
        let state = state::seeded_worker_store(&sandbox, &self.id, initial.as_object().unwrap());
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
    pub(crate) fn task_correlation(self, owner: &tempfile::TempDir) -> Gremlin {
        let state = state::unseeded_task_worker(owner);
        self.assemble(
            state,
            None,
            owner.path().to_path_buf(),
            RuntimeConfig::default(),
        )
    }

    pub(in crate::executor) fn failed_boundary<'a>(
        self,
        owner: &'a tempfile::TempDir,
    ) -> (Gremlin, String, BoundaryEvidence<'a>) {
        let initial = format!(
            r#"{{"id":"{}","attempt":"test-0001","stage":"pipeline"}}"#,
            self.id
        );
        let (state, evidence) = state::prepare_failed_boundary(owner, &initial);
        let worker = self.assemble(
            state,
            None,
            owner.path().to_path_buf(),
            RuntimeConfig::default(),
        );
        (worker, initial, BoundaryEvidence(evidence))
    }

    pub(super) fn cleanup(
        self,
        fixture: &state::CleanupFixture,
        workdir: Option<WorkDir>,
    ) -> Gremlin {
        let state = fixture.open();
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

pub(super) fn log_reader(sandbox: &Sandbox) -> Gremlin {
    let (state, seed) = state::prepare_log_reader(sandbox);
    let gremlin = GremlinBuilder::new([]).stub().id("gr-log-reader").assemble(
        state,
        None,
        crate::config::project_root(),
        RuntimeConfig::default(),
    );
    seed.install(
        serde_json::json!({"id": "gr-log-reader"})
            .as_object()
            .unwrap(),
    );
    gremlin
}

pub(super) fn other_log_reader(sandbox: &Sandbox) -> Gremlin {
    GremlinBuilder::new([])
        .stub()
        .id("gr-other-reader")
        .assemble(
            state::unseeded_other_reader(sandbox),
            None,
            crate::config::project_root(),
            RuntimeConfig::default(),
        )
}

pub(in crate::executor) struct LargeLimits<'a> {
    sandbox: &'a Sandbox,
    prepared: state::PreparedLimits<'a>,
}
pub(in crate::executor) fn prepare_large_limits(sandbox: &Sandbox) -> LargeLimits<'_> {
    let initial = serde_json::json!({"id": "gr-large-limits", "attempt": "test-0001"});
    LargeLimits {
        sandbox,
        prepared: state::prepare_large_limits(sandbox, initial.as_object().unwrap()),
    }
}
impl LargeLimits<'_> {
    pub(in crate::executor) fn finish(self) -> Gremlin {
        GremlinBuilder::new([]).id("gr-large-limits").assemble(
            self.prepared.open(),
            None,
            self.sandbox.path().to_path_buf(),
            RuntimeConfig::default(),
        )
    }
}

pub(in crate::executor) struct BoundaryEvidence<'a>(state::BoundaryEvidence<'a>);
impl BoundaryEvidence<'_> {
    pub(in crate::executor) fn checkpoint_text(&self) -> String {
        self.0.checkpoint_text()
    }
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

pub(in crate::executor) fn initialize_resume_fixture(fixture: &state::ResumeFixture) {
    let (bytes, store) = fixture.take_initial_publication();
    super::publication::initialize(store.as_ref(), &bytes).unwrap();
    drop(store);
}

pub(in crate::executor) fn selected_resume_revision(fixture: &state::ResumeFixture) -> String {
    let store = fixture.open_history();
    let selected = super::materialize_history(store.as_ref());
    drop(store);
    selected["definition_revision"].as_str().unwrap().to_owned()
}
