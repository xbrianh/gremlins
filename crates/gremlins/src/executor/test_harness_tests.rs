//! Shared seeded executor fixtures.
use super::{
    gremlin::{validate_gremlin_id, Gremlin, RuntimeConfig, WorkDir},
    state::{self, FileSystemStateStore, StateData},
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
        Self::new(crate::events::CorrId::new().with_run(gremlin.id.as_str()))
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
        let dir = state::attempt_dir_path(&self.id, 1);
        std::fs::create_dir_all(dir.join("artifacts")).unwrap();
        let data = serde_json::json!({"id":self.id,"attempt":"test-0001","stage":"starting","model":self.model});
        state::write_state(&dir, data.as_object().unwrap()).unwrap();
        let workdir = self.worktree.then(|| {
            let path = sandbox.path().join("worktree");
            std::fs::create_dir_all(&path).unwrap();
            WorkDir::Persistent(path)
        });
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let mut config = RuntimeConfig::snapshot(Arc::new(crate::config::Config::default()), None);
        config.registry = Some(Arc::new(RunRegistry::new(shutdown)));
        let state = StateData::from_store(
            Some(self.id.clone()),
            Box::new(FileSystemStateStore::from_path(dir)),
        );
        let gremlin = self.assemble(state, workdir, sandbox.path().to_path_buf(), config);
        (sandbox, gremlin)
    }
    /// Use an existing store without replacing its contents.
    pub(crate) fn at(
        self,
        dir: PathBuf,
        workdir: Option<WorkDir>,
        project_root: PathBuf,
    ) -> Gremlin {
        let state = StateData::from_store(
            Some(self.id.clone()),
            Box::new(FileSystemStateStore::from_path(dir)),
        );
        self.assemble(state, workdir, project_root, RuntimeConfig::default())
    }

    pub(in crate::executor) fn reconstruct(
        mut self,
        seed: &Gremlin,
        project_root: PathBuf,
    ) -> Gremlin {
        self.id = seed.id.to_string();
        let state = StateData::open(&self.id).expect("fixture state must open");
        let checkpoint = state
            .store_ref()
            .read_checkpoint()
            .expect("fixture checkpoint must be readable")
            .decode_object()
            .expect("fixture checkpoint must be an object");
        let mut gremlin = self.assemble(state, None, project_root, RuntimeConfig::default());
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
        state: StateData,
        workdir: Option<WorkDir>,
        project_root: PathBuf,
        runtime_config: RuntimeConfig,
    ) -> Gremlin {
        let definition = self.take_definition();
        Gremlin {
            scratchpad: super::gremlin::scratchpad(&validate_gremlin_id(&self.id).unwrap(), false)
                .unwrap(),
            id: validate_gremlin_id(&self.id).unwrap(),
            definition,
            definition_path: None,
            model_override: None,
            workdir,
            project_root,
            state,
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

pub(in crate::executor) fn log_reader() -> Gremlin {
    let dir = state::attempt_dir_path("gr-log-reader", 1);
    std::fs::create_dir_all(&dir).unwrap();
    let gremlin = GremlinBuilder::new([]).stub().id("gr-log-reader").at(
        dir.clone(),
        None,
        crate::config::project_root(),
    );
    state::write_state(
        &dir,
        &serde_json::from_value(serde_json::json!({"id": "gr-log-reader"})).unwrap(),
    )
    .unwrap();
    gremlin
}

pub(crate) fn usage_rows(gremlin: &Gremlin) -> Vec<serde_json::Value> {
    let bytes = gremlin
        .state
        .store_ref()
        .read_blob("token_usage.jsonl")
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
