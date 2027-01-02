//! Shared seeded executor fixtures.
use super::{validate_gremlin_id, Gremlin, RuntimeConfig, WorkDir, WorkRoot};
use crate::executor::supervisor::run_registry::RunRegistry;
use crate::{
    definition::{GremlinDefinition, StageSpec, StaticDefinition},
    model_uri::ModelURI,
    schemas::bootstrap::Bootstrap,
    test_support::Sandbox,
};
use gremlins_state::contracts::{CheckpointWrite, StateError, StateStore};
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
        random_id() => id = format!("gr-test-{}", crate::core::entropy::secure_token_hex(16).unwrap());
        bootstrap(value: Bootstrap) => bootstrap = value;
        env(value: HashMap<String, String>) => env = value;
        inputs(value: HashMap<String, String>) => inputs = value;
        worktree() => worktree = true;
        stub() => stub = true;
        id(id: &str) => id = id.into();
    }
    pub(crate) async fn build(self) -> (Sandbox, Gremlin) {
        let sandbox = Sandbox::new();
        let initial = serde_json::json!({
            "id": self.id, "attempt": "test-0001", "stage": "starting", "model": self.model
        });
        let namespace = crate::executor::gremlin::namespace();
        let key = super::discovery::first_key(&self.id);
        let state = namespace
            .create(
                &key,
                initial.as_object().unwrap(),
                &crate::executor::gremlin::checkpoint_summary(initial.as_object().unwrap()),
            )
            .await
            .unwrap();
        let workdir = self.worktree.then(|| {
            let path = sandbox.path().join("worktree");
            std::fs::create_dir_all(&path).unwrap();
            WorkDir(path)
        });
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let mut config = RuntimeConfig::snapshot(Arc::new(crate::config::Config::default()));
        config.registry = Some(Arc::new(RunRegistry::new(shutdown)));
        let gremlin = self.assemble(
            state,
            (namespace, key),
            workdir,
            sandbox.path().to_path_buf(),
            config,
        );
        (sandbox, gremlin)
    }
    pub(crate) async fn task_correlation(
        self,
        workdir: &tempfile::TempDir,
    ) -> (Gremlin, Arc<dyn StateStore + Send + Sync>) {
        let namespace = gremlins_state::Namespace::in_memory();
        let key = super::discovery::first_key(&self.id);
        let initial = serde_json::json!({"id": self.id});
        let store: Arc<dyn StateStore + Send + Sync> = Arc::from(
            namespace
                .create(&key, initial.as_object().unwrap(), &serde_json::Map::new())
                .await
                .unwrap(),
        );
        let gremlin = self.assemble(
            namespace.open(&key).await.unwrap(),
            (namespace, key),
            None,
            workdir.path().to_path_buf(),
            RuntimeConfig::default(),
        );
        (gremlin, store)
    }

    pub(in crate::executor) async fn failed_boundary(
        self,
        workdir: &tempfile::TempDir,
    ) -> (Sandbox, Gremlin, String, BoundaryEvidence) {
        let sandbox = Sandbox::new();
        let initial = format!(
            r#"{{"id":"{}","attempt":"test-0001","stage":"pipeline"}}"#,
            self.id
        );
        let store: Arc<dyn StateStore + Send + Sync> = Arc::from(
            crate::executor::gremlin::persistent_fixture(&self.id, &serde_json::Map::new()).await,
        );
        let empty = store.read_checkpoint().await.unwrap();
        store
            .replace_checkpoint(
                empty.version().clone(),
                initial.as_bytes().to_vec(),
                &crate::executor::gremlin::checkpoint_summary(
                    &serde_json::from_str::<serde_json::Map<String, serde_json::Value>>(&initial)
                        .unwrap(),
                ),
            )
            .await
            .unwrap();
        let (selected, location) = super::discovery::required_location(&self.id).await.unwrap();
        let evidence = BoundaryEvidence {
            obstruction: super::obstruct(&self.id, gremlins_state::StoredObject::Checkpoint).await,
            store,
        };
        let worker = self.assemble(
            selected,
            location,
            None,
            workdir.path().to_path_buf(),
            RuntimeConfig::default(),
        );
        (sandbox, worker, initial, evidence)
    }

    pub(super) fn cleanup(
        self,
        (state, location): (
            Box<dyn StateStore + Send + Sync>,
            (gremlins_state::Namespace, String),
        ),
        workdir: Option<WorkDir>,
    ) -> Gremlin {
        self.assemble(
            state,
            location,
            workdir,
            PathBuf::new(),
            RuntimeConfig::default(),
        )
    }

    pub(in crate::executor) async fn reconstruct(
        mut self,
        seed: &Gremlin,
        project_root: PathBuf,
    ) -> Gremlin {
        self.id = seed.id().to_string();
        let (store, location) = super::discovery::required_location(&self.id)
            .await
            .expect("fixture state must open");
        let checkpoint = store
            .read_checkpoint()
            .await
            .expect("fixture checkpoint must be readable")
            .decode_object()
            .expect("fixture checkpoint must be an object");
        let mut gremlin = self.assemble(
            store,
            location,
            None,
            project_root,
            RuntimeConfig::default(),
        );
        gremlin.resume_cursor = checkpoint.get("cursor").cloned();
        gremlin
    }

    pub(in crate::executor) fn into_definition(mut self) -> Box<dyn GremlinDefinition> {
        Box::new(self.take_definition())
    }

    fn take_definition(&mut self) -> StaticDefinition {
        if self.stub {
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
                None,
            )
        }
    }

    fn assemble(
        mut self,
        state: Box<dyn StateStore + Send + Sync>,
        location: (gremlins_state::Namespace, String),
        workdir: Option<WorkDir>,
        project_root: PathBuf,
        runtime_config: RuntimeConfig,
    ) -> Gremlin {
        let definition = self.take_definition();
        let work_root = WorkRoot::Persistent(crate::config::work_root());
        Gremlin {
            scratchpad: super::scratchpad(
                &validate_gremlin_id(&self.id).unwrap(),
                work_root.path(),
            ),
            work_root,
            id: validate_gremlin_id(&self.id).unwrap(),
            definition: Box::new(definition),
            definition_path: None,
            workdir,
            project_root,
            state: Arc::from(state),
            invocation_cleanup: Default::default(),
            location,
            env: self.env,
            scripts: None,
            loop_iter: "1".into(),
            stage_inputs: self.inputs,
            runtime_config,
            cancel_token: None,
            jobs: None,
            turn_notice_receipts: Default::default(),
            interactive_sessions: None,
            is_daemon_run: false,
            execution_inputs: Default::default(),
            clean_cmds: vec![],
            session_access: Default::default(),
            extra_sandbox_roots: vec![],
            native_definition: None,
            resume_cursor: None,
            accounting: Default::default(),
            run_log: None,
        }
    }
}

pub(super) async fn log_reader(_sandbox: &Sandbox) -> Gremlin {
    let initial = serde_json::json!({"id": "gr-log-reader"});
    let namespace = crate::executor::gremlin::namespace();
    let key = super::discovery::first_key("gr-log-reader");
    let state = namespace
        .create(
            &key,
            initial.as_object().unwrap(),
            &crate::executor::gremlin::checkpoint_summary(initial.as_object().unwrap()),
        )
        .await
        .unwrap();
    GremlinBuilder::new([]).stub().id("gr-log-reader").assemble(
        state,
        (namespace, key),
        None,
        crate::config::project_root(),
        RuntimeConfig::default(),
    )
}

pub(in crate::executor) struct LargeLimits<'a> {
    sandbox: &'a Sandbox,
    store: Box<dyn StateStore + Send + Sync>,
    location: (gremlins_state::Namespace, String),
}
pub(in crate::executor) async fn prepare_large_limits(sandbox: &Sandbox) -> LargeLimits<'_> {
    let initial = serde_json::json!({"id": "gr-large-limits", "attempt": "test-0001"});
    let namespace = gremlins_state::Namespace::in_memory();
    let key = super::discovery::first_key("gr-large-limits");
    let store = namespace
        .create(
            &key,
            initial.as_object().unwrap(),
            &crate::executor::gremlin::checkpoint_summary(initial.as_object().unwrap()),
        )
        .await
        .unwrap();
    LargeLimits {
        sandbox,
        store,
        location: (namespace, key),
    }
}
impl LargeLimits<'_> {
    pub(in crate::executor) fn finish(self) -> Gremlin {
        GremlinBuilder::new([]).id("gr-large-limits").assemble(
            self.store,
            self.location,
            None,
            self.sandbox.path().to_path_buf(),
            RuntimeConfig::default(),
        )
    }
}

pub(in crate::executor) struct BoundaryEvidence {
    store: Arc<dyn StateStore>,
    obstruction: gremlins_state::Obstruction,
}
impl BoundaryEvidence {
    pub(in crate::executor) async fn checkpoint_text(self) -> String {
        drop(self.obstruction);
        String::from_utf8(self.store.read_checkpoint().await.unwrap().bytes().to_vec()).unwrap()
    }
}

pub(crate) fn state_store(gremlin: &Gremlin) -> Arc<dyn StateStore + Send + Sync> {
    gremlin.state.clone()
}

pub(crate) async fn usage_rows(gremlin: &Gremlin) -> Vec<serde_json::Value> {
    let bytes = gremlin
        .state
        .as_ref()
        .read_blob(crate::executor::accounting::USAGE_ROWS)
        .await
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

impl ResumeFixture {
    pub(in crate::executor) async fn new(_owner: &Sandbox, id: &str) -> Self {
        Self {
            id: id.into(),
            store: crate::executor::gremlin::persistent_fixture(id, &serde_json::Map::new()).await,
        }
    }

    pub(in crate::executor) async fn write_definition(
        &self,
        bytes: &[u8],
    ) -> Result<(), StateError> {
        self.store
            .delete_blob(crate::executor::gremlin::snapshot::DEFINITION)
            .await?;
        self.store
            .publish_blob_if_absent(
                crate::executor::gremlin::snapshot::DEFINITION,
                bytes.to_vec(),
            )
            .await
            .map(drop)
    }

    pub(in crate::executor) async fn read_definition(&self) -> Result<Vec<u8>, StateError> {
        self.store
            .read_blob(crate::executor::gremlin::snapshot::DEFINITION)
            .await
    }

    /// Whether the run can still be found by its ID.
    pub(in crate::executor) async fn exists(&self) -> bool {
        super::discovery::required(&self.id).await.is_ok()
    }

    pub(in crate::executor) async fn read_checkpoint(&self) -> Vec<u8> {
        self.store.read_checkpoint().await.unwrap().bytes().to_vec()
    }

    pub(in crate::executor) async fn write_checkpoint(
        &self,
        object: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<(), StateError> {
        self.overwrite_checkpoint(&serde_json::to_vec(object).unwrap())
            .await
    }

    pub(in crate::executor) async fn overwrite_checkpoint(
        &self,
        bytes: &[u8],
    ) -> Result<(), StateError> {
        let current = self.store.read_checkpoint().await?;
        match self
            .store
            .replace_checkpoint(
                current.version().clone(),
                bytes.to_vec(),
                &crate::executor::gremlin::checkpoint_summary(
                    &serde_json::from_slice::<serde_json::Map<String, serde_json::Value>>(bytes)
                        .unwrap(),
                ),
            )
            .await?
        {
            CheckpointWrite::Applied => Ok(()),
            CheckpointWrite::Conflict => Err(StateError::Other("checkpoint conflict".into())),
        }
    }

    pub(in crate::executor) async fn write_finished(&self) -> Result<(), StateError> {
        let mut tree = super::strict_checkpoint(self.store.as_ref()).await?;
        tree.insert("finished".into(), serde_json::Value::Bool(true));
        self.write_checkpoint(&tree).await
    }

    pub(in crate::executor) async fn has_finished(&self) -> Result<bool, StateError> {
        super::is_finished(self.store.as_ref()).await
    }

    pub(in crate::executor) async fn write_diagnostic(
        &self,
        suffix: &str,
        bytes: &[u8],
    ) -> Result<(), StateError> {
        let name = super::stage_errors::name(suffix);
        self.store.delete_blob(&name).await?;
        self.store
            .publish_blob_if_absent(&name, bytes.to_vec())
            .await
            .map(drop)
    }

    /// The run's attempts, oldest first.
    pub(in crate::executor) async fn attempts(&self) -> Vec<String> {
        super::discovery::attempt_keys(&crate::executor::gremlin::namespace(), &self.id)
            .await
            .expect("enumerate persisted fixture attempts")
    }
}
