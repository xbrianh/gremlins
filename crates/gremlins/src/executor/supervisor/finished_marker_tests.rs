use std::{
    collections::HashMap,
    io::Write,
    path::Path,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

use serde_json::{Map, Value};

use crate::events::{emit_corr_event, CorrId, EventKind};
use crate::{
    definition::{DefinitionError, ExecutorStage, GremlinDefinition},
    executor::state::{
        contracts::{BlobMode, MissingArtifact, StateBlob, StateError, StateStore},
        StateData,
    },
    model_uri::ModelURI,
    schemas::bootstrap::Bootstrap,
    test_support::Sandbox,
};
use tokio::sync::{oneshot, watch};

use super::{chat::create_chat_gremlin, ops::control::handle_stop, run_registry::RunRegistry};

#[derive(Debug)]
struct CountingStore {
    inner: Arc<dyn StateStore + Send + Sync>,
    terminal_writes: Arc<AtomicUsize>,
}

// The state module's private delegation macro, limited to the sync form needed here.
macro_rules! delegate {
    ($field:ident, fn $name:ident(&self $(, $arg:ident: $aty:ty)*) $(-> $ret:ty)?) => {
        fn $name(&self $(, $arg: $aty)*) $(-> $ret)? {
            self.$field.$name($($arg),*)
        }
    };
}

#[async_trait::async_trait]
impl StateStore for CountingStore {
    async fn append_stream(
        &self,
        name: &str,
    ) -> Result<Box<dyn crate::executor::state::contracts::StreamWriter>, StateError> {
        self.inner.append_stream(name).await
    }
    fn read_stream(
        &self,
        name: &str,
        range: std::ops::Range<u64>,
    ) -> Result<crate::executor::state::contracts::StreamChunk, StateError> {
        self.inner.read_stream(name, range)
    }

    async fn drain_writers(&self) {
        self.inner.drain_writers().await;
    }

    delegate!(inner, fn state_tree(&self) -> Map<String, Value>);
    delegate!(inner, fn write_state(&self, data: &Map<String, Value>) -> Result<(), StateError>);
    delegate!(inner, fn cursor_enter(&self, path: &[String], frame: Value) -> Result<(), StateError>);
    delegate!(inner, fn cursor_complete(&self, path: &[String]) -> Result<(), StateError>);

    async fn publish_stage_outputs(
        &self,
        local: &dyn StateStore,
        produced_keys: &[String],
        path: &[String],
    ) -> Result<(), StateError> {
        self.inner
            .publish_stage_outputs(local, produced_keys, path)
            .await
    }
    async fn publish_branch_outputs(
        &self,
        local: &dyn StateStore,
        branch_path: &[String],
        namespace: &str,
    ) -> Result<(), StateError> {
        self.inner
            .publish_branch_outputs(local, branch_path, namespace)
            .await
    }
    delegate!(inner, fn open(&self, name: &str, mode: BlobMode) -> Result<Box<dyn StateBlob>, StateError>);
    delegate!(inner, fn exists(&self, name: &str) -> bool);
    delegate!(inner, fn publish_blob_if_absent(&self, name: &str, bytes: &[u8]) -> Result<bool, StateError>);
    delegate!(inner, fn delete_blob(&self, name: &str) -> Result<(), StateError>);
    delegate!(inner, fn read_str(&self, field: &str) -> String);
    delegate!(inner, fn read_field(&self, field: &str) -> Option<Value>);
    delegate!(inner, fn get_field(&self, field: &str) -> Option<Value>);
    delegate!(inner, fn patch(&self, delete: &[String], fields: &Map<String, Value>));
    delegate!(inner, fn patch_map_entry(&self, key: &str, entry_id: &str, value: Option<Value>));
    delegate!(inner, fn accumulate_token_usage(&self, usage: &HashMap<String, i64>));
    delegate!(inner, fn read_usage_checkpoint(&self) -> Result<Option<Vec<u8>>, StateError>);
    delegate!(inner, fn write_usage_projections(&self, checkpoint: Option<&[u8]>, jsonl: &[u8], token_usage: Value, cost: Option<f64>, revision: u64) -> Result<crate::usage::RunUsage, StateError>);
    delegate!(inner, fn as_any(&self) -> Option<&dyn std::any::Any>);

    fn write_terminal_state(&self, exit_code: i32) {
        self.terminal_writes.fetch_add(1, Ordering::SeqCst);
        self.inner.write_terminal_state(exit_code);
    }

    async fn data_uri(&self, key: &str) -> Result<String, MissingArtifact> {
        self.inner.data_uri(key).await
    }
    async fn content(
        &self,
        uri: &str,
        path: Option<&str>,
    ) -> Result<String, Box<dyn std::error::Error>> {
        self.inner.content(uri, path).await
    }
    async fn is_registered(&self, key: &str) -> bool {
        self.inner.is_registered(key).await
    }
    async fn path_for_uri(
        &self,
        uri: &crate::artifacts::uri::Uri,
    ) -> Result<String, Box<dyn std::error::Error>> {
        self.inner.path_for_uri(uri).await
    }
    async fn commit(&self, key: &str, path: &str) -> Result<(), Box<dyn std::error::Error>> {
        self.inner.commit(key, path).await
    }
    async fn write_into_registry(
        &self,
        uri: &crate::artifacts::uri::Uri,
        content: &str,
    ) -> Result<String, Box<dyn std::error::Error>> {
        self.inner.write_into_registry(uri, content).await
    }
    async fn keys(&self) -> Vec<String> {
        self.inner.keys().await
    }
    async fn fork(
        &self,
        id: &str,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
        self.inner.fork(id).await
    }
}

struct WritingDefinition {
    inner: Box<dyn GremlinDefinition>,
    id: String,
    store: Arc<dyn StateStore + Send + Sync>,
    stop: bool,
    accepted: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait::async_trait]
impl GremlinDefinition for WritingDefinition {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn default_model(&self) -> &ModelURI {
        self.inner.default_model()
    }
    fn bootstrap(&self) -> &Bootstrap {
        self.inner.bootstrap()
    }
    fn land(&self) -> Option<ExecutorStage> {
        None
    }
    fn is_at_start(&self) -> bool {
        false
    }
    fn is_stub(&self) -> bool {
        false
    }
    fn with_model(&mut self, model: &ModelURI) {
        self.inner.with_model(model);
    }
    fn clone_box(&self) -> Box<dyn GremlinDefinition> {
        Box::new(Self {
            inner: self.inner.clone_box(),
            id: self.id.clone(),
            store: self.store.clone(),
            stop: self.stop,
            accepted: self.accepted.clone(),
        })
    }
    fn path(&self) -> &Path {
        self.inner.path()
    }
    fn goto(&mut self, _: &str) {}
    async fn next_stage(&mut self) -> Result<ExecutorStage, DefinitionError> {
        for i in 0.. {
            emit_corr_event(
                &CorrId::new().with_run(&self.id),
                EventKind::LogLine {
                    level: crate::events::LogLevel::Info,
                    line: format!("accepted-{i}"),
                },
            );
            self.accepted
                .store(i + 1, std::sync::atomic::Ordering::SeqCst);
            if !self.stop && i == 31 {
                break;
            }
            tokio::task::yield_now().await;
        }
        let mut blob = self.store.open("final", BlobMode::Write).unwrap();
        blob.write_all(b"complete").unwrap();
        blob.flush().unwrap();
        Ok(ExecutorStage::Done)
    }
}

async fn race(stop: bool) {
    let sandbox = Sandbox::new();
    let id = format!("marker-race-{}", crate::executor::state::token_hex(8));
    let mut gremlin = create_chat_gremlin(
        &id,
        &ModelURI::parse("cmd/true").unwrap(),
        "helpful",
        sandbox.path(),
        &Default::default(),
    )
    .unwrap();
    let terminal_writes = Arc::new(AtomicUsize::new(0));
    let marker = gremlin.state.state_dir().join("finished");
    gremlin.state = StateData::from_store(
        gremlin.state.gremlin_id.clone(),
        Box::new(CountingStore {
            inner: gremlin.state.store_handle(),
            terminal_writes: terminal_writes.clone(),
        }),
    );
    let store = gremlin.state.store_handle();
    let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    gremlin.definition = Box::new(WritingDefinition {
        inner: gremlin.definition,
        id: id.clone(),
        store: store.clone(),
        stop,
        accepted: accepted.clone(),
    });
    let (shutdown, _) = watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    registry
        .launch_run(gremlin, "starting".into(), None, "race".into(), false)
        .await;
    let _store_lifetime = store.clone();
    let progress = accepted.clone();
    let (seen_tx, seen_rx) = oneshot::channel();
    let reader = tokio::spawn(async move {
        while !marker.exists() {
            tokio::task::yield_now().await;
        }
        let _ = seen_tx.send(());
        let count = accepted.load(std::sync::atomic::Ordering::SeqCst);
        assert!(count >= 10);
        let mut log = String::new();
        std::io::Read::read_to_string(&mut store.open("log", BlobMode::Read).unwrap(), &mut log)
            .unwrap();
        let lines: Vec<_> = log
            .lines()
            .map(|line| crate::log_record::LogRecord::decode(line).unwrap())
            .filter_map(|record| match record.event {
                EventKind::LogLine { line, .. } => Some(line),
                _ => None,
            })
            .collect();
        for i in 0..count {
            assert!(lines.contains(&format!("accepted-{i}")), "missing {i}");
        }
        assert_eq!(store.state_tree()["exit_code"], if stop { 1 } else { 0 });
        assert_eq!(
            store.read_str("status"),
            if stop { "stopped" } else { "done" }
        );
        if !stop {
            let mut final_blob = String::new();
            std::io::Read::read_to_string(
                &mut store.open("final", BlobMode::Read).unwrap(),
                &mut final_blob,
            )
            .unwrap();
            assert_eq!(final_blob, "complete");
            assert_eq!(count, 32);
        }
    });
    if stop {
        // The definition is actively producing when control-plane stop aborts it.
        while progress.load(std::sync::atomic::Ordering::SeqCst) < 10 {
            tokio::task::yield_now().await;
        }
        let response = handle_stop(&serde_json::json!({"id": id}), &registry).await;
        assert_eq!(response["type"], "ok");
        assert_eq!(terminal_writes.load(Ordering::SeqCst), 1);
    }
    seen_rx.await.unwrap();
    reader.await.unwrap();
    assert_eq!(terminal_writes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn success_marker_race() {
    for _ in 0..50 {
        race(false).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_marker_race() {
    race(true).await;
}
