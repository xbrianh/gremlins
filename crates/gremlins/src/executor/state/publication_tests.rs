use super::fields::patch_map;
use super::*;
use crate::executor::state::contracts::{
    BlobMode, MissingArtifact, StateBlob, StateError, StateStore, StreamChunk, StreamWriter,
};

#[path = "publication_boundary_tests.rs"]
mod boundary;
#[path = "stream_tests.rs"]
mod stream_tests;
use std::io::{Cursor, Read};
use std::sync::{Barrier, Mutex};

#[derive(Debug, Default)]
struct MemoryData {
    state: Map<String, Value>,
    blobs: HashMap<String, Vec<u8>>,
    stream_writers: std::collections::HashSet<String>,
}

#[derive(Debug, Clone, Default)]
struct MemoryStore(Arc<Mutex<MemoryData>>);

struct MemoryStreamWriter {
    store: Arc<Mutex<MemoryData>>,
    name: String,
    pending: Vec<u8>,
}

impl Drop for MemoryStreamWriter {
    fn drop(&mut self) {
        self.store.lock().unwrap().stream_writers.remove(&self.name);
    }
}

#[async_trait::async_trait]
impl StreamWriter for MemoryStreamWriter {
    async fn write(&mut self, bytes: &[u8]) -> Result<(), StateError> {
        self.pending.extend_from_slice(bytes);
        Ok(())
    }

    async fn flush(&mut self) -> Result<(), StateError> {
        let pending = std::mem::take(&mut self.pending);
        self.store
            .lock()
            .unwrap()
            .blobs
            .entry(self.name.clone())
            .or_default()
            .extend_from_slice(&pending);
        Ok(())
    }

    async fn sync(&mut self) -> Result<(), StateError> {
        self.flush().await
    }

    async fn close(mut self: Box<Self>) -> Result<(), StateError> {
        self.flush().await
    }
}

impl MemoryStore {
    fn publish(
        &self,
        expected: &Map<String, Value>,
        fields: &Map<String, Value>,
        definition: Option<&[u8]>,
        metadata: &Map<String, Value>,
        invalidate_finished: bool,
    ) -> Result<(), String> {
        let mut data = self.0.lock().unwrap();
        if &data.state != expected {
            return Err("resume conflict: state changed since planning".into());
        }
        let mut next = data.state.clone();
        if !next.contains_key("definition_revision") && data.blobs.contains_key("definition.json") {
            return Err("saved definition has no committed revision".into());
        }
        next.extend(fields.clone());
        if let Some(bytes) = definition {
            resume_write_failure("snapshot").map_err(|e| e.to_string())?;
            let id = secure_token_hex(16).map_err(|e| e.to_string())?;
            data.blobs
                .insert(format!("definition-revisions/{id}.json"), bytes.to_vec());
            let metadata = revision::prepare(&next, bytes, metadata);
            revision::append(&mut next, id, &metadata)?;
        }
        resume_write_failure("metadata").map_err(|e| e.to_string())?;
        if invalidate_finished {
            resume_write_failure("terminal-marker").map_err(|e| e.to_string())?;
        }
        data.state = next;
        if invalidate_finished {
            data.blobs.remove("finished");
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl StateStore for MemoryStore {
    fn cursor_enter(&self, _path: &[String], _frame: Value) -> Result<(), StateError> {
        unreachable!("resume publication tests do not execute stages")
    }
    fn cursor_complete(&self, _path: &[String]) -> Result<(), StateError> {
        unreachable!("resume publication tests do not execute stages")
    }
    async fn publish_stage_outputs(
        &self,
        _local: &dyn StateStore,
        _produced_keys: &[String],
        _cursor_path: &[String],
    ) -> Result<(), StateError> {
        unreachable!("resume publication tests do not execute stages")
    }
    async fn publish_branch_outputs(
        &self,
        _local: &dyn StateStore,
        _branch_path: &[String],
        _namespace: &str,
    ) -> Result<(), StateError> {
        unreachable!("resume publication tests do not execute stages")
    }
    fn state_tree(&self) -> Map<String, Value> {
        self.0.lock().unwrap().state.clone()
    }
    fn write_state(&self, state: &Map<String, Value>) -> Result<(), StateError> {
        self.0.lock().unwrap().state = state.clone();
        Ok(())
    }
    fn publish_resume_conditional(
        &self,
        expected: &Map<String, Value>,
        fields: &Map<String, Value>,
        definition: Option<&[u8]>,
        metadata: &Map<String, Value>,
    ) -> Result<(), String> {
        self.publish(expected, fields, definition, metadata, true)
    }
    fn initialize_definition(&self, bytes: &[u8]) -> Result<(), String> {
        self.publish(
            &self.state_tree(),
            &Map::new(),
            Some(bytes),
            &Map::new(),
            false,
        )
    }
    fn recover_resume(&self) -> Result<bool, String> {
        Ok(false)
    }
    fn open(&self, name: &str, mode: BlobMode) -> Result<Box<dyn StateBlob>, StateError> {
        if !matches!(mode, BlobMode::Read) {
            return Err(StateError::Other("read-only test blob".into()));
        }
        let bytes = self
            .0
            .lock()
            .unwrap()
            .blobs
            .get(name)
            .cloned()
            .ok_or_else(|| StateError::Io(std::io::Error::from(std::io::ErrorKind::NotFound)))?;
        Ok(Box::new(Cursor::new(bytes)))
    }
    async fn append_stream(&self, name: &str) -> Result<Box<dyn StreamWriter>, StateError> {
        super::filesystem::validate_blob_name(name)?;
        let mut data = self.0.lock().unwrap();
        if !data.stream_writers.insert(name.to_owned()) {
            return Err(StateError::Other("stream already has a live writer".into()));
        }
        data.blobs.entry(name.to_owned()).or_default();
        Ok(Box::new(MemoryStreamWriter {
            store: self.0.clone(),
            name: name.to_owned(),
            pending: Vec::new(),
        }))
    }

    fn read_stream(
        &self,
        name: &str,
        range: std::ops::Range<u64>,
    ) -> Result<StreamChunk, StateError> {
        super::filesystem::validate_blob_name(name)?;
        let data = self.0.lock().unwrap();
        let bytes = data
            .blobs
            .get(name)
            .ok_or_else(|| StateError::Io(std::io::Error::from(std::io::ErrorKind::NotFound)))?;
        let len = bytes.len() as u64;
        let start = usize::try_from(range.start).unwrap_or(usize::MAX);
        let end = usize::try_from(range.end)
            .unwrap_or(usize::MAX)
            .min(bytes.len());
        let bytes = if start < end {
            bytes[start..end].to_vec()
        } else {
            Vec::new()
        };
        Ok(StreamChunk { len, bytes })
    }

    fn exists(&self, name: &str) -> bool {
        self.0.lock().unwrap().blobs.contains_key(name)
    }
    fn read_field(&self, field: &str) -> Option<Value> {
        self.state_tree()
            .get(field)
            .filter(|v| !v.is_null())
            .cloned()
    }
    fn get_field(&self, field: &str) -> Option<Value> {
        self.read_field(field)
    }
    fn read_str(&self, field: &str) -> String {
        self.read_field(field)
            .and_then(|v| v.as_str().map(str::to_owned))
            .unwrap_or_default()
    }
    fn patch(&self, delete: &[String], fields: &Map<String, Value>) {
        let mut data = self.0.lock().unwrap();
        for key in delete {
            data.state.remove(key);
        }
        data.state.extend(fields.clone());
    }
    fn patch_map_entry(&self, key: &str, entry_id: &str, value: Option<Value>) {
        patch_map(&mut self.0.lock().unwrap().state, key, entry_id, value);
    }
    fn clear_finished(&self) -> Result<(), String> {
        self.0.lock().unwrap().blobs.remove("finished");
        Ok(())
    }
    fn publish_blob_if_absent(&self, name: &str, bytes: &[u8]) -> Result<bool, StateError> {
        let mut data = self.0.lock().unwrap();
        if data.blobs.contains_key(name) {
            return Ok(false);
        }
        data.blobs.insert(name.to_owned(), bytes.to_vec());
        Ok(true)
    }
    fn delete_blob(&self, name: &str) -> Result<(), StateError> {
        self.0.lock().unwrap().blobs.remove(name);
        Ok(())
    }
    fn read_usage_checkpoint(&self) -> Result<Option<Vec<u8>>, StateError> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .blobs
            .get("usage_checkpoint.json")
            .cloned())
    }
    fn write_usage_projections(
        &self,
        checkpoint: Option<&[u8]>,
        jsonl: &[u8],
        token_usage: Value,
        cost: Option<f64>,
        revision: u64,
    ) -> Result<crate::usage::RunUsage, StateError> {
        let mut data = self.0.lock().unwrap();
        if let Some(bytes) = checkpoint {
            data.blobs
                .insert("usage_checkpoint.json".into(), bytes.to_vec());
        }
        data.blobs
            .insert(super::contracts::TOKEN_USAGE_JSONL.into(), jsonl.to_vec());
        data.state.insert("token_usage".into(), token_usage);
        match cost {
            Some(cost) => {
                data.state
                    .insert("total_cost_usd".into(), serde_json::to_value(cost)?);
            }
            None => {
                data.state.remove("total_cost_usd");
            }
        }
        data.state
            .insert("usage_revision".into(), Value::from(revision));
        Ok(crate::usage::RunUsage::from_tree(&data.state))
    }
    fn accumulate_token_usage(&self, _: &HashMap<String, i64>) {}
    fn write_terminal_state(&self, _: i32) {}
    async fn data_uri(&self, key: &str) -> Result<String, MissingArtifact> {
        Err(MissingArtifact { key: key.into() })
    }
    async fn content(
        &self,
        _: &str,
        _: Option<&str>,
    ) -> Result<String, Box<dyn std::error::Error>> {
        Err("unsupported".into())
    }
    async fn is_registered(&self, _: &str) -> bool {
        false
    }
    async fn path_for_uri(&self, _: &Uri) -> Result<String, Box<dyn std::error::Error>> {
        Err("unsupported".into())
    }
    async fn commit(&self, _: &str, _: &str) -> Result<(), Box<dyn std::error::Error>> {
        Err("unsupported".into())
    }
    async fn write_into_registry(
        &self,
        _: &Uri,
        _: &str,
    ) -> Result<String, Box<dyn std::error::Error>> {
        Err("unsupported".into())
    }
    async fn keys(&self) -> Vec<String> {
        Vec::new()
    }
    async fn fork(
        &self,
        _: &str,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
        Err("unsupported".into())
    }
}

fn read_definition(state: &StateData) -> Vec<u8> {
    let mut bytes = Vec::new();
    state
        .open_blob("definition.json", BlobMode::Read)
        .unwrap()
        .read_to_end(&mut bytes)
        .unwrap();
    bytes
}

struct Registration(String);
impl Drop for Registration {
    fn drop(&mut self) {
        StateData::unregister_backend_resolver(&self.0);
    }
}

#[test]
fn memory_marker_invalidation_is_atomic_with_conditional_commit() {
    for definition in [None, Some(b"successor".as_slice())] {
        let memory = MemoryStore::default();
        memory.initialize_definition(b"initial").unwrap();
        memory
            .0
            .lock()
            .unwrap()
            .blobs
            .insert("finished".into(), b"original".to_vec());
        let expected = memory.state_tree();
        set_resume_write_failure(Some("terminal-marker"));
        let result =
            memory.publish_resume_conditional(&expected, &Map::new(), definition, &Map::new());
        set_resume_write_failure(None);
        assert!(result.unwrap_err().contains("terminal-marker"));
        assert_eq!(memory.state_tree(), expected);
        assert!(memory.exists("finished"));
        memory
            .publish_resume_conditional(&expected, &Map::new(), definition, &Map::new())
            .unwrap();
        assert!(!memory.exists("finished"));
    }
}

#[test]
fn publication_contract_for_filesystem_and_memory() {
    for filesystem in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let id = format!("publication-contract-{}", secure_token_hex(8).unwrap());
        let resolver_id = id.clone();
        let memory = MemoryStore::default();
        if filesystem {
            std::fs::write(dir.path().join("state.json"), "{}").unwrap();
            let root = dir.path().to_path_buf();
            StateData::register_backend_resolver(&id, move |candidate| {
                (candidate == resolver_id).then(|| {
                    Ok(Box::new(FileSystemStateStore::from_path(root.clone()))
                        as Box<dyn StateStore + Send + Sync>)
                })
            });
        } else {
            let backend = memory.clone();
            StateData::register_backend_resolver(&id, move |candidate| {
                (candidate == resolver_id)
                    .then(|| Ok(Box::new(backend.clone()) as Box<dyn StateStore + Send + Sync>))
            });
        }
        let _registration = Registration(id.clone());
        let state = StateData::open(&id).unwrap();
        if filesystem {
            std::fs::write(dir.path().join("finished"), b"original").unwrap();
        } else {
            memory
                .0
                .lock()
                .unwrap()
                .blobs
                .insert("finished".into(), b"original".to_vec());
        }
        state.initialize_definition(b"initial snapshot").unwrap();
        assert!(
            state.exists("finished"),
            "initialization must retain marker"
        );
        let initial = state.state_tree();
        for fault in ["snapshot", "metadata"] {
            set_resume_write_failure(Some(fault));
            let result = state.publish_resume_conditional(
                &initial,
                &Map::new(),
                Some(b"failed snapshot"),
                &Map::new(),
            );
            set_resume_write_failure(None);
            assert!(result.is_err(), "{filesystem}: {fault}");
            drop(state.store_handle());
            let restarted = StateData::open(&id).unwrap();
            assert_eq!(restarted.state_tree(), initial);
            assert_eq!(read_definition(&restarted), b"initial snapshot");
            assert!(restarted.exists("finished"));
        }
        let barrier = Arc::new(Barrier::new(3));
        let writers: Vec<_> = (0..2)
            .map(|index| {
                let store = state.store_handle();
                let expected = initial.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    store
                        .publish_resume_conditional(
                            &expected,
                            &Map::new(),
                            Some(format!("winner {index}").as_bytes()),
                            &Map::new(),
                        )
                        .is_ok()
                })
            })
            .collect();
        barrier.wait();
        assert_eq!(
            writers
                .into_iter()
                .map(|thread| usize::from(thread.join().unwrap()))
                .sum::<usize>(),
            1
        );
        assert!(
            !state.exists("finished"),
            "successful resume retained marker"
        );
        let committed = state.state_tree();
        let revision = committed["definition_revision"].as_str().unwrap();
        let bytes = state.read_definition_revision(revision).unwrap();
        // The mutable compatibility alias is deliberately stale on restart.
        if filesystem {
            std::fs::write(dir.path().join("definition.json"), b"stale alias").unwrap();
        } else {
            memory
                .0
                .lock()
                .unwrap()
                .blobs
                .insert("definition.json".into(), b"stale alias".to_vec());
        }
        drop(state);
        let restarted = StateData::open(&id).unwrap();
        assert_eq!(restarted.state_tree(), committed);
        assert_eq!(read_definition(&restarted), bytes);
        assert!(!restarted.store_handle().recover_resume().unwrap());
        assert_eq!(restarted.state_tree(), committed);
    }
}

#[test]
fn snapshot_metadata_contract_for_filesystem_and_memory() {
    let legacy = b" \n{\"default_model\":\"cmd/parent\"} \n";
    let selection = serde_json::json!({
        "requested": "profile/snapshot", "model": "cmd/resolved"
    });
    let valid = serde_json::to_vec(&serde_json::json!({
        "default_model": "cmd/resolved", "resolved_model_selection": selection
    }))
    .unwrap();
    let mut valid_entries = Vec::new();
    for filesystem in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let initial = serde_json::json!({
            "attempt": 1, "model_override": "profile/parent"
        })
        .as_object()
        .unwrap()
        .clone();
        let memory = MemoryStore::default();
        let store: Box<dyn StateStore + Send + Sync> = if filesystem {
            std::fs::write(
                dir.path().join("state.json"),
                serde_json::to_vec(&initial).unwrap(),
            )
            .unwrap();
            Box::new(FileSystemStateStore::from_path(dir.path().to_path_buf()))
        } else {
            memory.write_state(&initial).unwrap();
            Box::new(memory)
        };
        store.initialize_definition(legacy).unwrap();
        let initial = store.state_tree();
        let fields = serde_json::json!({
            "attempt": 2, "model_override": "profile/child"
        })
        .as_object()
        .unwrap()
        .clone();
        let malformed = b"\xff{not a snapshot\n";
        store
            .publish_resume_conditional(&initial, &fields, Some(malformed), &Map::new())
            .unwrap();
        let imported = store.state_tree();
        let history = imported["definition_history"].as_array().unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(history[0]["attempt"], 1);
        assert_eq!(history[0]["requested_selection"], "profile/parent");
        assert_eq!(history[0]["resolved_selection"], "cmd/parent");
        assert_eq!(history[0]["predecessor"], Value::Null);
        assert_eq!(history[1]["attempt"], 2);
        assert_eq!(history[1]["requested_selection"], "profile/child");
        assert_eq!(history[1]["predecessor"], history[0]["id"]);
        assert!(history[1].get("resolved_selection").is_none());
        for (entry, bytes) in history
            .iter()
            .zip([legacy.as_slice(), malformed.as_slice()])
        {
            assert!(entry["timestamp"]
                .as_str()
                .is_some_and(|value| !value.is_empty()));
            assert_eq!(
                store
                    .read_definition_revision(entry["id"].as_str().unwrap())
                    .unwrap(),
                bytes
            );
        }
        let metadata = serde_json::json!({"reason": "contract"})
            .as_object()
            .unwrap()
            .clone();
        store
            .publish_resume_conditional(&imported, &Map::new(), Some(&valid), &metadata)
            .unwrap();
        let committed = store.state_tree();
        let mut entry = committed["definition_history"][2]
            .as_object()
            .unwrap()
            .clone();
        assert_eq!(entry["requested_selection"], "profile/snapshot");
        assert_eq!(entry["resolved_selection"], selection);
        assert_eq!(entry["reason"], "contract");
        assert_eq!(entry["attempt"], 2);
        assert_eq!(entry["predecessor"], history[1]["id"]);
        assert_eq!(
            store
                .read_definition_revision(entry["id"].as_str().unwrap())
                .unwrap(),
            valid
        );
        for generated in ["id", "predecessor", "timestamp"] {
            entry.remove(generated);
        }
        valid_entries.push(entry);
    }
    assert_eq!(valid_entries[0], valid_entries[1]);
}

#[test]
fn ordinary_and_rewind_publications_conflict_in_both_orders() {
    crate::test_support::with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            for rewind_first in [false, true] {
                let id = format!("publication-order-{rewind_first}");
                let initial = serde_json::json!({"id": id, "attempt": 1});
                let store =
                    FileSystemStateStore::create(&id, initial.as_object().unwrap(), false).unwrap();
                store.initialize_definition(b"A").unwrap();
                let expected = store.state_tree();
                let mut child_fields = expected.clone();
                child_fields.insert("attempt".into(), Value::from(2));
                if rewind_first {
                    std::fs::remove_file(store.root_dir().join("definition.json")).unwrap();
                    let child = store
                        .fork_to_stage_conditional(&expected, &[], &child_fields, Some(b"B"))
                        .await
                        .unwrap();
                    assert_eq!(store.state_tree(), expected);
                    let result = store.publish_resume_conditional(
                        &expected,
                        &Map::new(),
                        Some(b"C"),
                        &Map::new(),
                    );
                    assert!(result.unwrap_err().contains("newer attempt"));
                    assert_eq!(store.state_tree(), expected);
                    let child_state = child.state_tree();
                    assert_eq!(
                        child_state["definition_history"].as_array().unwrap().len(),
                        2
                    );
                    assert_eq!(
                        child_state["definition_history"][1]["predecessor"],
                        expected["definition_revision"]
                    );
                    assert_eq!(
                        child
                            .read_definition_revision(
                                expected["definition_revision"].as_str().unwrap()
                            )
                            .unwrap(),
                        b"A"
                    );
                } else {
                    store
                        .publish_resume_conditional(&expected, &Map::new(), Some(b"C"), &Map::new())
                        .unwrap();
                    let committed = store.state_tree();
                    let result = store
                        .fork_to_stage_conditional(&expected, &[], &child_fields, Some(b"B"))
                        .await;
                    assert!(result.unwrap_err().to_string().contains("conflict"));
                    assert_eq!(store.state_tree(), committed);
                    assert!(!attempt_dir_path(&id, 2).exists());
                }
            }
        });
    });
}

#[test]
fn filesystem_stage_fork_rejects_stale_plans() {
    crate::test_support::with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let id = "publication-stale-fork";
            let mut initial = Map::new();
            initial.insert("id".into(), Value::String(id.into()));
            let store = FileSystemStateStore::create(id, &initial, false).unwrap();
            let expected = store.state_tree();
            let mut changed = expected.clone();
            changed.insert("status".into(), Value::String("changed".into()));
            store.write_state(&changed).unwrap();
            let result = store
                .fork_to_stage_conditional(&expected, &[], &expected, None)
                .await;
            assert!(result.unwrap_err().to_string().contains("conflict"));
            assert_eq!(store.state_tree(), changed);
            assert!(!attempt_dir_path(id, 2).exists());
            store
                .fork_to_stage_conditional(&changed, &[], &changed, None)
                .await
                .unwrap();
            // Even unchanged parent state cannot publish a second successor.
            let result = store
                .fork_to_stage_conditional(&changed, &[], &changed, None)
                .await;
            assert!(result.unwrap_err().to_string().contains("conflict"));
        });
    });
}

#[test]
fn alias_only_resume_and_fork_require_a_committed_predecessor() {
    crate::test_support::with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let fields = serde_json::json!({"id": "gr-uncommitted", "attempt": 1})
                .as_object()
                .unwrap()
                .clone();
            let store = FileSystemStateStore::create("gr-uncommitted", &fields, false).unwrap();
            std::fs::write(store.root_dir().join("definition.json"), b"uncommitted").unwrap();
            let expected = store.state_tree();
            let state_before = std::fs::read(store.state_file()).unwrap();
            let entries = || {
                std::fs::read_dir(store.root_dir().parent().unwrap())
                    .unwrap()
                    .count()
            };
            let before = entries();
            for replacement in [None, Some(b"replacement".as_slice())] {
                assert!(store
                    .publish_resume_conditional(&expected, &Map::new(), replacement, &Map::new())
                    .is_err());
                assert!(store
                    .fork_to_stage_conditional(&expected, &[], &expected, replacement)
                    .await
                    .is_err());
                assert_eq!(entries(), before);
                assert_eq!(std::fs::read(store.state_file()).unwrap(), state_before);
                assert_eq!(
                    std::fs::read(store.root_dir().join("definition.json")).unwrap(),
                    b"uncommitted"
                );
            }
            std::fs::remove_file(store.root_dir().join("definition.json")).unwrap();
            store.initialize_definition(b"committed").unwrap();
            for revision in [
                Value::Null,
                Value::from(42),
                Value::from("missing"),
                Value::from(""),
            ] {
                let mut invalid = store.state_tree();
                invalid.insert("definition_revision".into(), revision);
                store.write_state(&invalid).unwrap();
                let state_before = std::fs::read(store.state_file()).unwrap();
                assert!(store
                    .fork_to_stage_conditional(&invalid, &[], &invalid, Some(b"replacement"))
                    .await
                    .is_err());
                assert_eq!(entries(), before);
                assert_eq!(std::fs::read(store.state_file()).unwrap(), state_before);
            }
        });
    });
}
