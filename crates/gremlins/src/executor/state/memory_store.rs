//! Directoryless state store shared by tests.

use super::contracts::{
    CheckpointAppend, CheckpointSnapshot, CheckpointVersion, CheckpointWrite, MissingArtifact,
    StateError, StateStore, StreamChunk, StreamWriter, STREAM_PART_SIZE,
};
use super::fields::patch_map;
use super::*;
use std::sync::Mutex;

pub(super) fn read_map_checkpoint(
    state: &Map<String, Value>,
) -> Result<CheckpointSnapshot, StateError> {
    Ok(CheckpointSnapshot::from_bytes(serde_json::to_vec(state)?))
}

pub(super) fn replace_map_checkpoint(
    state: &mut Map<String, Value>,
    expected: &CheckpointVersion,
    replacement: &[u8],
) -> Result<CheckpointWrite, StateError> {
    let next: Map<String, Value> = serde_json::from_slice(replacement)?;
    let current = read_map_checkpoint(state)?;
    if !expected.matches(current.bytes()) {
        return Ok(CheckpointWrite::Conflict);
    }
    *state = next;
    Ok(CheckpointWrite::Applied)
}

#[derive(Debug, Default)]
struct MemoryData {
    state: Map<String, Value>,
    blobs: HashMap<String, Vec<u8>>,
    stream_writers: std::collections::HashSet<String>,
    partial_stream_failure: Option<usize>,
    stream_writes_blocked: bool,
}

fn materialize_memory(data: &MemoryData, state: &mut Map<String, Value>) -> Result<(), StateError> {
    let name = history::journal_name(history::JOURNAL_SLOT)?;
    history::materialize_bytes(
        state,
        data.blobs.get(name).map(Vec::as_slice).unwrap_or(&[]),
    )
}

#[derive(Debug, Clone, Default)]
pub(crate) struct MemoryStore(Arc<Mutex<MemoryData>>);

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
        {
            let mut data = self.store.lock().unwrap();
            if let Some(prefix) = data.partial_stream_failure.take() {
                data.blobs
                    .entry(self.name.clone())
                    .or_default()
                    .extend_from_slice(&bytes[..prefix.min(bytes.len())]);
                data.stream_writes_blocked = true;
                return Err(StateError::Other(
                    "injected partial stream write failure".into(),
                ));
            }
            if data.stream_writes_blocked {
                return Err(StateError::Other("injected stream write outage".into()));
            }
        }
        let room = STREAM_PART_SIZE - self.pending.len();
        if bytes.len() < room {
            self.pending.extend_from_slice(bytes);
            return Ok(());
        }
        let (prefix, remainder) = bytes.split_at(room);
        self.pending.extend_from_slice(prefix);
        self.flush().await?;
        for chunk in remainder.chunks(STREAM_PART_SIZE) {
            self.pending.extend_from_slice(chunk);
            self.flush().await?;
        }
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
    pub(crate) fn fail_stream_write_after(&self, bytes: usize) {
        self.0.lock().unwrap().partial_stream_failure = Some(bytes);
    }

    pub(crate) fn resume_stream_writes(&self) {
        self.0.lock().unwrap().stream_writes_blocked = false;
    }

    fn publish(
        &self,
        expected: &Map<String, Value>,
        fields: &Map<String, Value>,
        definition: Option<&[u8]>,
        metadata: &Map<String, Value>,
        invalidate_finished: bool,
    ) -> Result<(), String> {
        let mut data = self.0.lock().unwrap();
        let mut current = data.state.clone();
        materialize_memory(&data, &mut current).map_err(|error| error.to_string())?;
        if &current != expected {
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
        let data = self.0.lock().unwrap();
        let mut state = data.state.clone();
        if materialize_memory(&data, &mut state).is_err() {
            history::suppress_failed_replay(&mut state);
        }
        state
    }
    fn read_checkpoint(&self) -> Result<CheckpointSnapshot, StateError> {
        read_map_checkpoint(&self.0.lock().unwrap().state)
    }
    fn replace_checkpoint(
        &self,
        expected: &CheckpointVersion,
        replacement: &[u8],
    ) -> Result<CheckpointWrite, StateError> {
        replace_map_checkpoint(&mut self.0.lock().unwrap().state, expected, replacement)
    }
    fn replace_checkpoint_with_append(
        &self,
        expected: &CheckpointVersion,
        replacement: &[u8],
        append: &CheckpointAppend,
    ) -> Result<CheckpointWrite, StateError> {
        let next: Map<String, Value> = serde_json::from_slice(replacement)?;
        append.checked_end()?;
        let name = history::journal_name(append.stream())?;
        let mut data = self.0.lock().unwrap();
        if !expected.matches(read_map_checkpoint(&data.state)?.bytes()) {
            return Ok(CheckpointWrite::Conflict);
        }
        let committed = usize::try_from(append.committed_bytes())
            .map_err(|_| StateError::Other("reserved stream boundary overflow".into()))?;
        if data.blobs.get(name).map_or(0, Vec::len) < committed {
            return Err(StateError::Other("truncated reserved stream".into()));
        }
        let bytes = data.blobs.entry(name.into()).or_default();
        bytes.truncate(committed);
        bytes.extend_from_slice(append.suffix());
        data.state = next;
        Ok(CheckpointWrite::Applied)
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
    fn read_blob(&self, name: &str) -> Result<Vec<u8>, StateError> {
        self.0
            .lock()
            .unwrap()
            .blobs
            .get(name)
            .cloned()
            .ok_or_else(|| StateError::Io(std::io::Error::from(std::io::ErrorKind::NotFound)))
    }
    fn list_blobs(&self, prefix: &str) -> Result<Vec<String>, StateError> {
        super::blob_names::validate_blob_name(prefix)?;
        let mut names: Vec<_> = self
            .0
            .lock()
            .unwrap()
            .blobs
            .keys()
            .filter(|name| name.starts_with(prefix))
            .cloned()
            .collect();
        names.sort();
        Ok(names)
    }
    async fn append_stream(&self, name: &str) -> Result<Box<dyn StreamWriter>, StateError> {
        super::blob_names::validate_blob_write_name(name)?;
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
        super::blob_names::validate_blob_name(name)?;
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

    fn try_exists(&self, name: &str) -> Result<bool, StateError> {
        super::blob_names::validate_blob_name(name)?;
        Ok(self.0.lock().unwrap().blobs.contains_key(name))
    }

    fn state_uri_display(&self) -> String {
        format!("memory-state:{:p}", Arc::as_ptr(&self.0))
    }

    fn artifact_uri_display(&self) -> String {
        format!("memory-artifacts:{:p}", Arc::as_ptr(&self.0))
    }

    fn blob_uri_display(&self, name: &str) -> String {
        format!("memory-blob:{:p}/{name}", Arc::as_ptr(&self.0))
    }
    fn read_field(&self, field: &str) -> Option<Value> {
        self.0
            .lock()
            .unwrap()
            .state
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
        let _ = self.try_patch(delete, fields);
    }
    fn try_patch(&self, delete: &[String], fields: &Map<String, Value>) -> Result<(), StateError> {
        let mut data = self.0.lock().unwrap();
        for key in delete {
            data.state.remove(key);
        }
        data.state.extend(fields.clone());
        Ok(())
    }
    fn patch_map_entry(&self, key: &str, entry_id: &str, value: Option<Value>) {
        patch_map(&mut self.0.lock().unwrap().state, key, entry_id, value);
    }
    fn clear_finished(&self) -> Result<(), String> {
        self.0.lock().unwrap().blobs.remove("finished");
        Ok(())
    }
    fn publish_blob_if_absent(&self, name: &str, bytes: &[u8]) -> Result<bool, StateError> {
        blob_names::validate_blob_write_name(name)?;
        let mut data = self.0.lock().unwrap();
        if data.blobs.contains_key(name) {
            return Ok(false);
        }
        data.blobs.insert(name.to_owned(), bytes.to_vec());
        Ok(true)
    }
    fn delete_blob(&self, name: &str) -> Result<(), StateError> {
        blob_names::validate_blob_write_name(name)?;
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
    async fn write_usage_projections(
        &self,
        checkpoint: Option<Vec<u8>>,
        jsonl: Vec<u8>,
        token_usage: Value,
        revision: u64,
    ) -> Result<crate::usage::RunUsage, StateError> {
        let mut data = self.0.lock().unwrap();
        if let Some(bytes) = checkpoint {
            data.blobs.insert("usage_checkpoint.json".into(), bytes);
        }
        data.blobs
            .insert(super::contracts::TOKEN_USAGE_JSONL.into(), jsonl);
        data.state.insert("token_usage".into(), token_usage);
        data.state
            .insert("usage_revision".into(), Value::from(revision));
        Ok(crate::usage::RunUsage::from_tree(&data.state))
    }
    fn accumulate_token_usage(&self, _: &HashMap<String, i64>) {}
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
