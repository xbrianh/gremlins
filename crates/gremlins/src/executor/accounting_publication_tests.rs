//! Test-local storage seam for durable publication faults; namespace protection forwards unchanged.
use super::*;
use crate::artifacts::uri::Uri;
use crate::executor::state::contracts::{
    CheckpointAppend, CheckpointRecovery, CheckpointReplacement, CheckpointSnapshot,
    CheckpointVersion, CheckpointWrite, DurableCheckpointReplacement, LockedNamespace,
    MissingArtifact, StreamChunk, StreamWriter,
};
use serde_json::Map;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Clone, Copy, Debug)]
pub(super) enum Fault {
    Sibling,
    Guarded(&'static str),
    Uncertain,
}

#[derive(Debug)]
pub(super) struct PublicationStore {
    inner: Arc<dyn StateStore>,
    fault: Fault,
    pub(super) calls: AtomicUsize,
}

impl PublicationStore {
    pub(super) fn new(inner: Arc<dyn StateStore>, fault: Fault) -> Arc<Self> {
        Arc::new(Self {
            inner,
            fault,
            calls: AtomicUsize::new(0),
        })
    }
}

// Keep the private state delegation macro's sync form local. Async methods are
// written explicitly so async_trait sees their signatures before expansion.
macro_rules! delegate {
    (fn $name:ident(&self $(, $arg:ident: $ty:ty)*) -> $ret:ty) => {
        fn $name(&self $(, $arg: $ty)*) -> $ret { self.inner.$name($($arg),*) }
    };
}

#[async_trait::async_trait]
impl StateStore for PublicationStore {
    async fn replace_checkpoint_with_replacements(
        &self,
        expected: CheckpointVersion,
        replacement: Vec<u8>,
        replacements: Vec<CheckpointReplacement>,
    ) -> Result<CheckpointWrite, StateError> {
        // Ignore empty recovery snapshots before a billed request arrives.
        let candidate: Value = serde_json::from_slice(&replacement)?;
        if candidate["usage_revision"].as_u64().unwrap_or(0) > 0 {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                match self.fault {
                    Fault::Sibling | Fault::Guarded(_) => {
                        let snapshot = self.inner.read_checkpoint()?;
                        let mut current = snapshot.decode_object()?;
                        let (key, value) = match self.fault {
                            Fault::Sibling => ("cmd", json!(["sh", "-c", "echo concurrent"])),
                            Fault::Guarded("token_usage") => {
                                ("token_usage", json!({"prompt_tokens": 99}))
                            }
                            Fault::Guarded(key) => (key, json!(null)),
                            Fault::Uncertain => unreachable!(),
                        };
                        current.insert(key.into(), value);
                        assert_eq!(
                            self.inner.replace_checkpoint(
                                snapshot.version(),
                                &serde_json::to_vec(&current)?
                            )?,
                            CheckpointWrite::Applied
                        );
                        // Let the backend detect the real stale precondition.
                    }
                    Fault::Uncertain => {
                        // A complete write can be visible despite an uncertain barrier.
                        assert_eq!(
                            self.inner
                                .replace_checkpoint_with_replacements(
                                    expected,
                                    replacement,
                                    replacements
                                )
                                .await?,
                            CheckpointWrite::Applied
                        );
                        return Err(StateError::Other(
                            "injected uncertain projection durability".into(),
                        ));
                    }
                }
            }
        }
        self.inner
            .replace_checkpoint_with_replacements(expected, replacement, replacements)
            .await
    }

    delegate!(fn recover_checkpoint(&self) -> Result<CheckpointRecovery, StateError>);
    delegate!(fn replace_checkpoint_durable(&self, replacement: &DurableCheckpointReplacement) -> Result<CheckpointWrite, StateError>);
    delegate!(fn read_checkpoint(&self) -> Result<CheckpointSnapshot, StateError>);
    delegate!(fn replace_checkpoint(&self, expected: &CheckpointVersion, replacement: &[u8]) -> Result<CheckpointWrite, StateError>);
    delegate!(fn replace_checkpoint_with_append(&self, expected: &CheckpointVersion, replacement: &[u8], append: &CheckpointAppend) -> Result<CheckpointWrite, StateError>);
    delegate!(fn state_tree(&self) -> Map<String, Value>);
    delegate!(fn write_state(&self, data: &Map<String, Value>) -> Result<(), StateError>);
    delegate!(fn read_stream(&self, name: &str, range: std::ops::Range<u64>) -> Result<StreamChunk, StateError>);
    delegate!(fn read_blob(&self, name: &str) -> Result<Vec<u8>, StateError>);
    delegate!(fn list_blobs(&self, prefix: &str) -> Result<Vec<String>, StateError>);
    delegate!(fn try_exists(&self, name: &str) -> Result<bool, StateError>);
    delegate!(fn publish_blob_if_absent(&self, name: &str, bytes: &[u8]) -> Result<bool, StateError>);
    delegate!(fn delete_blob(&self, name: &str) -> Result<(), StateError>);
    delegate!(fn read_str(&self, field: &str) -> String);
    delegate!(fn read_field(&self, field: &str) -> Option<Value>);
    delegate!(fn get_field(&self, field: &str) -> Option<Value>);
    delegate!(fn state_uri_display(&self) -> String);
    delegate!(fn artifact_uri_display(&self) -> String);
    delegate!(fn blob_uri_display(&self, name: &str) -> String);

    async fn append_stream(&self, name: &str) -> Result<Box<dyn StreamWriter>, StateError> {
        self.inner.append_stream(name).await
    }
    async fn drain_writers(&self) {
        self.inner.drain_writers().await;
    }
    async fn lock_namespace(&self) -> Result<Box<dyn LockedNamespace + '_>, StateError> {
        self.inner.lock_namespace().await
    }

    async fn reserve_checkpoint_writer(
        &self,
    ) -> Result<crate::executor::state::contracts::RegisteredCheckpointWriter, StateError> {
        self.inner.reserve_checkpoint_writer().await
    }

    async fn data_uri(&self, key: &str) -> Result<String, MissingArtifact> {
        self.inner.data_uri(key).await
    }
    async fn read_bound_bytes(&self, key: &str) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        self.inner.read_bound_bytes(key).await
    }
    async fn copy_bound_to(
        &self,
        key: &str,
        destination: &std::path::Path,
    ) -> Result<bool, Box<dyn std::error::Error>> {
        self.inner.copy_bound_to(key, destination).await
    }
    async fn commit(&self, key: &str, path: &str) -> Result<(), Box<dyn std::error::Error>> {
        self.inner.commit(key, path).await
    }
    async fn write_bound_bytes(
        &self,
        uri: &Uri,
        bytes: &[u8],
    ) -> Result<String, Box<dyn std::error::Error>> {
        self.inner.write_bound_bytes(uri, bytes).await
    }
    async fn copy_into_registry(
        &self,
        uri: &Uri,
        source: &std::path::Path,
    ) -> Result<String, Box<dyn std::error::Error>> {
        self.inner.copy_into_registry(uri, source).await
    }

    async fn read_bindings(&self) -> Result<std::collections::HashMap<String, String>, StateError> {
        self.inner.read_bindings().await
    }

    async fn keys(&self) -> Vec<String> {
        self.inner.keys().await
    }
    async fn bound_regular_files(
        &self,
        keys: &[String],
    ) -> Result<std::collections::HashSet<String>, Box<dyn std::error::Error>> {
        self.inner.bound_regular_files(keys).await
    }
    async fn prepare_binding_namespace(
        &self,
        name: &str,
        remove_blob: &str,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
        self.inner
            .prepare_binding_namespace(name, remove_blob)
            .await
    }
}

#[tokio::test]
async fn guarded_changes_and_uncertain_errors_do_not_retry_projection() {
    for fault in [
        Fault::Guarded("token_usage"),
        Fault::Guarded("usage_revision"),
        Fault::Uncertain,
    ] {
        let (dir, inner) = seed(json!({"cmd": "keep"}));
        let store = PublicationStore::new(inner, fault);
        let entry = record("publication-failure", "execution", "request", 7);
        let line = log_line(&entry);
        let mut journal = NativeJournal::load(store.clone()).await.unwrap();
        assert!(journal.prepare(store.clone(), &entry, &line).await.unwrap());
        let log = RunLog::start(store.clone(), "publication-failure".into(), None);
        log.durable_append(line.clone()).await.unwrap();
        log.close().await.unwrap();
        let error = journal
            .project(store.clone(), true, Some("request"))
            .await
            .unwrap_err();
        assert!(!error.to_string().is_empty());
        assert_eq!(store.calls.load(Ordering::SeqCst), 1, "{fault:?}");
        assert_eq!(std::fs::read(dir.path().join("log")).unwrap(), line);
        let state = read_json(dir.path(), "state.json");
        assert_eq!(state["cmd"], "keep");
        if matches!(fault, Fault::Guarded(_)) {
            assert!(!dir.path().join("token_usage.jsonl").exists());
            assert!(!dir.path().join("usage_checkpoint.json").exists());
        }
        for name in ledger_files(dir.path()).keys() {
            assert!(
                !name.contains(".tmp"),
                "temporary publication file leaked: {name}"
            );
        }
        match fault {
            Fault::Guarded("token_usage") => {
                assert_eq!(state["token_usage"], json!({"prompt_tokens": 99}))
            }
            Fault::Guarded(_) => assert_eq!(state["usage_revision"], Value::Null),
            Fault::Uncertain => {
                assert_eq!(state["usage_revision"], 1);
                assert_eq!(rows(dir.path())[0]["prompt_tokens"], 7);
            }
            Fault::Sibling => unreachable!(),
        }
    }
}
