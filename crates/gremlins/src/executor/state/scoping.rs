//! Key-restricted filesystem checkout wrapper.
use super::contracts::{
    CancellationToken, Checkout, CheckpointAppend, CheckpointSnapshot, CheckpointVersion,
    CheckpointWrite, MissingArtifact, StateError, StateStore, StreamChunk, StreamWriter,
};
use super::filesystem::FileSystemStateStore;
use crate::artifacts::uri::Uri;
use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};
use std::fmt::Debug;

// ---------------------------------------------------------------------------
// Delegation macros — reduce boilerplate for wrapper types that forward
// most StateStore calls to an inner field.
// ---------------------------------------------------------------------------

/// Generate simple delegation methods (`self.$field.method(args)`).
macro_rules! delegate {
    // Sync method with return
    ($field:ident, fn $name:ident(&self $(, $arg:ident: $aty:ty)*) -> $ret:ty) => {
        fn $name(&self $(, $arg: $aty)*) -> $ret {
            self.$field.$name($($arg),*)
        }
    };
    // Sync method without return
    ($field:ident, fn $name:ident(&self $(, $arg:ident: $aty:ty)*)) => {
        fn $name(&self $(, $arg: $aty)*) {
            self.$field.$name($($arg),*)
        }
    };
    // Async method with return
    ($field:ident, async fn $name:ident(&self $(, $arg:ident: $aty:ty)*) -> $ret:ty) => {
        async fn $name(&self $(, $arg: $aty)*) -> $ret {
            self.$field.$name($($arg),*).await
        }
    };
    // Public sync with return
    (pub $field:ident, fn $name:ident(&self $(, $arg:ident: $aty:ty)*) -> $ret:ty) => {
        pub fn $name(&self $(, $arg: $aty)*) -> $ret {
            self.$field.$name($($arg),*)
        }
    };
    // Public sync without return
    (pub $field:ident, fn $name:ident(&self $(, $arg:ident: $aty:ty)*)) => {
        pub fn $name(&self $(, $arg: $aty)*) {
            self.$field.$name($($arg),*)
        }
    };
    // Public async with return
    (pub $field:ident, async fn $name:ident(&self $(, $arg:ident: $aty:ty)*) -> $ret:ty) => {
        pub async fn $name(&self $(, $arg: $aty)*) -> $ret {
            self.$field.$name($($arg),*).await
        }
    };
    // pub(crate) sync with return
    (pub(crate) $field:ident, fn $name:ident(&self $(, $arg:ident: $aty:ty)*) -> $ret:ty) => {
        pub(crate) fn $name(&self $(, $arg: $aty)*) -> $ret {
            self.$field.$name($($arg),*)
        }
    };
    // pub(crate) sync without return
    (pub(crate) $field:ident, fn $name:ident(&self $(, $arg:ident: $aty:ty)*)) => {
        pub(crate) fn $name(&self $(, $arg: $aty)*) {
            self.$field.$name($($arg),*)
        }
    };
    // pub(crate) async with return
    (pub(crate) $field:ident, async fn $name:ident(&self $(, $arg:ident: $aty:ty)*) -> $ret:ty) => {
        pub(crate) async fn $name(&self $(, $arg: $aty)*) -> $ret {
            self.$field.$name($($arg),*).await
        }
    };
}

pub(super) use delegate;

// ---------------------------------------------------------------------------
// ScopedFileSystemStateStore — checkout wrapper
// ---------------------------------------------------------------------------

/// A [`FileSystemStateStore`] that only allows access to a
/// pre-approved set of keys. Owns a [`tempfile::TempDir`] so the checkout directory
/// is cleaned up when the store is dropped.
pub(super) struct ScopedFileSystemStateStore {
    pub(super) inner: FileSystemStateStore,
    pub(super) _temp: tempfile::TempDir,
    pub(super) allowed_keys: HashSet<String>,
}

impl ScopedFileSystemStateStore {
    fn check_key(&self, key: &str) -> Result<(), Box<dyn std::error::Error>> {
        if !self.allowed_keys.contains(key) {
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                format!("key {key:?} is not in the checked-out subset"),
            )));
        }
        Ok(())
    }
}

impl Debug for ScopedFileSystemStateStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScopedFileSystemStateStore")
            .field("inner", &self.inner)
            .field("allowed_keys", &self.allowed_keys)
            .finish()
    }
}

#[async_trait::async_trait]
impl StateStore for ScopedFileSystemStateStore {
    async fn append_stream(&self, name: &str) -> Result<Box<dyn StreamWriter>, StateError> {
        self.inner.append_stream(name).await
    }
    fn read_stream(
        &self,
        name: &str,
        range: std::ops::Range<u64>,
    ) -> Result<StreamChunk, StateError> {
        self.inner.read_stream(name, range)
    }

    async fn drain_writers(&self) {
        self.inner.drain_writers().await;
    }

    // --- state methods: delegate to inner ---

    delegate!(inner, fn cursor_enter(&self, path: &[String], frame: Value) -> Result<(), StateError>);
    async fn publish_stage_outputs(
        &self,
        local: &dyn StateStore,
        produced_keys: &[String],
        cursor_path: &[String],
    ) -> Result<(), StateError> {
        self.inner
            .publish_stage_outputs(local, produced_keys, cursor_path)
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
    async fn publish_stage_outputs_cancellable(
        &self,
        local: &dyn StateStore,
        produced_keys: &[String],
        cursor_path: &[String],
        cancellation: Option<CancellationToken>,
    ) -> Result<(), StateError> {
        self.inner
            .publish_stage_outputs_cancellable(local, produced_keys, cursor_path, cancellation)
            .await
    }
    delegate!(inner, fn read_checkpoint(&self) -> Result<CheckpointSnapshot, StateError>);
    delegate!(inner, fn replace_checkpoint(&self, expected: &CheckpointVersion, bytes: &[u8]) -> Result<CheckpointWrite, StateError>);
    delegate!(inner, fn replace_checkpoint_with_append(&self, expected: &CheckpointVersion, bytes: &[u8], append: &CheckpointAppend) -> Result<CheckpointWrite, StateError>);
    delegate!(inner, fn state_tree(&self) -> Map<String, Value>);
    delegate!(inner, fn write_state(&self, data: &Map<String, Value>) -> Result<(), StateError>);
    delegate!(inner, fn publish_resume(&self, fields: &Map<String, Value>, definition: Option<&[u8]>) -> Result<(), String>);
    delegate!(inner, fn publish_snapshot_conditional(&self, expected: &Map<String, Value>, definition: &[u8]) -> Result<(), String>);
    delegate!(inner, fn publish_resume_conditional(&self, expected: &Map<String, Value>, fields: &Map<String, Value>, definition: Option<&[u8]>, metadata: &Map<String, Value>) -> Result<(), String>);
    delegate!(inner, fn initialize_definition(&self, definition: &[u8]) -> Result<(), String>);
    delegate!(inner, fn clear_finished(&self) -> Result<(), String>);
    delegate!(inner, fn recover_resume(&self) -> Result<bool, String>);
    delegate!(inner, fn read_blob(&self, name: &str) -> Result<Vec<u8>, StateError>);
    delegate!(inner, fn list_blobs(&self, prefix: &str) -> Result<Vec<String>, StateError>);
    delegate!(inner, fn try_exists(&self, name: &str) -> Result<bool, StateError>);
    delegate!(inner, fn publish_blob_if_absent(&self, name: &str, bytes: &[u8]) -> Result<bool, StateError>);
    delegate!(inner, fn delete_blob(&self, name: &str) -> Result<(), StateError>);
    delegate!(inner, fn read_str(&self, field: &str) -> String);
    delegate!(inner, fn read_field(&self, field: &str) -> Option<Value>);
    delegate!(inner, fn get_field(&self, field: &str) -> Option<Value>);
    delegate!(inner, fn patch(&self, delete: &[String], fields: &Map<String, Value>));
    delegate!(inner, fn try_patch(&self, delete: &[String], fields: &Map<String, Value>) -> Result<(), StateError>);
    delegate!(inner, fn patch_map_entry(&self, key: &str, entry_id: &str, value: Option<Value>));
    delegate!(inner, fn accumulate_token_usage(&self, usage: &HashMap<String, i64>));
    delegate!(inner, fn read_usage_checkpoint(&self) -> Result<Option<Vec<u8>>, StateError>);
    async fn write_usage_projections(
        &self,
        checkpoint: Option<Vec<u8>>,
        jsonl: Vec<u8>,
        token_usage: Value,
        revision: u64,
    ) -> Result<crate::usage::RunUsage, StateError> {
        self.inner
            .write_usage_projections(checkpoint, jsonl, token_usage, revision)
            .await
    }

    // --- artifact methods: check key, then delegate ---

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }

    async fn data_uri(&self, key: &str) -> Result<String, MissingArtifact> {
        self.check_key(key).map_err(|e| MissingArtifact {
            key: format!("{key}: {e}"),
        })?;
        self.inner.data_uri(key).await
    }
    async fn content(
        &self,
        uri_str: &str,
        json_path: Option<&str>,
    ) -> Result<String, Box<dyn std::error::Error>> {
        self.check_key(uri_str)?;
        self.inner.content(uri_str, json_path).await
    }

    async fn is_registered(&self, key: &str) -> bool {
        self.allowed_keys.contains(key) && self.inner.is_registered(key).await
    }

    async fn path_for_uri(&self, uri: &Uri) -> Result<String, Box<dyn std::error::Error>> {
        self.check_key(&uri.to_string())?;
        self.inner.path_for_uri(uri).await
    }

    async fn commit(&self, key: &str, path: &str) -> Result<(), Box<dyn std::error::Error>> {
        self.check_key(key)?;
        self.inner.commit(key, path).await
    }

    async fn write_into_registry(
        &self,
        uri: &Uri,
        content: &str,
    ) -> Result<String, Box<dyn std::error::Error>> {
        self.check_key(&uri.to_string())?;
        self.inner.write_into_registry(uri, content).await
    }

    async fn keys(&self) -> Vec<String> {
        self.allowed_keys.iter().cloned().collect()
    }

    async fn missing_artifacts(
        &self,
        uris: &[String],
    ) -> Result<Vec<String>, Box<dyn std::error::Error>> {
        for uri in uris {
            self.check_key(uri)?;
        }
        self.inner.missing_artifacts(uris).await
    }

    async fn fork(
        &self,
        child_gremlin_id: &str,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
        self.inner.fork(child_gremlin_id).await
    }

    async fn checkout_registry(
        &self,
        keys: &[String],
    ) -> Result<Checkout, Box<dyn std::error::Error>> {
        self.inner.checkout_registry(keys).await
    }
    async fn fork_to_stage(
        &self,
        keys: &[String],
        rewind_state: &Map<String, Value>,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
        self.inner.fork_to_stage(keys, rewind_state).await
    }
    async fn fork_to_stage_with_definition(
        &self,
        keys: &[String],
        rewind_state: &Map<String, Value>,
        definition: Option<&[u8]>,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
        self.inner
            .fork_to_stage_with_definition(keys, rewind_state, definition)
            .await
    }
    delegate!(inner, fn clean(&self));
    delegate!(inner, fn state_uri_display(&self) -> String);
    delegate!(inner, fn artifact_uri_display(&self) -> String);
    delegate!(inner, fn blob_uri_display(&self, name: &str) -> String);
}
