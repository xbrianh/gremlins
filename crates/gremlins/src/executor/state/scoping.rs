//! Key-restricted filesystem checkout wrapper.
use super::contracts::{
    Checkout, CheckpointAppend, CheckpointRecovery, CheckpointReplacement, CheckpointSnapshot,
    CheckpointVersion, CheckpointWrite, DurableCheckpointReplacement, MissingArtifact, StateError,
    StateStore, StreamChunk, StreamWriter,
};
use super::filesystem::FileSystemStateStore;
use crate::artifacts::uri::Uri;
use serde_json::{Map, Value};
use std::collections::HashSet;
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
/// pre-approved set of keys. The inner store owns the checkout's temporary backing.
pub(super) struct ScopedFileSystemStateStore {
    pub(super) inner: FileSystemStateStore,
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
    async fn reserve_checkpoint_writer(
        &self,
    ) -> Result<crate::executor::state::contracts::RegisteredCheckpointWriter, StateError> {
        self.inner.reserve_checkpoint_writer().await
    }

    // --- state methods: delegate to inner ---

    delegate!(inner, fn replace_checkpoint_durable(&self, replacement: &DurableCheckpointReplacement) -> Result<CheckpointWrite, StateError>);
    delegate!(inner, fn read_checkpoint(&self) -> Result<CheckpointSnapshot, StateError>);
    delegate!(inner, fn replace_checkpoint(&self, expected: &CheckpointVersion, bytes: &[u8]) -> Result<CheckpointWrite, StateError>);
    delegate!(inner, fn replace_checkpoint_with_append(&self, expected: &CheckpointVersion, bytes: &[u8], append: &CheckpointAppend) -> Result<CheckpointWrite, StateError>);
    delegate!(inner, fn state_tree(&self) -> Map<String, Value>);
    delegate!(inner, fn write_state(&self, data: &Map<String, Value>) -> Result<(), StateError>);
    delegate!(inner, fn recover_checkpoint(&self) -> Result<CheckpointRecovery, StateError>);
    delegate!(inner, fn read_blob(&self, name: &str) -> Result<Vec<u8>, StateError>);
    delegate!(inner, fn list_blobs(&self, prefix: &str) -> Result<Vec<String>, StateError>);
    delegate!(inner, fn try_exists(&self, name: &str) -> Result<bool, StateError>);
    delegate!(inner, fn publish_blob_if_absent(&self, name: &str, bytes: &[u8]) -> Result<bool, StateError>);
    delegate!(inner, fn delete_blob(&self, name: &str) -> Result<(), StateError>);
    delegate!(inner, fn read_str(&self, field: &str) -> String);
    delegate!(inner, fn read_field(&self, field: &str) -> Option<Value>);
    delegate!(inner, fn get_field(&self, field: &str) -> Option<Value>);
    async fn replace_checkpoint_with_replacements(
        &self,
        expected: CheckpointVersion,
        replacement: Vec<u8>,
        replacements: Vec<CheckpointReplacement>,
    ) -> Result<CheckpointWrite, StateError> {
        self.inner
            .replace_checkpoint_with_replacements(expected, replacement, replacements)
            .await
    }

    // --- artifact methods: check key, then delegate ---

    async fn data_uri(&self, key: &str) -> Result<String, MissingArtifact> {
        self.check_key(key).map_err(|e| MissingArtifact {
            key: format!("{key}: {e}"),
        })?;
        self.inner.data_uri(key).await
    }
    async fn copy_bound_to(
        &self,
        key: &str,
        destination: &std::path::Path,
    ) -> Result<bool, Box<dyn std::error::Error>> {
        self.check_key(key)?;
        self.inner.copy_bound_to(key, destination).await
    }

    async fn read_bound_bytes(&self, key: &str) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        self.check_key(key)?;
        self.inner.read_bound_bytes(key).await
    }

    async fn path_for_uri(&self, uri: &Uri) -> Result<String, Box<dyn std::error::Error>> {
        self.check_key(&uri.to_string())?;
        self.inner.path_for_uri(uri).await
    }

    async fn commit(&self, key: &str, path: &str) -> Result<(), Box<dyn std::error::Error>> {
        self.check_key(key)?;
        self.inner.commit(key, path).await
    }

    async fn write_bound_bytes(
        &self,
        uri: &Uri,
        bytes: &[u8],
    ) -> Result<String, Box<dyn std::error::Error>> {
        self.check_key(&uri.to_string())?;
        self.inner.write_bound_bytes(uri, bytes).await
    }

    async fn copy_into_registry(
        &self,
        uri: &Uri,
        source: &std::path::Path,
    ) -> Result<String, Box<dyn std::error::Error>> {
        self.check_key(&uri.to_string())?;
        self.inner.copy_into_registry(uri, source).await
    }

    async fn keys(&self) -> Vec<String> {
        let mut keys = self.inner.keys().await;
        keys.retain(|key| self.allowed_keys.contains(key));
        keys
    }

    async fn bound_regular_files(
        &self,
        keys: &[String],
    ) -> Result<std::collections::HashSet<String>, Box<dyn std::error::Error>> {
        for key in keys {
            self.check_key(key)?;
        }
        self.inner.bound_regular_files(keys).await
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
    delegate!(inner, fn clean(&self));
    delegate!(inner, fn state_uri_display(&self) -> String);
    delegate!(inner, fn artifact_uri_display(&self) -> String);
    delegate!(inner, fn blob_uri_display(&self, name: &str) -> String);
}
