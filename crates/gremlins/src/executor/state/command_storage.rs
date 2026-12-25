use std::ops::Range;
use std::path::{Component, Path};
use std::sync::Arc;

use super::contracts::{StateError, StateStore, StreamChunk, StreamWriter};

pub(super) const SAVED_PREFIX: &str = "bin/";

/// A listed saved entry retains its complete backend spelling for subsequent reads.
pub(in crate::executor) struct SavedEntry {
    name: String,
}

impl SavedEntry {
    pub(in crate::executor) fn publish_if_absent(
        store: &dyn StateStore,
        relative_utf8: &str,
        bytes: &[u8],
    ) -> Result<bool, StateError> {
        store.publish_blob_if_absent(&format!("{SAVED_PREFIX}{relative_utf8}"), bytes)
    }

    pub(in crate::executor) fn list(store: &dyn StateStore) -> Result<Vec<Self>, StateError> {
        Ok(store
            .list_blobs(SAVED_PREFIX)?
            .into_iter()
            .map(|name| Self { name })
            .collect())
    }

    pub(in crate::executor) fn relative(&self) -> Result<&Path, String> {
        let original = Path::new(&self.name);
        let relative = original
            .strip_prefix("bin")
            .map_err(|error| format!("{}: {error}", original.display()))?;
        if relative
            .components()
            .any(|component| !matches!(component, Component::Normal(_)))
        {
            return Err(format!("{}: invalid script path", original.display()));
        }
        Ok(relative)
    }

    pub(in crate::executor) fn read(&self, store: &dyn StateStore) -> Result<Vec<u8>, StateError> {
        store.read_blob(&self.name)
    }
}

pub(in crate::executor) struct WorkspaceAppend {
    name: String,
}

impl WorkspaceAppend {
    pub(in crate::executor) fn bootstrap() -> Self {
        Self {
            name: "command_logs/bootstrap.log".into(),
        }
    }

    pub(in crate::executor) fn clean() -> Self {
        Self {
            name: "command_logs/clean.log".into(),
        }
    }

    pub(in crate::executor) fn exec(label: &str) -> Self {
        Self::labeled("exec", label)
    }

    pub(in crate::executor) fn fork(label: &str) -> Self {
        Self::labeled("fork", label)
    }

    pub(in crate::executor) fn join(label: &str) -> Self {
        Self::labeled("join", label)
    }

    fn labeled(kind: &str, label: &str) -> Self {
        Self {
            name: format!("command_logs/{kind}-{}.log", encode_label(label)),
        }
    }

    pub(in crate::executor) async fn append(
        &self,
        store: &dyn StateStore,
    ) -> Result<Box<dyn StreamWriter>, StateError> {
        store.append_stream(&self.name).await
    }
}

/// Escape every byte outside `[A-Za-z0-9_-]` as `%XX`, so distinct labels never
/// share a log and no label forms a traversal.
fn encode_label(label: &str) -> String {
    use std::fmt::Write;
    let mut encoded = String::with_capacity(label.len());
    for byte in label.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-') {
            encoded.push(byte as char);
        } else {
            write!(encoded, "%{byte:02X}").expect("format label byte");
        }
    }
    encoded
}

/// Retains only command-stream authority on the originally selected backing.
#[derive(Clone)]
pub(crate) struct ToolStreams {
    store: Arc<dyn StateStore>,
}

impl ToolStreams {
    pub(in crate::executor) fn new(store: Arc<dyn StateStore>) -> Self {
        Self { store }
    }

    pub(crate) async fn append(&self, id: &[u8; 16]) -> Result<Box<dyn StreamWriter>, StateError> {
        self.store.append_stream(&tool_stream_name(id)).await
    }

    pub(crate) fn read(&self, id: &[u8; 16], range: Range<u64>) -> Result<StreamChunk, StateError> {
        self.store.read_stream(&tool_stream_name(id), range)
    }
}

fn tool_stream_name(id: &[u8; 16]) -> String {
    use std::fmt::Write;
    let mut name = String::from("command_logs/bash-");
    for byte in id {
        write!(name, "{byte:02x}").expect("format command stream identifier");
    }
    name.push_str(".log");
    name
}

#[cfg(test)]
pub(crate) fn temporary_tool_streams() -> ToolStreams {
    ToolStreams::new(Arc::new(
        super::filesystem::FileSystemStateStore::temporary(),
    ))
}

#[cfg(test)]
pub(crate) fn disk_tool_streams(owner: &tempfile::TempDir) -> ToolStreams {
    ToolStreams::new(Arc::new(
        super::filesystem::FileSystemStateStore::from_path(owner.path().to_path_buf()),
    ))
}

#[cfg(test)]
pub(crate) fn assert_disk_tool_stream(owner: &tempfile::TempDir, id: &str, expected: &[u8]) {
    assert_eq!(id.len(), 32);
    assert!(id
        .bytes()
        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)));
    let path = owner
        .path()
        .join("command_logs")
        .join(format!("bash-{id}.log"));
    assert_eq!(
        std::fs::read(path).expect("read physical command stream"),
        expected
    );
}

#[cfg(test)]
pub(crate) struct ProcessStreamFixture {
    store: super::filesystem::FileSystemStateStore,
}

#[cfg(test)]
impl ProcessStreamFixture {
    pub(crate) fn new(owner: &tempfile::TempDir) -> Self {
        let directory = owner.path();
        std::fs::write(directory.join("state.json"), "{}").expect("seed stream fixture checkpoint");
        Self {
            store: super::filesystem::FileSystemStateStore::from_path(owner.path().to_path_buf()),
        }
    }

    pub(crate) async fn append(&self) -> Result<Box<dyn StreamWriter>, StateError> {
        self.store.append_stream("stream.log").await
    }

    pub(crate) fn text(&self) -> String {
        String::from_utf8(
            self.store
                .read_stream("stream.log", 0..u64::MAX)
                .expect("read visible stream bytes")
                .bytes,
        )
        .expect("visible stream is UTF-8")
    }

    pub(crate) async fn drain_writers(&self) {
        self.store.drain_writers().await;
    }
}

#[cfg(test)]
pub(crate) fn handler_tool_streams(owner: &tempfile::TempDir) -> ToolStreams {
    nested_tool_streams(owner, "state")
}

#[cfg(test)]
pub(crate) fn running_bash_tool_streams(owner: &tempfile::TempDir) -> ToolStreams {
    nested_tool_streams(owner, "store")
}

#[cfg(test)]
fn nested_tool_streams(owner: &tempfile::TempDir, name: &str) -> ToolStreams {
    ToolStreams::new(Arc::new(
        super::filesystem::FileSystemStateStore::from_path(owner.path().join(name)),
    ))
}
