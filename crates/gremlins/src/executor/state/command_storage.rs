//! Bash tool stream access on the selected backing.

use std::ops::Range;
use std::sync::Arc;

use super::contracts::{StateError, StateStore, StreamChunk, StreamWriter};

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

    pub(crate) async fn read(
        &self,
        id: &[u8; 16],
        range: Range<u64>,
    ) -> Result<StreamChunk, StateError> {
        self.store.read_stream(&tool_stream_name(id), range).await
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

    pub(crate) async fn text(&self) -> String {
        String::from_utf8(
            self.store
                .read_stream("stream.log", 0..u64::MAX)
                .await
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
