use std::io::{self, BufRead, Read};
use std::ops::Range;

use crate::executor::state::contracts::{StateError, StreamChunk, StreamWriter};
use crate::executor::state::ToolStreams;

/// Command output belongs to the run store, never to the tool sandbox.
#[derive(Clone)]
pub(crate) struct CommandStreams {
    streams: ToolStreams,
}

impl std::fmt::Debug for CommandStreams {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CommandStreams").finish_non_exhaustive()
    }
}

impl CommandStreams {
    pub(crate) fn new(streams: ToolStreams) -> Self {
        Self { streams }
    }

    pub(crate) async fn open(&self) -> Result<(String, Box<dyn StreamWriter>), StateError> {
        let id = uuid::Uuid::new_v4();
        let writer = self.streams.append(id.as_bytes()).await?;
        Ok((id.simple().to_string(), writer))
    }

    pub(crate) fn read(&self, id: &str, range: Range<u64>) -> Result<StreamChunk, StateError> {
        self.streams.read(&stream_id(id)?, range)
    }
}

fn stream_id(id: &str) -> Result<[u8; 16], StateError> {
    if id.len() != 32
        || !id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(StateError::Other("invalid command stream ID".into()));
    }
    uuid::Uuid::parse_str(id)
        .map(|id| *id.as_bytes())
        .map_err(|_| StateError::Other("invalid command stream ID".into()))
}

/// A bounded reader of the output visible when the handle is opened.
/// Refills never follow appends, even while the command is still running.
pub(crate) struct CommandSnapshot {
    streams: CommandStreams,
    id: String,
    end: u64,
    next: u64,
    bytes: Vec<u8>,
    position: usize,
}

const SNAPSHOT_CHUNK: u64 = 64 * 1024;

impl CommandSnapshot {
    pub(crate) fn open(streams: Option<&CommandStreams>, id: &str) -> Result<Self, String> {
        let streams =
            streams.ok_or_else(|| format!("Error: command stream '{id}' is unavailable"))?;
        let chunk = streams
            .read(id, 0..SNAPSHOT_CHUNK)
            .map_err(|e| format!("Error: command stream '{id}': {e}"))?;
        Ok(Self {
            streams: streams.clone(),
            id: id.to_owned(),
            end: chunk.len,
            next: chunk.bytes.len() as u64,
            bytes: chunk.bytes,
            position: 0,
        })
    }
}

impl Read for CommandSnapshot {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        let bytes = self.fill_buf()?;
        let count = bytes.len().min(output.len());
        output[..count].copy_from_slice(&bytes[..count]);
        self.consume(count);
        Ok(count)
    }
}

impl BufRead for CommandSnapshot {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        if self.position == self.bytes.len() && self.next < self.end {
            let chunk = self
                .streams
                .read(
                    &self.id,
                    self.next..self.next.saturating_add(SNAPSHOT_CHUNK).min(self.end),
                )
                .map_err(|e| io::Error::other(format!("command stream '{}': {e}", self.id)))?;
            self.bytes = chunk.bytes;
            self.position = 0;
            if self.bytes.is_empty() {
                self.next = self.end;
            } else {
                self.next += self.bytes.len() as u64;
            }
        }
        Ok(&self.bytes[self.position..])
    }

    fn consume(&mut self, amount: usize) {
        self.position = self.bytes.len().min(self.position.saturating_add(amount));
    }
}
