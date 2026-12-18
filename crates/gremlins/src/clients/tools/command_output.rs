use super::command_streams::CommandStreams;
use super::util::{truncate_to_bytes as truncate_bytes, truncate_with_marker};

// The shared helper reserves the entire budget. Avoid huge reservations when
// configuration explicitly disables the cap (represented here by usize::MAX).
fn truncate_to_bytes(text: &str, cap: usize) -> String {
    truncate_bytes(text, cap.min(text.len()))
}

pub(super) fn cap_plain(text: String) -> String {
    let cap = crate::config::max_tool_output_bytes();
    if cap == 0 || text.len() as u64 <= cap {
        text
    } else {
        let marker = format!("\n[...truncated at {cap} bytes...]");
        truncate_with_marker(&text, cap as usize, &marker)
    }
}

/// Only requested store ranges are materialized, never the entire raw output.
pub(super) fn stored_result(
    streams: &CommandStreams,
    stream_id: &str,
    prefix: &str,
    end: Option<u64>,
) -> String {
    match render_stored(streams, stream_id, prefix, end) {
        Ok(text) => cap_plain(text),
        Err(e) => cap_plain(format!(
            "{prefix}[output incomplete: {e}; bash://{stream_id}]"
        )),
    }
}

fn render_stored(
    streams: &CommandStreams,
    stream_id: &str,
    prefix: &str,
    end: Option<u64>,
) -> Result<String, crate::executor::state::contracts::StateError> {
    let len = match end {
        Some(end) => end,
        None => streams.read(stream_id, 0..0)?.len,
    };
    let configured = crate::config::max_tool_output_bytes();
    let cap = if configured == 0 {
        usize::MAX
    } else {
        configured as usize
    };
    let mut text = prefix.to_owned();
    let available = cap.saturating_sub(text.len());
    // UTF-8 replacement can expand invalid input, so cap decoded text too.
    if len <= available as u64 {
        let chunk = streams.read(stream_id, 0..len)?;
        let body = String::from_utf8_lossy(&chunk.bytes);
        if body.len() <= available {
            text.push_str(&body);
            return Ok(text);
        }
    }
    let hint = format!("[output: {len} bytes; bash://{stream_id}]\n");
    text.push_str(&hint);
    render_excerpt(streams, stream_id, len, cap, text)
}

fn render_excerpt(
    streams: &CommandStreams,
    stream_id: &str,
    len: u64,
    cap: usize,
    mut text: String,
) -> Result<String, crate::executor::state::contracts::StateError> {
    let remaining = cap.saturating_sub(text.len());
    let marker = "\n[...truncated...]\n";
    if remaining < marker.len() {
        return Ok(text);
    }
    let budget = remaining - marker.len();
    let head_budget = budget / 2;
    let tail_budget = budget - head_budget;
    let head = streams.read(stream_id, 0..(head_budget as u64).min(len))?;
    let tail = streams.read(stream_id, len.saturating_sub(tail_budget as u64)..len)?;
    text.push_str(&truncate_to_bytes(
        &String::from_utf8_lossy(&head.bytes),
        head_budget,
    ));
    text.push_str(marker);
    // Keep the actual end even when decoding a split UTF-8 sequence expands it.
    let tail = String::from_utf8_lossy(&tail.bytes);
    let mut start = tail.len().saturating_sub(tail_budget);
    while !tail.is_char_boundary(start) {
        start += 1;
    }
    text.push_str(&tail[start..]);
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::state::memory_store::MemoryStore;
    use crate::test_support::EnvGuard;
    use std::sync::Arc;

    #[tokio::test]
    async fn stored_metadata_honors_five_byte_budget() {
        let mut env = EnvGuard::lock();
        env.set("GREMLINS_MAX_TOOL_OUTPUT_BYTES", "5");
        let streams = CommandStreams::new(Arc::new(MemoryStore::default()));
        let (id, _writer) = streams.open().await.unwrap();
        for (prefix, end) in [("[timeout]\n", 0), ("", 100)] {
            let text = stored_result(&streams, &id, prefix, Some(end));
            assert!(text.len() <= 5, "{text:?}");
        }
    }
}
