use super::command_streams::CommandStreams;
use super::util::{truncate_to_bytes, truncate_with_marker};
use crate::events::{DisplayEnd, ToolDisplay};

pub(super) fn cap_plain(text: String, cap: u64) -> String {
    if cap == 0 || text.len() as u64 <= cap {
        text
    } else {
        let marker = format!("\n[...truncated at {cap} bytes...]");
        truncate_with_marker(&text, cap as usize, &marker)
    }
}

struct Rendered {
    text: String,
    body: Body,
}

enum Body {
    Whole { start: usize },
    Excerpt { len: u64, tail_start: Option<usize> },
    Incomplete,
}

/// Only requested store ranges are materialized, never the entire raw output.
pub(super) async fn stored_result(
    streams: &CommandStreams,
    stream_id: &str,
    prefix: &str,
    end: Option<u64>,
    cap: u64,
) -> String {
    rendered_result(streams, stream_id, prefix, end, cap)
        .await
        .text
}

pub(super) async fn stored_result_and_display(
    streams: &CommandStreams,
    stream_id: &str,
    prefix: &str,
    cap: u64,
    note: Option<String>,
) -> (String, ToolDisplay) {
    let rendered = rendered_result(streams, stream_id, prefix, None, cap).await;
    let display = foreground_display(streams, stream_id, &rendered, note)
        .await
        .unwrap_or_else(|_| incomplete_display());
    (rendered.text, display)
}

async fn rendered_result(
    streams: &CommandStreams,
    stream_id: &str,
    prefix: &str,
    end: Option<u64>,
    cap: u64,
) -> Rendered {
    let mut rendered = render_stored(streams, stream_id, prefix, end, cap)
        .await
        .unwrap_or_else(|e| Rendered {
            text: format!("{prefix}[output incomplete: {e}; bash://{stream_id}]"),
            body: Body::Incomplete,
        });
    rendered.text = cap_plain(rendered.text, cap);
    rendered
}

fn incomplete_display() -> ToolDisplay {
    ToolDisplay::new("", DisplayEnd::End, Some("output incomplete".to_owned()))
}

async fn foreground_display(
    streams: &CommandStreams,
    stream_id: &str,
    rendered: &Rendered,
    note: Option<String>,
) -> Result<ToolDisplay, crate::executor::state::contracts::StateError> {
    match rendered.body {
        Body::Whole { start } => {
            let body = &rendered.text[start..];
            let description = match serde_json::from_str::<serde_json::Value>(body.trim()) {
                Ok(serde_json::Value::Object(value)) => {
                    Some(format!("JSON object, {} keys", value.len()))
                }
                Ok(serde_json::Value::Array(value)) => {
                    Some(format!("JSON array, {} items", value.len()))
                }
                _ => None,
            };
            Ok(ToolDisplay::new(
                description.as_deref().unwrap_or(body),
                DisplayEnd::End,
                note,
            ))
        }
        Body::Excerpt { len, tail_start } => {
            // Overlap keeps a split UTF-8 character outside the retained range.
            let window = (ToolDisplay::MAX_BYTES + 4) as u64;
            let tail = tail_start
                .and_then(|start| rendered.text.get(start..))
                .unwrap_or("");
            if tail.len() as u64 >= window {
                return Ok(ToolDisplay::new(tail, DisplayEnd::End, note));
            }
            let tail = streams
                .read(stream_id, len.saturating_sub(window)..len)
                .await?;
            Ok(ToolDisplay::new(
                String::from_utf8_lossy(&tail.bytes).as_ref(),
                DisplayEnd::End,
                note,
            ))
        }
        Body::Incomplete => Ok(incomplete_display()),
    }
}

async fn render_stored(
    streams: &CommandStreams,
    stream_id: &str,
    prefix: &str,
    end: Option<u64>,
    configured: u64,
) -> Result<Rendered, crate::executor::state::contracts::StateError> {
    let len = match end {
        Some(end) => end,
        None => streams.read(stream_id, 0..0).await?.len,
    };
    let cap = if configured == 0 {
        usize::MAX
    } else {
        configured as usize
    };
    let mut text = prefix.to_owned();
    let available = cap.saturating_sub(text.len());
    // UTF-8 replacement can expand invalid input, so cap decoded text too.
    if text.len() <= cap && len <= available as u64 {
        let chunk = streams.read(stream_id, 0..len).await?;
        let body = String::from_utf8_lossy(&chunk.bytes);
        if body.len() <= available {
            let start = text.len();
            text.push_str(&body);
            return Ok(Rendered {
                text,
                body: Body::Whole { start },
            });
        }
    }
    let hint = format!("[output: {len} bytes; bash://{stream_id}]\n");
    text.push_str(&hint);
    render_excerpt(streams, stream_id, len, cap, text).await
}

async fn render_excerpt(
    streams: &CommandStreams,
    stream_id: &str,
    len: u64,
    cap: usize,
    mut text: String,
) -> Result<Rendered, crate::executor::state::contracts::StateError> {
    let remaining = cap.saturating_sub(text.len());
    let marker = "\n[...truncated...]\n";
    if remaining < marker.len() {
        return Ok(Rendered {
            text,
            body: Body::Excerpt {
                len,
                tail_start: None,
            },
        });
    }
    let budget = remaining - marker.len();
    let head_budget = budget / 2;
    let tail_budget = budget - head_budget;
    let head = streams
        .read(stream_id, 0..(head_budget as u64).min(len))
        .await?;
    let tail = streams
        .read(stream_id, len.saturating_sub(tail_budget as u64)..len)
        .await?;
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
    let tail_start = text.len();
    text.push_str(&tail[start..]);
    Ok(Rendered {
        text,
        body: Body::Excerpt {
            len,
            tail_start: Some(tail_start),
        },
    })
}
