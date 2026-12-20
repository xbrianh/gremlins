use std::io::{BufRead, Cursor, Read};
use std::path::{Path, PathBuf};

use async_trait::async_trait;

use crate::clients::tools::command_streams::{CommandSnapshot, CommandStreams};
use crate::clients::tools::registry::{push_u64_arg, str_detail, ToolHandler};
use crate::clients::tools::runtime::{AgentLoopRuntime, ToolOutcome, ToolResult};
use crate::clients::tools::util::{blocking_result, parse_args, req_str, truncate_with_marker};
use crate::core::paths::{enforce, io_enforce, resolve};

pub(crate) struct ReadTool;

#[async_trait]
impl ToolHandler for ReadTool {
    fn evidence_target(&self, args_json: &str) -> Option<String> {
        let args: serde_json::Value = serde_json::from_str(args_json).ok()?;
        args.get("file_path")
            .and_then(|value| value.as_str())
            .map(str::to_owned)
    }

    fn title_detail(&self, args: &serde_json::Value) -> Option<String> {
        str_detail(args, "file_path")
    }

    fn secondary_args(&self, args: &serde_json::Value) -> Vec<String> {
        let mut out = Vec::new();
        push_u64_arg(&mut out, args, "offset");
        push_u64_arg(&mut out, args, "limit");
        out
    }

    fn display_truncation(&self) -> usize {
        500
    }

    fn sandbox_check(&self, ctx: &AgentLoopRuntime, args: &serde_json::Value) -> Option<String> {
        if args
            .get("file_path")
            .and_then(|v| v.as_str())
            .is_some_and(|p| p.starts_with("bash://"))
        {
            return None;
        }
        let roots = ctx.sandbox.roots()?;
        enforce(
            roots,
            args.get("file_path")
                .and_then(|v| v.as_str())
                .unwrap_or("."),
            ctx.command_context.cwd.as_deref(),
        )
    }

    fn output_cap(&self) -> bool {
        // `read_sync` handles its own truncation so it can emit an
        // offset-aware continuation hint (`Read with offset=N`). Returning
        // `false` keeps `cap_output` from truncating with a generic marker.
        false
    }

    async fn invoke(
        &self,
        _id: &str,
        ctx: &AgentLoopRuntime,
        _conv: &dyn crate::clients::conversation::Conversation,
        args_json: &str,
    ) -> ToolResult {
        Ok(ToolOutcome::from(read_invoke(ctx, args_json).await))
    }
}

pub(crate) async fn read_invoke(ctx: &AgentLoopRuntime, args_json: &str) -> Result<String, String> {
    let cwd = ctx.command_context.cwd.clone();
    let roots = ctx.sandbox.roots().map(|r| r.to_vec());
    let streams = ctx.command_context.command_streams.clone();
    let cap = ctx.command_context.max_tool_output_bytes;
    let args_json = args_json.to_string();
    blocking_result(move || {
        read_sync(
            cwd.as_deref(),
            roots.as_deref(),
            streams.as_ref(),
            &args_json,
            cap,
        )
    })
    .await
}

fn read_sync(
    cwd: Option<&Path>,
    roots: Option<&[PathBuf]>,
    streams: Option<&CommandStreams>,
    args_json: &str,
    cap: u64,
) -> Result<String, String> {
    let args = parse_args(args_json)?;
    let file_path = req_str(&args, "file_path")?;
    let mut reader: Box<dyn BufRead> = if let Some(id) = file_path.strip_prefix("bash://") {
        Box::new(CommandSnapshot::open(streams, id)?)
    } else {
        let path = resolve(file_path, cwd);
        if let Some(roots) = roots {
            if let Some(err) = io_enforce(&path, roots) {
                return Err(err);
            }
        }
        Box::new(Cursor::new(
            std::fs::read_to_string(&path).map_err(|e| format!("Error: {e}"))?,
        ))
    };
    let offset = args.get("offset").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
    let limit = args
        .get("limit")
        .and_then(|v| v.as_u64())
        .map(|n| n as usize);
    let page = (|| -> std::io::Result<(String, usize, bool)> {
        // Skip without retaining even a single oversized skipped line.
        let mut skipped = 0;
        while skipped < offset {
            let bytes = reader.fill_buf()?;
            if bytes.is_empty() {
                return Ok((String::new(), 0, false));
            }
            let count = match bytes.iter().position(|&b| b == b'\n') {
                Some(index) => {
                    skipped += 1;
                    index + 1
                }
                None => bytes.len(),
            };
            reader.consume(count);
        }
        let mut numbered = String::new();
        let mut emitted = 0;
        while limit.is_none_or(|limit| emitted < limit) {
            let mut line = Vec::new();
            // A capped Read never allocates an entire oversized line. The
            // extra bytes keep UTF-8 boundary repair outside the kept prefix.
            let budget = if cap == 0 {
                u64::MAX
            } else {
                cap.saturating_sub(numbered.len() as u64).saturating_add(4)
            };
            let count = reader.by_ref().take(budget).read_until(b'\n', &mut line)?;
            if count == 0 {
                break;
            }
            numbered.push_str(&format!("{}|", offset + emitted + 1));
            numbered.push_str(&String::from_utf8_lossy(&line));
            emitted += 1;
            if cap != 0 && numbered.len() as u64 > cap {
                break;
            }
        }
        let has_more = !reader.fill_buf()?.is_empty();
        Ok((numbered, emitted, has_more))
    })();
    let (mut numbered, emitted_line_count, has_more) = page.map_err(|e| format!("Error: {e}"))?;

    // Apply the global output cap here (rather than via `cap_output`) so the
    // truncation marker can carry an offset-aware continuation hint. When the
    // numbered output exceeds the budget, keep a byte-safe prefix and append a
    // marker telling the model the exact `offset` that resumes where this
    // window was cut. Count complete lines in the kept prefix to derive the
    // actual number of emitted lines, so the hint never skips truncated-away
    // lines.
    if cap == 0 || numbered.len() as u64 <= cap {
        // Byte budget not exceeded — but if lines were omitted due to a
        // `limit` parameter (not EOF), emit a continuation hint.
        let more_after_line_cap = has_more;
        if more_after_line_cap {
            let next_offset = offset + emitted_line_count;
            numbered.push_str(&format!(
                "\n[Read with offset={next_offset} to continue...]"
            ));
        }
        return Ok(numbered);
    }
    // Reserve ~75 bytes for the marker (longest reasonable offset + framing).
    let marker_overhead: u64 = 75;
    let keep = cap.saturating_sub(marker_overhead) as usize;
    if keep == 0 {
        let minimal = format!("\n[...truncated at {cap} bytes...]");
        return Ok(truncate_with_marker("", cap as usize, &minimal));
    }
    let mut trunc = String::with_capacity(cap as usize);
    let mut used = 0usize;
    let mut complete_lines = 0usize;
    for c in numbered.chars() {
        let cl = c.len_utf8();
        if used + cl > keep {
            break;
        }
        trunc.push(c);
        used += cl;
        if c == '\n' {
            complete_lines += 1;
        }
    }
    // If the last character pushed was not a newline, the current line was
    // only partially emitted — do not count it.
    let next_offset = offset + complete_lines;
    // When no complete line fits within the budget (a single line exceeds
    // the cap), next_offset == offset and "continue" would be misleading.
    // Report the oversized line explicitly instead.
    let marker = if complete_lines == 0 {
        format!("\n[...truncated at {cap} bytes — line too long for offset hint...]")
    } else {
        format!("\n[...truncated at {cap} bytes. Read with offset={next_offset} to continue...]")
    };
    // If the real marker is larger than our estimate, re-truncate.
    if trunc.len() + marker.len() > cap as usize {
        let actual_keep = cap.saturating_sub(marker.len() as u64) as usize;
        trunc.clear();
        let mut used2 = 0usize;
        let mut complete_lines2 = 0usize;
        for c in numbered.chars() {
            let cl = c.len_utf8();
            if used2 + cl > actual_keep {
                break;
            }
            trunc.push(c);
            used2 += cl;
            if c == '\n' {
                complete_lines2 += 1;
            }
        }
        let next_offset2 = offset + complete_lines2;
        let marker2 = if complete_lines2 == 0 {
            format!("\n[...truncated at {cap} bytes — line too long for offset hint...]")
        } else {
            format!(
                "\n[...truncated at {cap} bytes. Read with offset={next_offset2} to continue...]"
            )
        };
        trunc.push_str(&marker2);
        return Ok(trunc);
    }
    trunc.push_str(&marker);
    Ok(trunc)
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Arc;

    use crate::executor::state::FileSystemStateStore;

    #[tokio::test]
    async fn command_pages_match_file_pages_across_buffer_boundaries() {
        let dir = tempfile::tempdir().unwrap();
        let streams = CommandStreams::new(Arc::new(FileSystemStateStore::from_path(
            dir.path().join("state"),
        )));
        // Split a multibyte character across the first snapshot refill.
        let mut body = "x".repeat(65535);
        body.push_str("é\r\nhit one\r\ncontext\nhit two\nlast unterminated");
        let file = dir.path().join("log.txt");
        std::fs::write(&file, &body).unwrap();
        let (id, mut writer) = streams.open().await.unwrap();
        writer.write(body.as_bytes()).await.unwrap();
        writer.flush().await.unwrap();
        for (offset, limit) in [(0, 1), (1, 2), (3, 20), (5, 1)] {
            let read = |path: String| {
                read_sync(
                    None,
                    None,
                    Some(&streams),
                    &serde_json::json!({
                        "file_path": path, "offset": offset, "limit": limit,
                    })
                    .to_string(),
                    crate::config::RunLimits::default().max_tool_output_bytes,
                )
            };
            assert_eq!(
                read(format!("bash://{id}")).unwrap(),
                read(file.display().to_string()).unwrap()
            );
        }
        let mut snapshot = CommandSnapshot::open(Some(&streams), &id).unwrap();
        writer.write(b"later append").await.unwrap();
        writer.close().await.unwrap();
        let mut visible = String::new();
        snapshot.read_to_string(&mut visible).unwrap();
        assert_eq!(visible, body);
    }
}
