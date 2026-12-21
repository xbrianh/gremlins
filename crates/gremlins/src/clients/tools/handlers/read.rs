use std::io::{BufRead, Cursor};
use std::path::{Path, PathBuf};

use async_trait::async_trait;

use crate::clients::tools::command_streams::{CommandSnapshot, CommandStreams};
use crate::clients::tools::registry::{push_u64_arg, str_detail, ToolHandler};
use crate::clients::tools::runtime::{AgentLoopRuntime, ToolOutcome, ToolResult};
use crate::clients::tools::util::{blocking_result, parse_args, req_str};
use crate::core::paths::{enforce, io_enforce, resolve};
use crate::landscape::count_tokens;
use crate::tool_catalog::TOOL_SPECS;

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
        // Read refuses oversized ranges rather than returning partial content.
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
    let budget = ReadBudget {
        tokens: ctx.max_read_tokens.get(),
        bytes: cap,
        landscape: TOOL_SPECS
            .iter()
            .any(|spec| spec.name == "Landscape" && ctx.policy.allows(spec)),
        grep: TOOL_SPECS
            .iter()
            .any(|spec| spec.name == "Grep" && ctx.policy.allows(spec)),
    };
    let args_json = args_json.to_string();
    blocking_result(move || {
        read_sync(
            cwd.as_deref(),
            roots.as_deref(),
            streams.as_ref(),
            &args_json,
            budget,
        )
    })
    .await
}

fn read_sync(
    cwd: Option<&Path>,
    roots: Option<&[PathBuf]>,
    streams: Option<&CommandStreams>,
    args_json: &str,
    budget: ReadBudget,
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
    let page = (|| -> Result<(String, usize, bool), String> {
        // Skip without retaining even a single oversized skipped line.
        let mut skipped = 0;
        while skipped < offset {
            let bytes = reader.fill_buf().map_err(|e| format!("Error: {e}"))?;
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
        let mut range = ReadRange::default();
        let mut emitted = 0;
        while limit.is_none_or(|limit| emitted < limit) {
            if !scan_line(reader.as_mut(), offset + emitted + 1, &mut range, &budget)? {
                break;
            }
            emitted += 1;
        }
        let has_more = !reader
            .fill_buf()
            .map_err(|e| format!("Error: {e}"))?
            .is_empty();
        if range.exceeded {
            return Err(range.refusal(file_path, offset, &budget));
        }
        Ok((range.output, emitted, has_more))
    })();
    let (mut numbered, emitted_line_count, has_more) = page?;

    if has_more {
        let next_offset = offset + emitted_line_count;
        numbered.push_str(&format!(
            "\n[Read with offset={next_offset} to continue...]"
        ));
    }
    Ok(numbered)
}

fn scan_line(
    reader: &mut dyn BufRead,
    number: usize,
    range: &mut ReadRange,
    budget: &ReadBudget,
) -> Result<bool, String> {
    if reader
        .fill_buf()
        .map_err(|e| format!("Error: {e}"))?
        .is_empty()
    {
        return Ok(false);
    }
    let start = range.output.len();
    range.lines += 1;
    range.add(&format!("{number}|"), budget);
    let mut decoder = LossyDecoder::default();
    loop {
        let available = reader.fill_buf().map_err(|e| format!("Error: {e}"))?;
        if available.is_empty() {
            if decoder.len != 0 {
                range.add("\u{fffd}", budget);
            }
            break;
        }
        let bounded = &available[..available.len().min(8192)];
        let count = bounded
            .iter()
            .position(|&b| b == b'\n')
            .map_or(bounded.len(), |i| i + 1);
        let bytes = &bounded[..count];
        let complete = bytes.last() == Some(&b'\n');
        decoder.add(bytes, range, budget);
        reader.consume(count);
        if complete {
            break;
        }
    }
    range.finish_line(start, budget)?;
    Ok(true)
}

#[derive(Default)]
struct LossyDecoder {
    suffix: [u8; 4],
    len: usize,
}

impl LossyDecoder {
    fn add(&mut self, mut bytes: &[u8], range: &mut ReadRange, budget: &ReadBudget) {
        while self.len != 0 && !bytes.is_empty() {
            self.suffix[self.len] = bytes[0];
            self.len += 1;
            bytes = &bytes[1..];
            loop {
                match std::str::from_utf8(&self.suffix[..self.len]) {
                    Ok(text) => {
                        range.add(text, budget);
                        self.len = 0;
                        break;
                    }
                    Err(error) => match error.error_len() {
                        None => break,
                        Some(count) => {
                            range.add("\u{fffd}", budget);
                            self.suffix.copy_within(count..self.len, 0);
                            self.len -= count;
                        }
                    },
                }
            }
        }
        while !bytes.is_empty() {
            match std::str::from_utf8(bytes) {
                Ok(text) => {
                    range.add(text, budget);
                    break;
                }
                Err(error) => {
                    let valid = error.valid_up_to();
                    range.add(std::str::from_utf8(&bytes[..valid]).unwrap(), budget);
                    bytes = &bytes[valid..];
                    if let Some(count) = error.error_len() {
                        range.add("\u{fffd}", budget);
                        bytes = &bytes[count..];
                    } else {
                        self.len = bytes.len();
                        self.suffix[..self.len].copy_from_slice(bytes);
                        break;
                    }
                }
            }
        }
    }
}

struct ReadBudget {
    tokens: u64,
    bytes: u64,
    landscape: bool,
    grep: bool,
}

#[derive(Default)]
struct ReadRange {
    output: String,
    lines: usize,
    bytes: u64,
    tokens: u64,
    fitting_lines: usize,
    exceeded: bool,
}

impl ReadRange {
    fn add(&mut self, text: &str, budget: &ReadBudget) {
        self.bytes += text.len() as u64;
        if budget.bytes != 0 && self.bytes > budget.bytes {
            self.refuse();
        }
        if !self.exceeded {
            self.output.push_str(text);
        }
    }

    fn refuse(&mut self) {
        self.exceeded = true;
        self.output = String::new();
    }

    fn finish_line(&mut self, start: usize, budget: &ReadBudget) -> Result<(), String> {
        if !self.exceeded {
            self.tokens +=
                count_tokens(&self.output[start..]).map_err(|e| format!("Error: {e}"))? as u64;
            if self.tokens > budget.tokens {
                self.refuse();
            } else {
                self.fitting_lines += 1;
            }
        }
        Ok(())
    }

    fn refusal(&self, path: &str, offset: usize, budget: &ReadBudget) -> String {
        let first = offset + 1;
        let last = offset + self.lines;
        let mut message = format!(
            "Error: lines {first}–{last} of {path} ({} lines, {} bytes) are over the Read limit of {} tokens",
            self.lines, self.bytes, budget.tokens,
        );
        if budget.bytes != 0 && self.bytes > budget.bytes {
            message.push_str(&format!(" and {} bytes", budget.bytes));
        }
        message.push_str(". Nothing was read.");
        if self.fitting_lines == 0 {
            message.push_str(&format!(" Line {first} alone exceeds the limit."));
        } else {
            message.push_str(&format!(
                " From offset {offset}, limit={} or less fits.",
                self.fitting_lines
            ));
        }
        if !path.starts_with("bash://") && budget.landscape {
            message.push_str(" Call Landscape on this file for an outline of its definitions with line numbers, then Read the range you need with offset and limit.");
        }
        if budget.grep {
            message.push_str(" Use Grep to find specific text.");
        }
        message
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::io::Read;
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
                    ReadBudget {
                        tokens: crate::config::RunLimits::default().max_read_tokens.get(),
                        bytes: crate::config::RunLimits::default().max_tool_output_bytes,
                        landscape: false,
                        grep: false,
                    },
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
