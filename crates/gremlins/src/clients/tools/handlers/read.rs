use std::io;
use std::path::{Path, PathBuf};

use async_trait::async_trait;

use crate::clients::tools::command_streams::{CommandSnapshot, CommandStreams};
use crate::clients::tools::registry::{push_u64_arg, str_detail, ToolHandler};
use crate::clients::tools::runtime::{AgentLoopRuntime, ToolOutcome, ToolResult};
use crate::clients::tools::util::{parse_args, req_str, truncate_to_bytes};
use crate::core::paths::{enforce, io_enforce, resolve};
use crate::landscape::count_tokens;
use crate::tool_catalog::TOOL_SPECS;

enum OutputReader {
    Command(CommandSnapshot),
    File(Option<std::io::BufReader<std::fs::File>>),
}

impl OutputReader {
    async fn file(
        file_path: &str,
        cwd: Option<&Path>,
        roots: Option<&[PathBuf]>,
    ) -> Result<Self, String> {
        let file_path = file_path.to_owned();
        let cwd = cwd.map(Path::to_path_buf);
        let roots = roots.map(<[PathBuf]>::to_vec);
        let file = tokio::task::spawn_blocking(move || {
            let path = resolve(&file_path, cwd.as_deref());
            if let Some(roots) = roots.as_deref() {
                if let Some(err) = io_enforce(&path, roots) {
                    return Err(err);
                }
            }
            std::fs::File::open(path).map_err(|e| format!("Error: {e}"))
        })
        .await
        .map_err(|e| format!("Error: {e}"))??;
        Ok(Self::File(Some(std::io::BufReader::new(file))))
    }

    async fn fill_buf(&mut self) -> io::Result<&[u8]> {
        use std::io::BufRead;
        match self {
            Self::Command(reader) => reader.fill_buf().await,
            Self::File(slot) => {
                if slot.as_ref().expect("file reader").buffer().is_empty() {
                    let mut reader = slot.take().expect("file reader");
                    let (reader, result) = tokio::task::spawn_blocking(move || {
                        let result = reader.fill_buf().map(|_| ());
                        (reader, result)
                    })
                    .await
                    .map_err(io::Error::other)?;
                    *slot = Some(reader);
                    result?;
                }
                Ok(slot.as_ref().expect("file reader").buffer())
            }
        }
    }

    fn consume(&mut self, amount: usize) {
        use std::io::BufRead;
        match self {
            Self::Command(reader) => reader.consume(amount),
            Self::File(reader) => reader.as_mut().expect("file reader").consume(amount),
        }
    }
}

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
        _invocation: &crate::clients::tools::Invocation<'_>,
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
    read_source(
        cwd.as_deref(),
        roots.as_deref(),
        streams.as_ref(),
        &args_json,
        budget,
    )
    .await
    .map_err(|error| {
        if cap != 0 && error.len() as u64 > cap {
            truncate_to_bytes(&error, cap as usize)
        } else {
            error
        }
    })
}

async fn read_source(
    cwd: Option<&Path>,
    roots: Option<&[PathBuf]>,
    streams: Option<&CommandStreams>,
    args_json: &str,
    budget: ReadBudget,
) -> Result<String, String> {
    let args = parse_args(args_json)?;
    let file_path = req_str(&args, "file_path")?;
    let mut reader = if let Some(id) = file_path.strip_prefix("bash://") {
        OutputReader::Command(CommandSnapshot::open(streams, id).await?)
    } else {
        OutputReader::file(file_path, cwd, roots).await?
    };
    let offset = args.get("offset").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
    let limit = args
        .get("limit")
        .and_then(|v| v.as_u64())
        .map(|n| n as usize);
    // Skip without retaining even a single oversized skipped line.
    let mut skipped = 0;
    while skipped < offset {
        let bytes = reader.fill_buf().await.map_err(|e| format!("Error: {e}"))?;
        if bytes.is_empty() {
            return Ok(String::new());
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
    while limit.is_none_or(|limit| range.lines < limit) {
        if !scan_line(&mut reader, offset + range.lines + 1, &mut range, &budget).await? {
            break;
        }
    }
    let has_more = !reader
        .fill_buf()
        .await
        .map_err(|e| format!("Error: {e}"))?
        .is_empty();
    range.finish(file_path, offset, &budget, has_more)
}

fn continuation_hint(offset: usize) -> String {
    format!("\n[Read with offset={offset} to continue...]")
}

async fn scan_line(
    reader: &mut OutputReader,
    number: usize,
    range: &mut ReadRange,
    budget: &ReadBudget,
) -> Result<bool, String> {
    if reader
        .fill_buf()
        .await
        .map_err(|e| format!("Error: {e}"))?
        .is_empty()
    {
        return Ok(false);
    }
    range.lines += 1;
    range.add(&format!("{number}|"), budget);
    let mut decoder = LossyDecoder::default();
    loop {
        let available = reader.fill_buf().await.map_err(|e| format!("Error: {e}"))?;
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
    let has_more = !reader
        .fill_buf()
        .await
        .map_err(|e| format!("Error: {e}"))?
        .is_empty();
    let hint_bytes = if has_more {
        continuation_hint(number).len() as u64
    } else {
        0
    };
    range.finish_line(hint_bytes, budget)?;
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
    line: String,
    lines: usize,
    bytes: u64,
    tokens: u64,
    fitting_lines: usize,
    tokens_exceeded: bool,
    bytes_exceeded: bool,
}

impl ReadRange {
    fn add(&mut self, text: &str, budget: &ReadBudget) {
        self.bytes += text.len() as u64;
        if !self.byte_fits(0, budget) {
            self.bytes_exceeded = true;
            self.output = String::new();
        }
        if self.tokens_exceeded {
            return;
        }
        // o200k_base has at most 128 bytes per token, including special tokens.
        let line_bound = budget
            .tokens
            .saturating_sub(self.tokens)
            .saturating_mul(128);
        if (self.line.len() as u64).saturating_add(text.len() as u64) > line_bound {
            self.tokens_exceeded = true;
            self.line = String::new();
            self.output = String::new();
        } else {
            self.line.push_str(text);
        }
    }

    fn byte_fits(&self, hint_bytes: u64, budget: &ReadBudget) -> bool {
        budget.bytes == 0
            || self
                .bytes
                .checked_add(hint_bytes)
                .is_some_and(|bytes| bytes <= budget.bytes)
    }

    fn finish_line(&mut self, hint_bytes: u64, budget: &ReadBudget) -> Result<(), String> {
        if !self.tokens_exceeded {
            self.tokens += count_tokens(&self.line).map_err(|e| format!("Error: {e}"))? as u64;
            self.tokens_exceeded = self.tokens > budget.tokens;
        }
        if self.tokens_exceeded || self.bytes_exceeded {
            self.output = String::new();
        } else {
            self.output.push_str(&self.line);
            if self.byte_fits(hint_bytes, budget) {
                self.fitting_lines = self.lines;
            }
        }
        if self.tokens_exceeded {
            self.line = String::new();
        } else {
            self.line.clear();
        }
        Ok(())
    }

    fn finish(
        mut self,
        path: &str,
        offset: usize,
        budget: &ReadBudget,
        has_more: bool,
    ) -> Result<String, String> {
        let hint = if has_more {
            continuation_hint(offset + self.lines)
        } else {
            String::new()
        };
        self.bytes_exceeded = !self.byte_fits(hint.len() as u64, budget);
        if self.tokens_exceeded || self.bytes_exceeded {
            return Err(self.refusal(path, offset, budget));
        }
        self.output.push_str(&hint);
        Ok(self.output)
    }

    fn refusal(&self, path: &str, offset: usize, budget: &ReadBudget) -> String {
        let first = offset + 1;
        let last = offset + self.lines;
        let mut message = String::from("Error: Read limit of ");
        if self.tokens_exceeded {
            message.push_str(&format!("{} tokens", budget.tokens));
            if self.bytes_exceeded {
                message.push_str(" and ");
            }
        }
        if self.bytes_exceeded {
            message.push_str(&format!("{} bytes", budget.bytes));
        }
        message.push_str(" exceeded. Nothing was read.");
        if self.lines == 0 {
            message.push_str(&format!(
                " Empty range at offset {offset} (0 lines, 0 bytes) of {path}. The continuation hint exceeds the byte limit."
            ));
        } else {
            message.push_str(&format!(
                " Lines {first}–{last} ({} lines, {} bytes) of {path}.",
                self.lines, self.bytes,
            ));
        }
        if self.lines != 0 && self.fitting_lines == 0 {
            message.push_str(&format!(
                " A page containing line {first} alone exceeds the limit."
            ));
        } else if self.fitting_lines != 0 {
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

    use crate::executor::tool_streams::handler_tool_streams;

    #[tokio::test]
    async fn command_pages_match_file_pages_across_buffer_boundaries() {
        let dir = tempfile::tempdir().unwrap();
        let streams = CommandStreams::new(handler_tool_streams(&dir));
        // Split a multibyte character across the first snapshot refill.
        let mut body = "x".repeat(65535);
        body.push_str("é\r\nhit one\r\ncontext\nhit two\nlast unterminated");
        let file = dir.path().join("log.txt");
        std::fs::write(&file, &body).unwrap();
        let (id, mut writer) = streams.open().await.unwrap();
        writer.write(body.as_bytes()).await.unwrap();
        writer.flush().await.unwrap();
        for (offset, limit) in [(0, 1), (1, 2), (3, 20), (5, 1)] {
            let streams = &streams;
            let read = |path: String| async move {
                read_source(
                    None,
                    None,
                    Some(streams),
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
                .await
            };
            assert_eq!(
                read(format!("bash://{id}")).await.unwrap(),
                read(file.display().to_string()).await.unwrap()
            );
        }
        let mut snapshot = CommandSnapshot::open(Some(&streams), &id).await.unwrap();
        writer.write(b"later append").await.unwrap();
        writer.close().await.unwrap();
        let mut visible = Vec::new();
        loop {
            let bytes = snapshot.fill_buf().await.unwrap();
            if bytes.is_empty() {
                break;
            }
            visible.extend_from_slice(bytes);
            let count = bytes.len();
            snapshot.consume(count);
        }
        assert_eq!(visible, body.as_bytes());
    }
}
