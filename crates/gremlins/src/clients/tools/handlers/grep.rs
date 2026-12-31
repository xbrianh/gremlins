use std::collections::VecDeque;
use std::io::{self, BufRead, BufReader};
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use regex::Regex;

use crate::clients::tools::command_streams::{CommandSnapshot, CommandStreams};
use crate::clients::tools::registry::{push_str_arg, push_u64_arg, str_detail, ToolHandler};
use crate::clients::tools::runtime::{AgentLoopRuntime, ToolOutcome, ToolResult};
use crate::clients::tools::util::{blocking_result, parse_args, req_str};
use crate::core::paths::{enforce, io_enforce, resolve};

const GREP_MAX_LINES: usize = 2000;
const SKIP_DIRS: &[&str] = &["__pycache__", "node_modules", "target"];

pub(crate) struct GrepTool;

#[async_trait]
impl ToolHandler for GrepTool {
    fn evidence_target(&self, args_json: &str) -> Option<String> {
        let args: serde_json::Value = serde_json::from_str(args_json).ok()?;
        Some(
            args.get("path")
                .and_then(|value| value.as_str())
                .unwrap_or(".")
                .to_owned(),
        )
    }

    fn title_detail(&self, args: &serde_json::Value) -> Option<String> {
        str_detail(args, "pattern")
    }

    fn secondary_args(&self, args: &serde_json::Value) -> Vec<String> {
        let mut out = Vec::new();
        push_u64_arg(&mut out, args, "max_matches");
        push_str_arg(&mut out, args, "glob");
        push_str_arg(&mut out, args, "path");
        push_u64_arg(&mut out, args, "context_before");
        push_u64_arg(&mut out, args, "context_after");
        out
    }

    fn sandbox_check(&self, ctx: &AgentLoopRuntime, args: &serde_json::Value) -> Option<String> {
        if args
            .get("path")
            .and_then(|v| v.as_str())
            .is_some_and(|p| p.starts_with("bash://"))
        {
            return None;
        }
        let roots = ctx.sandbox.roots()?;
        enforce(
            roots,
            args.get("path").and_then(|v| v.as_str()).unwrap_or("."),
            ctx.command_context.cwd.as_deref(),
        )
    }

    fn output_cap(&self) -> bool {
        true
    }

    fn output_marker(&self, cap: u64) -> String {
        format!("\n[...truncated at {cap} bytes, lower max_matches or narrow path...]")
    }

    async fn invoke(
        &self,
        _id: &str,
        ctx: &AgentLoopRuntime,
        _invocation: &crate::clients::tools::Invocation<'_>,
        args_json: &str,
    ) -> ToolResult {
        Ok(ToolOutcome::from(grep_invoke(ctx, args_json).await))
    }
}

fn is_binary_prefix(path: &Path) -> bool {
    match std::fs::File::open(path) {
        Ok(mut f) => {
            use std::io::Read;
            let mut buf = [0u8; 8192];
            match f.read(&mut buf) {
                Ok(n) => buf[..n].contains(&0),
                Err(_) => true,
            }
        }
        Err(_) => true,
    }
}

fn fnmatch_name(name: &str, pat: &str) -> bool {
    glob::Pattern::new(pat)
        .map(|p| p.matches(name))
        .unwrap_or(false)
}

#[derive(Clone, Copy)]
struct GrepOptions {
    max_matches: usize,
    context_before: usize,
    context_after: usize,
}

/// Accumulates match/context output across the files visited by one grep
/// invocation. Keeping the mutable scan state together avoids threading four
/// separate `&mut` references through the recursive walk.
struct GrepCollector {
    matches: Vec<String>,
    match_count: usize,
    blocked: bool,
    truncated: bool,
}

/// Shared per-file matcher. Both the single-file and directory-walk grep
/// paths call this so match formatting, context expansion, and truncation
/// semantics cannot drift between the two.
fn append_file_matches(
    path: &Path,
    mut reader: impl BufRead,
    pattern: &Regex,
    options: &GrepOptions,
    out: &mut GrepCollector,
) -> io::Result<()> {
    let mut scan = FileMatches::new(path, options, out);
    let mut bytes = Vec::new();
    loop {
        bytes.clear();
        if reader.read_until(b'\n', &mut bytes)? == 0 || !scan.line(&mut bytes, pattern) {
            return Ok(());
        }
    }
}

struct FileMatches<'a> {
    path: &'a Path,
    options: &'a GrepOptions,
    out: &'a mut GrepCollector,
    context: bool,
    before: VecDeque<(usize, String)>,
    last_emitted: usize,
    after_end: usize,
    line_no: usize,
}

impl<'a> FileMatches<'a> {
    fn new(path: &'a Path, options: &'a GrepOptions, out: &'a mut GrepCollector) -> Self {
        Self {
            path,
            options,
            out,
            context: options.context_before > 0 || options.context_after > 0,
            before: VecDeque::new(),
            last_emitted: 0,
            after_end: 0,
            line_no: 0,
        }
    }
    fn line(&mut self, bytes: &mut Vec<u8>, pattern: &Regex) -> bool {
        self.line_no += 1;
        let line_no = self.line_no;
        // Match str::lines: remove LF and its optional preceding CR, but
        // retain a bare CR on an unterminated final line.
        if bytes.last() == Some(&b'\n') {
            bytes.pop();
            if bytes.last() == Some(&b'\r') {
                bytes.pop();
            }
        }
        let line = String::from_utf8_lossy(bytes);
        let matched = pattern.is_match(&line);
        if matched {
            // Only an additional match proves truncation. In particular it
            // must not leak into an admitted match's after-context.
            if self.out.match_count >= self.options.max_matches {
                self.out.truncated = true;
                return false;
            }
            self.out.match_count += 1;
            if self.context {
                let start = self
                    .before
                    .front()
                    .map_or(self.line_no, |(number, _)| *number);
                if self.out.blocked && (self.last_emitted == 0 || start > self.last_emitted + 1) {
                    self.out.matches.push("--".to_owned());
                }
                for (number, text) in self.before.drain(..) {
                    self.out
                        .matches
                        .push(format!("{}-{number}-{text}", self.path.display()));
                }
                self.out.blocked = true;
            }
            self.out
                .matches
                .push(format!("{}:{line_no}:{line}", self.path.display()));
            self.last_emitted = self.line_no;
            self.after_end = self.line_no.saturating_add(self.options.context_after);
        } else if self.context && self.line_no <= self.after_end {
            self.out
                .matches
                .push(format!("{}-{line_no}-{line}", self.path.display()));
            self.last_emitted = self.line_no;
        } else if self.options.context_before > 0 {
            if self.before.len() == self.options.context_before {
                self.before.pop_front();
            }
            self.before.push_back((self.line_no, line.into_owned()));
        }
        true
    }
}

fn scan_file(
    path: &Path,
    is_symlink: bool,
    roots: Option<&[PathBuf]>,
    pattern: &Regex,
    options: &GrepOptions,
    out: &mut GrepCollector,
) {
    // Skip files that resolve outside any allowed root (e.g. via a symlink).
    // `None` roots means containment is disabled (AllowAll).
    if let Some(roots) = roots {
        if io_enforce(path, roots).is_some() {
            return;
        }
    }
    if is_symlink && !path.is_file() {
        return;
    }
    if is_binary_prefix(path) {
        return;
    }
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(_) => return,
    };
    let _ = append_file_matches(path, BufReader::new(file), pattern, options, out);
}

fn walk_grep(
    dir: &Path,
    roots: Option<&[PathBuf]>,
    pattern: &Regex,
    glob_filter: Option<&str>,
    options: &GrepOptions,
    out: &mut GrepCollector,
) {
    let mut entries: Vec<_> = match std::fs::read_dir(dir) {
        Ok(rd) => rd.filter_map(|e| e.ok()).collect(),
        Err(_) => return,
    };
    entries.sort_by_key(|e| e.file_name());
    let mut dirs = Vec::new();
    let mut files = Vec::new();
    for e in entries {
        let name = e.file_name();
        let name_str = name.to_string_lossy();
        let ft = match e.file_type() {
            Ok(ft) => ft,
            Err(_) => continue,
        };
        if ft.is_dir() {
            if name_str.starts_with('.') || SKIP_DIRS.contains(&name_str.as_ref()) {
                continue;
            }
            dirs.push(e.path());
        } else if ft.is_file() || ft.is_symlink() {
            files.push((e.path(), name_str.into_owned(), ft.is_symlink()));
        }
    }
    for (path, name, is_symlink) in files {
        if out.truncated {
            return;
        }
        if let Some(g) = glob_filter {
            if !fnmatch_name(&name, g) {
                continue;
            }
        }
        scan_file(&path, is_symlink, roots, pattern, options, out);
    }
    for d in dirs {
        if out.truncated {
            return;
        }
        // The base directory can itself resolve outside the allowed roots.
        if let Some(roots) = roots {
            if io_enforce(&d, roots).is_some() {
                continue;
            }
        }
        walk_grep(&d, roots, pattern, glob_filter, options, out);
    }
}

pub(crate) async fn grep_invoke(ctx: &AgentLoopRuntime, args_json: &str) -> Result<String, String> {
    let cwd = ctx.command_context.cwd.clone();
    let roots = ctx.sandbox.roots().map(|r| r.to_vec());
    let streams = ctx.command_context.command_streams.clone();
    let args_json = args_json.to_string();
    grep_source(
        cwd.as_deref(),
        roots.as_deref(),
        streams.as_ref(),
        &args_json,
    )
    .await
}

async fn grep_source(
    cwd: Option<&Path>,
    roots: Option<&[PathBuf]>,
    streams: Option<&CommandStreams>,
    args_json: &str,
) -> Result<String, String> {
    let args = parse_args(args_json)?;
    let pat = req_str(&args, "pattern")?;
    let pattern = Regex::new(pat).map_err(|e| format!("Error: invalid regex: {e}"))?;
    let search_path = args.get("path").and_then(|v| v.as_str()).unwrap_or(".");
    let glob_filter = args
        .get("glob")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty());
    let max_matches = args
        .get("max_matches")
        .and_then(|v| v.as_u64())
        .map(|n| n as usize)
        .unwrap_or(GREP_MAX_LINES);
    if max_matches == 0 {
        return Err("Error: max_matches must be at least 1".into());
    }
    let options = GrepOptions {
        max_matches,
        context_before: args
            .get("context_before")
            .and_then(|v| v.as_u64())
            .unwrap_or(0) as usize,
        context_after: args
            .get("context_after")
            .and_then(|v| v.as_u64())
            .unwrap_or(0) as usize,
    };
    let mut out = GrepCollector {
        matches: Vec::new(),
        match_count: 0,
        blocked: false,
        truncated: false,
    };
    if let Some(id) = search_path.strip_prefix("bash://") {
        let mut reader = CommandSnapshot::open(streams, id).await?;
        let mut scan = FileMatches::new(Path::new(search_path), &options, &mut out);
        let mut bytes = Vec::new();
        loop {
            let available = reader.fill_buf().await.map_err(|e| format!("Error: {e}"))?;
            if available.is_empty() {
                if !bytes.is_empty() {
                    scan.line(&mut bytes, &pattern);
                }
                break;
            }
            let count = available
                .iter()
                .position(|&b| b == b'\n')
                .map_or(available.len(), |i| i + 1);
            bytes.extend_from_slice(&available[..count]);
            let complete = bytes.last() == Some(&b'\n');
            reader.consume(count);
            if complete {
                if !scan.line(&mut bytes, &pattern) {
                    break;
                }
                bytes.clear();
            }
        }
        return Ok(render_matches(out, &options));
    }
    let search_path = search_path.to_owned();
    let cwd = cwd.map(Path::to_path_buf);
    let roots = roots.map(<[PathBuf]>::to_vec);
    let glob_filter = glob_filter.map(str::to_owned);
    blocking_result(move || {
        let base = resolve(&search_path, cwd.as_deref());
        let roots = roots.as_deref();
        let glob_filter = glob_filter.as_deref();
        if !base.exists() {
            return Err(format!("Error: path does not exist: {}", base.display()));
        }
        if base.is_file() {
            let name = base.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if let Some(roots) = roots {
                if let Some(err) = io_enforce(&base, roots) {
                    return Err(err);
                }
            }
            if glob_filter.is_none_or(|g| fnmatch_name(name, g)) {
                if is_binary_prefix(&base) {
                    return Ok("(no matches)".into());
                }
                let file = std::fs::File::open(&base).map_err(|e| format!("Error: {e}"))?;
                append_file_matches(&base, BufReader::new(file), &pattern, &options, &mut out)
                    .map_err(|e| format!("Error: {e}"))?;
            }
        } else {
            walk_grep(&base, roots, &pattern, glob_filter, &options, &mut out);
        }
        Ok(render_matches(out, &options))
    })
    .await
}

fn render_matches(out: GrepCollector, options: &GrepOptions) -> String {
    if out.matches.is_empty() {
        return "(no matches)".into();
    }
    let mut result = out.matches.join("\n");
    if out.truncated {
        result.push_str(&format!("\n[truncated at {} matches]", options.max_matches));
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn command_context_matches_file_context_across_buffer_boundaries() {
        use crate::executor::tool_streams::handler_tool_streams;

        let dir = tempfile::tempdir().unwrap();
        let streams = CommandStreams::new(handler_tool_streams(&dir));
        let mut body = "x".repeat(65535);
        body.push_str("é\r\nhit one\r\ncontext\nhit two\ntail\nhit three");
        let file = dir.path().join("log.txt");
        std::fs::write(&file, &body).unwrap();
        let (id, mut writer) = streams.open().await.unwrap();
        writer.write(body.as_bytes()).await.unwrap();
        writer.close().await.unwrap();
        let uri = format!("bash://{id}");
        for max_matches in [1, 2, 3] {
            let streams = &streams;
            let grep = |path: String, glob: Option<String>| async move {
                grep_source(
                    None,
                    None,
                    Some(streams),
                    &serde_json::json!({
                        "path": path, "pattern": "hit|é", "context_before": 1,
                        "context_after": 1, "max_matches": max_matches, "glob": glob,
                    })
                    .to_string(),
                )
                .await
            };
            for glob in [None, Some("*.log")] {
                assert_eq!(
                    grep(uri.clone(), glob.map(str::to_owned))
                        .await
                        .unwrap()
                        .replace(&uri, "log"),
                    grep(file.display().to_string(), None)
                        .await
                        .unwrap()
                        .replace(file.to_str().unwrap(), "log")
                );
            }
        }
    }
}
