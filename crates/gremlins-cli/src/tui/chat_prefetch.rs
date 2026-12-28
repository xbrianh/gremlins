//! Message-aware context pre-fetching.
//!
//! Scans the operator's message for gremlin IDs and definition names, then
//! fetches a bounded context block to inject into the user message so the
//! model doesn't burn its first turn on discovery tools.
//!
//! Each matcher is bounded: at most N candidates, at most B output bytes per
//! matcher. Failures (unavailable summary, malformed definition, timeout) silently omit
//! that candidate. The overall pre-fetch block is capped at 2000 bytes so it
//! never crowds out the operator's actual message.
//!
//! This module is designed to run inside `spawn_blocking` under a timeout —
//! it performs synchronous I/O (directory scans, file reads) and must never
//! execute on the TUI's async event-loop thread.

use std::path::PathBuf;
use std::time::Instant;

use gremlins::definition::r#static::summarize_definition;
use gremlins::executor::gremlin::{ChatAttemptSummary, ChatPrefetchReader};

/// Maximum bytes for the entire pre-fetch block.
const MAX_BLOCK_BYTES: usize = 2000;

/// Maximum bytes per matcher section body (before the section header).
const MAX_PER_MATCHER_BYTES: usize = 800;

const MAX_GREMLIN_IDS: usize = 3;
const MAX_DEFINITION_NAMES: usize = 3;

/// Pre-fetch context for the operator's message.
///
/// Returns a plain-text block to inject into the user message, or an empty
/// string when nothing was pre-fetched.
///
/// `deadline` is the absolute `Instant` after which further work should be
/// abandoned. Each matcher and each candidate within a matcher checks the
/// deadline so that completed sections are returned even when the caller's
/// timeout fires mid-way.
///
/// # Degradation
///
/// Every matcher degrades gracefully: an unavailable summary, an unreadable
/// definition, or a malformed definition silently omits that candidate — the
/// pre-fetch block never fails the turn.
pub(crate) fn prefetch_context(text: &str, project_root: &str, deadline: Instant) -> String {
    let mut sections: Vec<String> = Vec::new();

    if let Some(s) = prefetch_gremlins(text, deadline) {
        sections.push(s);
    }
    if let Some(s) = prefetch_definitions(text, project_root, deadline) {
        sections.push(s);
    }

    if sections.is_empty() {
        return String::new();
    }

    let mut block = String::from("## Pre-fetched context\n\n");
    for section in &sections {
        block.push_str(section);
        block.push('\n');
    }

    cap_bytes(block, MAX_BLOCK_BYTES)
}

// ── Gremlin ID matcher ────────────────────────────────────────────────────

fn prefetch_gremlins(text: &str, deadline: Instant) -> Option<String> {
    // Match IDs created by Gremlin::init: <definition_name>-<4 hex digits>.
    let re_persistent = regex::Regex::new(r"\b[a-zA-Z][a-zA-Z0-9_-]*[_-][a-fA-F0-9]{4}\b").ok()?;

    let mut seen = std::collections::HashSet::new();
    let mut ids: Vec<&str> = Vec::new();

    for m in re_persistent.find_iter(text) {
        if ids.len() >= MAX_GREMLIN_IDS {
            break;
        }
        let s = m.as_str();
        if seen.insert(s.to_string()) {
            ids.push(s);
        }
    }

    if ids.is_empty() {
        return None;
    }

    let reader = ChatPrefetchReader::capture();
    let mut lines: Vec<String> = Vec::new();

    for &id in &ids {
        if Instant::now() >= deadline {
            break;
        }
        let summary = match reader.summary(id) {
            Some(s) => s,
            None => continue,
        };
        let line = format!("{id}: {}", format_attempt_summary(&summary));
        // Cap each individual line at ~200 chars just in case
        lines.push(cap_bytes(line, 240));
    }

    if lines.is_empty() {
        return None;
    }

    let body = lines.join("\n");
    let body = cap_bytes(body, MAX_PER_MATCHER_BYTES);
    Some(format!("### Gremlins\n{body}"))
}

/// Format typed enrichment without knowing its storage representation.
fn format_attempt_summary(attempt: &ChatAttemptSummary) -> String {
    let status = attempt.status().unwrap_or("?");
    let stage = attempt.stage().unwrap_or("?");
    let error = attempt.error().unwrap_or("");

    let mut summary = format!("status={status}, stage={stage}");
    if !error.is_empty() {
        summary.push_str(&format!(", error={}", truncate_str(error, 80)));
    }
    if let Some(detail) = attempt.bail_detail() {
        summary.push_str(&format!(", bail_reason={}", truncate_str(detail, 80)));
    }
    summary
}

// ── Definition name matcher ───────────────────────────────────────────────

fn prefetch_definitions(text: &str, project_root: &str, deadline: Instant) -> Option<String> {
    let definitions = gremlins::core::discovery::list_definitions(PathBuf::from(project_root));

    if definitions.is_empty() {
        return None;
    }

    let mut matched: Vec<&(String, PathBuf)> = Vec::new();
    for def in &definitions {
        if Instant::now() >= deadline {
            break;
        }
        if matched.len() >= MAX_DEFINITION_NAMES {
            break;
        }
        // Match on word boundaries so short names like "qa" don't match
        // "quality" and single-letter names don't match every message.
        let escaped = regex::escape(&def.0);
        let pattern = format!(r"(?i)\b{}\b", escaped);
        if let Ok(re) = regex::Regex::new(&pattern) {
            if re.is_match(text) {
                matched.push(def);
            }
        }
    }

    if matched.is_empty() {
        return None;
    }

    let mut lines: Vec<String> = Vec::new();

    for (name, path) in &matched {
        if Instant::now() >= deadline {
            break;
        }
        let summary = match summarize_definition(path) {
            Ok(summary) => summary,
            Err(_) => continue,
        };
        if summary.stages.is_empty() {
            continue;
        }

        let stage_list = summary.stages.join(" → ");
        lines.push(format!("{name}: {stage_list}"));
    }

    if lines.is_empty() {
        return None;
    }

    let body = lines.join("\n");
    let body = cap_bytes(body, MAX_PER_MATCHER_BYTES);
    Some(format!("### Definitions\n{body}"))
}

// ── Helpers ───────────────────────────────────────────────────────────────

/// Truncate `s` to at most `max` bytes on a character boundary, appending
/// a truncation marker when bytes are dropped. The marker is included in the
/// byte budget. When `max` is smaller than the marker itself the result is a
/// plain truncation without the marker.
fn cap_bytes(s: String, max: usize) -> String {
    if s.len() <= max {
        return s;
    }
    let marker = "\n[truncated]";
    if max <= marker.len() {
        // Budget too small even for the marker — return a plain char-boundary
        // truncation.
        let mut end = max;
        while end > 0 && !s.is_char_boundary(end) {
            end -= 1;
        }
        return s[..end].to_string();
    }
    let budget = max - marker.len();
    let mut end = budget;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = s[..end].to_string();
    out.push_str(marker);
    out
}

/// Truncate `s` to at most `max_chars` characters on a character boundary,
/// appending `…` when characters are dropped.
fn truncate_str(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        s.to_string()
    } else {
        format!("{}…", s.chars().take(max_chars).collect::<String>())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    // Serialize tests that mutate the process-wide `GREMLINS_SANDBOX_ROOT`
    // and `gremlins::config::clear_global()`. This lock is shared with the
    // `chat_context` test module because both mutate the same process-global
    // environment/config; a per-module lock would let them race.
    use crate::tui::test_support::CONFIG_ENV_LOCK as GLOBAL_CONFIG_LOCK;

    /// Set up a temporary sandbox directory as `GREMLINS_SANDBOX_ROOT`.
    /// Returns the guard (must be held for the test duration) and the
    /// sandbox path. On drop the env var is restored and global config
    /// is cleared.
    struct SandboxGuard {
        _lock: std::sync::MutexGuard<'static, ()>,
        dir: tempfile::TempDir,
        prev: Option<String>,
    }

    impl SandboxGuard {
        fn new() -> Self {
            let lock = GLOBAL_CONFIG_LOCK.lock().unwrap();
            let dir = tempfile::tempdir().unwrap();
            let prev = std::env::var("GREMLINS_SANDBOX_ROOT").ok();
            std::env::set_var("GREMLINS_SANDBOX_ROOT", dir.path());
            gremlins::config::clear_global();
            SandboxGuard {
                _lock: lock,
                dir,
                prev,
            }
        }

        fn path(&self) -> &std::path::Path {
            self.dir.path()
        }
    }

    impl Drop for SandboxGuard {
        fn drop(&mut self) {
            match self.prev.as_ref() {
                Some(v) => std::env::set_var("GREMLINS_SANDBOX_ROOT", v),
                None => std::env::remove_var("GREMLINS_SANDBOX_ROOT"),
            }
            gremlins::config::clear_global();
        }
    }

    // ── cap_bytes ─────────────────────────────────────────────────────

    #[test]
    fn cap_bytes_exact_boundary() {
        let s = "hello".to_string();
        assert_eq!(cap_bytes(s, 5), "hello");
    }

    #[test]
    fn cap_bytes_truncates() {
        let s = "hello world, this is a test".to_string();
        let result = cap_bytes(s, 20);
        assert!(result.starts_with("hello wo"));
        assert!(result.contains("[truncated]"));
        assert!(result.len() <= 20);
    }

    #[test]
    fn cap_bytes_below_marker_size() {
        // max is smaller than the "\n[truncated]" marker (12 bytes).
        let s = "hello world".to_string();
        let result = cap_bytes(s, 5);
        assert!(!result.contains("[truncated]"));
        assert_eq!(result, "hello");
    }

    // ── truncate_str ──────────────────────────────────────────────────

    #[test]
    fn truncate_str_no_truncation() {
        assert_eq!(truncate_str("hello", 10), "hello");
    }

    #[test]
    fn truncate_str_truncates() {
        let result = truncate_str("hello world this is long", 10);
        assert!(result.starts_with("hello worl"));
        assert!(result.ends_with('…'));
    }

    #[test]
    fn truncate_str_utf8_boundary() {
        // Multi-byte characters — must not panic.
        let result = truncate_str("héllo wörld with ünicode", 8);
        assert!(result.ends_with('…'));
        // Should have exactly 8 chars + ellipsis.
        assert_eq!(result.chars().count(), 9); // 8 + '…'
    }

    // ── prefetch_context: empty / no-match ────────────────────────────

    #[test]
    fn no_matches_returns_empty() {
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        let result = prefetch_context("just some random text here", "/tmp", deadline);
        assert!(result.is_empty());
    }

    #[test]
    fn mentioned_definition_inlines_recipe_even_when_disabled() {
        let sandbox = SandboxGuard::new();
        let project = sandbox.path().join("project");
        let overlay = project.join(".gremlins");
        std::fs::create_dir_all(overlay.join("stages")).unwrap();
        std::fs::write(
            overlay.join("local.gremlin.md"),
            "---\ndescription: Local work\ndisable-model-invocation: true\n---\n# @use check\n# @exec finish\n```run\necho done\n```\n",
        )
        .unwrap();
        std::fs::write(
            overlay.join("stages/check.gremlin.md"),
            "---\ndescription: Check work\n---\n# @exec format\n```run\necho format\n```\n# @exec test\n```run\necho test\n```\n",
        )
        .unwrap();

        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        assert_eq!(
            prefetch_context("please run local", project.to_str().unwrap(), deadline),
            "## Pre-fetched context\n\n### Definitions\nlocal: format → test → finish\n"
        );
    }

    #[test]
    fn prefetch_gremlins_deduplicates_and_caps() {
        let _sandbox = SandboxGuard::new();
        gremlins::store_test_support::seed_chat_prefetch_deduplicates_and_caps();

        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        let result = prefetch_gremlins(
            "what about local-abc1? and local-abc1 again? and local-def4? and drag-optimizer-ab12?",
            deadline,
        );

        assert_eq!(
            result.as_deref(),
            Some("### Gremlins\nlocal-abc1: status=done, stage=implement\ndrag-optimizer-ab12: status=done, stage=implement")
        );
    }

    #[test]
    fn prefetch_gremlins_degraded_by_bad_entry() {
        let _sandbox = SandboxGuard::new();
        gremlins::store_test_support::seed_chat_prefetch_degraded_by_bad_entry();

        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        let result = prefetch_gremlins("local-c789", deadline);

        assert_eq!(
            result.as_deref(),
            Some("### Gremlins\nlocal-c789: status=bailed, stage=review, error=something went wrong, bail_reason=tests failed")
        );
    }
}
