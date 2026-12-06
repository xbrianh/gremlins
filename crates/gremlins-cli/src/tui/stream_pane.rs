//! Inline watch stream retention, reconciliation, and line rendering.

use std::collections::{HashMap, VecDeque};

use ratatui::{
    style::{Modifier, Style},
    text::{Line, Span},
};

use crate::presentation::Usage;
use crate::tui::protocol::StreamFrame;
use crate::tui::theme::DEFAULT_THEME;

/// Maximum number of raw log lines retained in the inline stream pane. The
/// renderer still tail-slices by wrapped rows, but this bound keeps the
/// per-frame mapping cost independent of how long the pane has been open.
pub(super) const WATCH_STREAM_MAX_LINES: usize = 2_000;

pub(super) type StreamInvocation = (String, String, String);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StreamKind {
    Text,
    Reasoning,
    Stdout,
    Stderr,
    Tool,
    Notice,
    Boundary,
    Raw,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct StreamEntry {
    pub(super) kind: StreamKind,
    pub(super) text: String,
}

impl StreamEntry {
    pub(super) fn new(kind: StreamKind, text: impl Into<String>) -> Self {
        Self {
            kind,
            text: text.into(),
        }
    }

    fn render(&self) -> Line<'static> {
        let style = match self.kind {
            StreamKind::Reasoning => Style::default()
                .fg(DEFAULT_THEME.accent_secondary)
                .add_modifier(Modifier::ITALIC),
            StreamKind::Stderr | StreamKind::Notice => Style::default()
                .fg(DEFAULT_THEME.subtle)
                .add_modifier(Modifier::DIM),
            StreamKind::Tool => Style::default().fg(DEFAULT_THEME.subtle),
            StreamKind::Boundary => Style::default()
                .fg(DEFAULT_THEME.chrome)
                .add_modifier(Modifier::BOLD),
            _ => Style::default().fg(DEFAULT_THEME.text),
        };
        Line::from(Span::styled(self.text.clone(), style))
    }
}

fn raw_display(value: &serde_json::Value, raw: &str) -> String {
    value
        .get("text")
        .and_then(|text| text.as_str())
        .unwrap_or(raw)
        .to_owned()
}

#[derive(Default)]
pub(super) struct StreamPane {
    pub(super) stream_lines: VecDeque<StreamEntry>,
    /// Kind of the most recent logical text/reasoning line, if any.
    pub(super) stream_tail_kind: Option<StreamKind>,
    /// Whether the most recent logical text/reasoning line can still be
    /// appended to (i.e. it has not been terminated by a newline).
    pub(super) stream_tail_open: bool,
    /// Agent response text accumulated since the last `stream_reset`; used to
    /// avoid re-displaying `Done.text` that was already streamed.
    pub(super) streamed_agent_text: String,
    pub(super) stream_invocation: Option<StreamInvocation>,
    pub(super) invocation_agent_text: HashMap<Option<StreamInvocation>, String>,
}

impl StreamPane {
    /// Append a line to the inline stream pane.
    ///
    /// Incremental agent `text`/`reasoning` fragments are folded into styled
    /// logical lines before retention so the 2,000-entry cap counts output
    /// lines rather than individual stream deltas.
    pub(super) fn push_stream_line(&mut self, line: String) {
        let Ok(obj) = serde_json::from_str::<serde_json::Value>(&line) else {
            self.push_entry(StreamEntry::new(StreamKind::Raw, line));
            return;
        };
        // Decode original envelopes so duplicate fields cannot collapse silently.
        let frame = if obj.get("event").is_some() {
            match gremlins::log_record::LogRecord::decode(&line) {
                Ok(record) => StreamFrame::Record(Box::new(record)),
                Err(_) => return,
            }
        } else {
            StreamFrame::classify(&obj)
        };
        match frame {
            StreamFrame::Record(record) => {
                self.select_stream_invocation(super::protocol::stream_identity_from_record(
                    &record,
                ));
                self.push_stream_event(&record.event, line);
            }
            StreamFrame::Notice("error" | "transport_error") => {
                self.push_entry(StreamEntry::new(StreamKind::Raw, raw_display(&obj, &line)));
            }
            StreamFrame::Notice(kind) => {
                self.select_stream_invocation(None);
                let text = if kind == "lagged" {
                    format!(
                        "[stream discontinuity: skipped {} events]",
                        obj["skipped"].as_u64().unwrap_or(0)
                    )
                } else {
                    format!("[{kind}: {}]", obj["message"].as_str().unwrap_or(""))
                };
                self.push_entry(StreamEntry::new(StreamKind::Notice, text));
            }
            StreamFrame::Other => {
                if matches!(
                    obj["type"].as_str(),
                    Some(
                        "stream_chunk"
                            | "reasoning_chunk"
                            | "tool_output_chunk"
                            | "tool_result"
                            | "turn_complete"
                            | "done"
                            | "stream_reset"
                            | "stage_boundary"
                            | "exec_output"
                    )
                ) {
                    return;
                }
                self.push_entry(StreamEntry::new(StreamKind::Raw, raw_display(&obj, &line)));
            }
        }
        self.trim_stream_lines();
    }

    fn push_entry(&mut self, entry: StreamEntry) {
        self.stream_tail_kind = None;
        self.stream_tail_open = false;
        self.stream_lines.push_back(entry);
        self.trim_stream_lines();
    }

    fn push_stream_event(&mut self, event: &gremlins::events::EventKind, raw: String) {
        use gremlins::events::EventKind;
        let entry = match event {
            EventKind::StreamChunk { text } => {
                return self.emit_text_lines(StreamKind::Text, text, true)
            }
            EventKind::ReasoningChunk { text } => {
                return self.emit_text_lines(StreamKind::Reasoning, text, true)
            }
            EventKind::ExecOutput {
                text, is_stderr, ..
            } => {
                return self.emit_text_lines(
                    if *is_stderr {
                        StreamKind::Stderr
                    } else {
                        StreamKind::Stdout
                    },
                    text,
                    false,
                )
            }
            EventKind::ToolOutputChunk { name, text, .. }
            | EventKind::ToolResult {
                name, output: text, ..
            } => StreamEntry::new(
                StreamKind::Tool,
                format!("◆ {name} {}", text.lines().next().unwrap_or("")),
            ),
            EventKind::TurnComplete { stats, totals, .. } => {
                let usage = usage_from(stats.as_ref());
                let total = usage_from_totals(totals.as_ref());
                let mut summary = crate::presentation::usage_title_from_counts(&usage, &total);
                if let Some(new) = usage.cache_creation_input_tokens {
                    summary.push_str(&format!(
                        " · new {}",
                        crate::presentation::compact_tokens(Some(new))
                    ));
                }
                StreamEntry::new(
                    StreamKind::Boundary,
                    format!("── turn_complete · {summary}"),
                )
            }
            EventKind::Done { text, summary, .. } => return self.push_done_line(text, summary),
            EventKind::StreamReset => {
                self.streamed_agent_text.clear();
                StreamEntry::new(StreamKind::Boundary, "── stream_reset")
            }
            EventKind::StageBoundary {
                stage, stage_type, ..
            } => StreamEntry::new(
                StreamKind::Boundary,
                if stage.is_empty() {
                    "── idle".to_owned()
                } else {
                    format!("── {stage} ({stage_type})")
                },
            ),
            _ => StreamEntry::new(StreamKind::Raw, raw),
        };
        self.push_entry(entry);
    }

    fn select_stream_invocation(&mut self, invocation: Option<StreamInvocation>) {
        if self.stream_invocation == invocation {
            return;
        }
        self.invocation_agent_text.insert(
            self.stream_invocation.take(),
            std::mem::take(&mut self.streamed_agent_text),
        );
        self.streamed_agent_text = self
            .invocation_agent_text
            .remove(&invocation)
            .unwrap_or_default();
        self.stream_invocation = invocation;
        // Only adjacent fragments may coalesce; never append across a sibling.
        self.stream_tail_kind = None;
        self.stream_tail_open = false;
    }

    /// Clear the inline stream pane's log buffer.
    pub(super) fn clear_stream(&mut self) {
        self.stream_lines.clear();
        self.stream_tail_kind = None;
        self.stream_tail_open = false;
        self.streamed_agent_text.clear();
        self.stream_invocation = None;
        self.invocation_agent_text.clear();
    }

    /// Emit text lines for a given kind, optionally coalescing adjacent
    /// same-kind fragments.
    ///
    /// When `coalesce` is true (text/reasoning), the first non-empty part
    /// is merged with the most recent stream line when its kind matches and
    /// the line has not been terminated by a newline.  When `coalesce` is
    /// false (stdout/stderr), every non-empty part is pushed as a standalone
    /// line with tail state reset.
    ///
    /// Empty parts produced by consecutive or trailing newlines are always
    /// dropped so the renderer never draws blank rows.
    fn emit_text_lines(&mut self, kind: StreamKind, text: &str, coalesce: bool) {
        if text.is_empty() {
            return;
        }

        // Accumulate the raw fragment so streamed_agent_text matches the
        // agent's true output and dedup against Done.text works correctly.
        if kind == StreamKind::Text {
            self.streamed_agent_text.push_str(text);
        }

        // A leading newline terminates the prior open line — "a" + "\n\nb"
        // should render as two lines, not "ab".
        if coalesce && text.starts_with('\n') {
            self.stream_tail_open = false;
        } else if !coalesce {
            self.stream_tail_kind = None;
            self.stream_tail_open = false;
        }

        let ends_with_newline = text.ends_with('\n');
        let parts: Vec<&str> = text.split('\n').filter(|p| !p.is_empty()).collect();

        if parts.is_empty() {
            // The payload was only newlines — treat as a line terminator.
            if coalesce && ends_with_newline {
                self.stream_tail_open = false;
            }
            return;
        }

        for (idx, part) in parts.iter().enumerate() {
            let line_terminated = idx + 1 < parts.len() || ends_with_newline;

            if coalesce {
                if idx == 0 && self.stream_tail_kind == Some(kind) && self.stream_tail_open {
                    self.append_to_last_line(kind, part);
                } else {
                    self.stream_lines.push_back(StreamEntry::new(kind, *part));
                }

                self.stream_tail_kind = Some(kind);
                self.stream_tail_open = !line_terminated;
            } else {
                self.stream_tail_kind = None;
                self.stream_tail_open = false;
                self.stream_lines.push_back(StreamEntry::new(kind, *part));
            }
        }
    }

    /// Append `text` only when the last native event has the matching kind.
    fn append_to_last_line(&mut self, kind: StreamKind, text: &str) {
        if let Some(last) = self.stream_lines.back_mut() {
            if last.kind == kind {
                last.text.push_str(text);
                return;
            }
        }
        self.stream_lines.push_back(StreamEntry::new(kind, text));
    }

    fn push_done_line(&mut self, done_text: &str, summary: &str) {
        let fallback = if done_text.is_empty() {
            summary
        } else {
            done_text
        };
        if self.streamed_agent_text.is_empty() && !fallback.is_empty() {
            self.emit_text_lines(StreamKind::Text, fallback, true);
        }
        if !summary.is_empty() && summary != fallback {
            self.push_entry(StreamEntry::new(
                StreamKind::Raw,
                format!("── summary: {summary}"),
            ));
        }
        self.push_entry(StreamEntry::new(StreamKind::Boundary, "── done"));
    }

    fn trim_stream_lines(&mut self) {
        while self.stream_lines.len() > WATCH_STREAM_MAX_LINES {
            self.stream_lines.pop_front();
        }
        if self.stream_lines.is_empty() {
            self.stream_tail_kind = None;
            self.stream_tail_open = false;
        }
    }

    pub(super) fn log_lines(&self) -> Vec<Line<'static>> {
        self.stream_lines
            .iter()
            .map(StreamEntry::render)
            .filter(|line| {
                // Suppress blank entries: a line whose visible text is
                // empty or all whitespace must consume no viewport rows.
                // Structural events (done, stage_boundary, etc.) always
                // carry a visible label so they are never filtered here.
                line.spans
                    .iter()
                    .any(|s| !s.content.as_ref().trim().is_empty())
            })
            .collect()
    }
}

fn usage_from_totals(totals: Option<&gremlins::events::UsageStats>) -> Usage {
    totals
        .map(|totals| Usage {
            prompt_tokens: totals.prompt_tokens,
            completion_tokens: totals.completion_tokens,
            reasoning_tokens: totals.reasoning_tokens,
            cached_input_tokens: totals.cached_input_tokens,
            cache_creation_input_tokens: totals.cache_creation_input_tokens,
            ..Usage::default()
        })
        .unwrap_or_default()
}

fn usage_from(stats: Option<&gremlins::events::TurnStats>) -> Usage {
    stats
        .map(|stats| Usage {
            prompt_tokens: stats.prompt_tokens,
            completion_tokens: stats.completion_tokens,
            reasoning_tokens: stats.reasoning_tokens,
            cached_input_tokens: stats.cached_input_tokens,
            cache_creation_input_tokens: stats.cache_creation_input_tokens,
            ..Usage::default()
        })
        .unwrap_or_default()
}
