//! Inline watch stream retention, reconciliation, and line rendering.

use gremlins::events::ToolStatus;
use std::collections::{HashMap, VecDeque};

use ratatui::{
    style::{Modifier, Style},
    text::{Line, Span},
};

use crate::tui::protocol::StreamFrame;
use crate::tui::theme::DEFAULT_THEME;
use crate::tui::widgets::completed_tool_line;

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
    status: ToolStatus,
}

impl StreamEntry {
    pub(super) fn new(kind: StreamKind, text: impl Into<String>) -> Self {
        Self {
            kind,
            text: text.into(),
            status: ToolStatus::Succeeded,
        }
    }

    fn render(&self) -> Line<'static> {
        let style = match self.kind {
            StreamKind::Tool => return completed_tool_line(&self.text, self.status),
            StreamKind::Reasoning => Style::default()
                .fg(DEFAULT_THEME.accent_secondary)
                .add_modifier(Modifier::ITALIC),
            StreamKind::Stderr | StreamKind::Notice => Style::default()
                .fg(DEFAULT_THEME.subtle)
                .add_modifier(Modifier::DIM),
            StreamKind::Boundary => Style::default()
                .fg(DEFAULT_THEME.chrome)
                .add_modifier(Modifier::BOLD),
            _ => Style::default().fg(DEFAULT_THEME.text),
        };
        Line::from(Span::styled(self.text.clone(), style))
    }
}

pub(super) fn connection_error(value: &serde_json::Value) -> &str {
    ["message", "reason", "text"]
        .into_iter()
        .filter_map(|field| value[field].as_str())
        .find(|text| !text.trim().is_empty())
        .unwrap_or("Watch connection error.")
}

pub(super) fn watch_record_visible(record: &gremlins::log_record::LogRecord) -> bool {
    use gremlins::events::EventKind;
    // Match decoded, known kinds only; never infer visibility from a `text` field.
    // Keep admission allocation-free: CLI bodies are formatted only for display.
    match &record.event {
        EventKind::StreamChunk { .. }
        | EventKind::ReasoningChunk { .. }
        | EventKind::ToolOutputChunk { .. }
        | EventKind::StreamReset
        | EventKind::LogLine { .. }
        | EventKind::ExecOutput { .. }
        | EventKind::TurnComplete { .. }
        | EventKind::Done { .. }
        | EventKind::ToolResult { .. }
        | EventKind::RunStarted { .. }
        | EventKind::RunCompleted { .. }
        | EventKind::RunFailed { .. }
        | EventKind::RunStopped { .. }
        | EventKind::RunRemoved { .. }
        | EventKind::StageTransition { .. }
        | EventKind::StageBoundary { .. }
        | EventKind::Bail { .. }
        | EventKind::OperatorMessage { .. }
        | EventKind::Error { .. }
        | EventKind::SystemWarning { .. } => true,
        EventKind::BackgroundStarted { .. }
        | EventKind::BackgroundExited { .. }
        | EventKind::TaskFinished { .. }
        | EventKind::Ended { .. }
        | EventKind::TokenUsage { .. }
        | EventKind::ModelCallUsage { .. }
        | EventKind::UsageCommitted { .. }
        | EventKind::TurnStarted { .. } => false,
    }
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
                if !watch_record_visible(&record) {
                    return;
                }
                self.select_stream_invocation(super::protocol::stream_identity_from_record(
                    &record,
                ));
                self.push_stream_event(&record);
            }
            StreamFrame::Notice("error" | "transport_error") => {
                self.push_entry(StreamEntry::new(StreamKind::Notice, connection_error(&obj)));
            }
            StreamFrame::Notice(kind) => {
                self.select_stream_invocation(None);
                let text = format!("[{kind}: {}]", obj["message"].as_str().unwrap_or(""));
                self.push_entry(StreamEntry::new(StreamKind::Notice, text));
            }
            StreamFrame::Other => return,
        }
        self.trim_stream_lines();
    }

    pub(super) fn push_notice(&mut self, text: &str) {
        self.push_entry(StreamEntry::new(StreamKind::Notice, text));
    }

    fn push_entry(&mut self, entry: StreamEntry) {
        self.stream_tail_kind = None;
        self.stream_tail_open = false;
        self.stream_lines.push_back(entry);
        self.trim_stream_lines();
    }

    fn push_stream_event(&mut self, record: &gremlins::log_record::LogRecord) {
        use gremlins::events::EventKind;
        let entry = match &record.event {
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
            EventKind::ToolResult {
                name,
                output,
                status,
                ..
            } => {
                let mut entry = StreamEntry::new(
                    StreamKind::Tool,
                    format!("{name} {}", output.lines().next().unwrap_or("")),
                );
                entry.status = *status;
                entry
            }
            EventKind::ToolOutputChunk { name, text, .. } => StreamEntry::new(
                StreamKind::Tool,
                format!("{name} {}", text.lines().next().unwrap_or("")),
            ),
            EventKind::TurnComplete { tool_calls, .. } => {
                self.push_entry(StreamEntry::new(StreamKind::Boundary, "── turn_complete"));
                for call in tool_calls {
                    self.push_entry(StreamEntry::new(StreamKind::Tool, call));
                }
                return;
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
            _ => match record.text_body() {
                Some(body) => return self.emit_text_lines(StreamKind::Raw, &body, false),
                None => return,
            },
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
        if !fallback.is_empty()
            && !self
                .streamed_agent_text
                .trim_end()
                .ends_with(fallback.trim_end())
        {
            self.emit_text_lines(StreamKind::Text, fallback, false);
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

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::{buffer::Buffer, layout::Rect, widgets::Widget};
    use serde_json::{json, Value};

    fn push(pane: &mut StreamPane, invocation: &str, event: Value) {
        if event["type"] != "unknown" {
            serde_json::from_value::<gremlins::events::EventKind>(event.clone()).unwrap();
        }
        pane.push_stream_line(
            json!({"ts":1,"seq":1,
            "corr_id":format!("r:run:s:build:x:{invocation}"),"event":event})
            .to_string(),
        );
    }

    fn assert_completed_tool(line: &Line<'_>, title: &str) {
        assert_eq!(line.to_string(), format!("◇ {title}"));
        let area = Rect::new(0, 0, line.width() as u16, 1);
        let mut buffer = Buffer::empty(area);
        line.render(area, &mut buffer);

        let marker = &buffer[(0, 0)];
        assert_eq!(marker.fg, DEFAULT_THEME.subtle);
        assert!(!marker.modifier.contains(Modifier::ITALIC));
        for column in 2..area.width {
            let cell = &buffer[(column, 0)];
            assert_eq!(cell.fg, DEFAULT_THEME.subtle);
            assert!(cell.modifier.contains(Modifier::ITALIC));
        }
    }

    #[test]
    fn watch_visibility_preserves_payloads_and_stream_reconciliation() {
        let mut pane = StreamPane::default();
        push(
            &mut pane,
            "one",
            json!({"type":"stream_chunk","text":"joined "}),
        );
        for event in [
            json!({"type":"token_usage","prompt_tokens":42,"turns":1,"last_prompt_tokens":7}),
            json!({"type":"model_call_usage","usage":{
                "request_id":"1","provider":"test","model":"test","agent_id":"agent",
                "reported":true,"completed":true,"raw":{},"usage":{"turns":1}}}),
            json!({"type":"usage_committed","revision":1,"usage":{"revision":1}}),
            json!({"type":"turn_started","stage_run_id":"sibling"}),
        ] {
            push(&mut pane, "sibling", event);
        }
        pane.push_stream_line(json!({"type":"unknown","text":"unknown leak"}).to_string());
        push(
            &mut pane,
            "sibling",
            json!({"type":"unknown","text":"unknown leak"}),
        );
        push(
            &mut pane,
            "one",
            json!({"type":"stream_chunk","text":"answer"}),
        );
        push(
            &mut pane,
            "one",
            json!({"type":"done","text":"The timeout is 30 seconds.","summary":"Configuration inspected"}),
        );
        push(
            &mut pane,
            "one",
            json!({"type":"exec_output","text":"{\"usage\":42}","is_stderr":false,"ts":"now"}),
        );
        push(
            &mut pane,
            "one",
            json!({"type":"log_line","level":"info","line":"usage is useful"}),
        );
        push(
            &mut pane,
            "one",
            json!({"type":"system_warning","message":"careful"}),
        );
        for event in [
            json!({"type":"tool_output_chunk","id":"t1","name":"Bash",
                "call":"Bash(command=ls)","text":"partial output\nsecond line"}),
            json!({"type":"tool_result","id":"t1","name":"Bash",
                "call":"Bash(command=ls)","output":"final output\nsecond line","status":"succeeded"}),
        ] {
            push(&mut pane, "one", event);
        }
        push(
            &mut pane,
            "one",
            json!({"type":"run_completed","exit_code":0}),
        );
        push(
            &mut pane,
            "one",
            json!({"type":"turn_complete","turn":1,"text":"answer","tool_calls":[
                "Bash(command=\"pwd\", timeout=120)",
                "Read(file_path=\"README.md\", limit=50)"
            ],
            "stats":{"turn":1,"prompt_tokens":42,"completion_tokens":9},"totals":{"prompt_tokens":99,"turns":1}}),
        );
        let lines: Vec<_> = pane
            .stream_lines
            .iter()
            .map(|entry| entry.text.as_str())
            .collect();
        assert_eq!(
            lines,
            [
                "joined answer",
                "The timeout is 30 seconds.",
                "── summary: Configuration inspected",
                "── done",
                "{\"usage\":42}",
                "usage is useful",
                "warning: careful",
                "Bash partial output",
                "Bash final output",
                "run completed (exit 0)",
                "── turn_complete",
                "Bash(command=\"pwd\", timeout=120)",
                "Read(file_path=\"README.md\", limit=50)"
            ]
        );
        assert_eq!(
            pane.stream_lines
                .iter()
                .skip(10)
                .map(|entry| entry.kind)
                .collect::<Vec<_>>(),
            [StreamKind::Boundary, StreamKind::Tool, StreamKind::Tool]
        );
        let rendered = pane.log_lines();
        assert_completed_tool(&rendered[7], "Bash partial output");
        assert_completed_tool(&rendered[8], "Bash final output");
        assert_completed_tool(&rendered[11], "Bash(command=\"pwd\", timeout=120)");
        assert_completed_tool(&rendered[12], "Read(file_path=\"README.md\", limit=50)");
    }

    #[test]
    fn done_does_not_repeat_an_answer_streamed_with_a_trailing_newline() {
        let mut pane = StreamPane::default();
        push(
            &mut pane,
            "one",
            json!({"type":"stream_chunk","text":"Result:\nThe timeout is 30 seconds.\n"}),
        );
        push(
            &mut pane,
            "one",
            json!({"type":"done","text":"The timeout is 30 seconds.","summary":""}),
        );
        let lines: Vec<_> = pane
            .stream_lines
            .iter()
            .map(|entry| entry.text.as_str())
            .collect();
        assert_eq!(lines, ["Result:", "The timeout is 30 seconds.", "── done"]);
    }

    #[test]
    fn connection_notices_are_readable_without_frames() {
        let mut pane = StreamPane::default();
        for kind in ["error", "transport_error"] {
            pane.push_stream_line(
                json!({"type":kind,"message":" ","reason":"diagnostic","text":"other"}).to_string(),
            );
            pane.push_stream_line(json!({"type":kind}).to_string());
        }
        let lines: Vec<_> = pane
            .stream_lines
            .iter()
            .map(|entry| entry.text.as_str())
            .collect();
        assert_eq!(
            lines,
            [
                "diagnostic",
                "Watch connection error.",
                "diagnostic",
                "Watch connection error."
            ]
        );
        pane.push_stream_line("loading…".into());
        assert_eq!(pane.stream_lines.back().unwrap().text, "loading…");
    }
}
