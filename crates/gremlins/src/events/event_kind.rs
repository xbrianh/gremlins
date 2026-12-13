//! The single `EventKind` enum that subsumes `DaemonEvent`, `InteractiveEvent`,
//! and native attachment display records.
//!
//! The bus routes `DispatchEvent<EventKind>` values to subscribers based on
//! segment-aware `CorrId` prefix matching.

use serde::{Deserialize, Serialize};

use super::stats::{ModelCallUsage, TurnStats, UsageStats};

/// Severity of a log line on the event bus.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogLevel {
    Error,
    Warn,
    Info,
    Debug,
}

impl LogLevel {
    /// Converts a logging severity, excluding trace messages from the event bus.
    pub fn from_log(level: log::Level) -> Option<Self> {
        match level {
            log::Level::Error => Some(Self::Error),
            log::Level::Warn => Some(Self::Warn),
            log::Level::Info => Some(Self::Info),
            log::Level::Debug => Some(Self::Debug),
            log::Level::Trace => None,
        }
    }
}

impl From<LogLevel> for log::Level {
    fn from(level: LogLevel) -> Self {
        match level {
            LogLevel::Error => Self::Error,
            LogLevel::Warn => Self::Warn,
            LogLevel::Info => Self::Info,
            LogLevel::Debug => Self::Debug,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageRecordKind {
    #[default]
    Request,
    ReportedAggregate,
}

/// Every event kind that flows through the bus.
///
/// Tagged with `"type"` so the wire envelope for the socket forwarder matches
/// the old `DaemonEvent` format exactly.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EventKind {
    // ── From DaemonEvent ──────────────────────────────────────────────
    #[serde(rename = "run_started")]
    RunStarted { definition: String, stage: String },
    #[serde(rename = "run_completed")]
    RunCompleted { exit_code: i32 },
    #[serde(rename = "run_failed")]
    RunFailed {
        exit_code: i32,
        #[serde(skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    #[serde(rename = "run_stopped")]
    RunStopped {},
    #[serde(rename = "run_removed")]
    RunRemoved {},
    #[serde(rename = "token_usage")]
    TokenUsage {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last_prompt_tokens: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last_cached_input_tokens: Option<u64>,
    },
    #[serde(rename = "stage_transition")]
    StageTransition {
        stage: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sub_stage: Option<String>,
    },
    #[serde(rename = "log_line")]
    LogLine { level: LogLevel, line: String },
    #[serde(rename = "bail")]
    Bail { reason: String },

    /// Per-request accounting, not a chat or display event.
    ModelCallUsage { usage: ModelCallUsage },

    /// Provider-reported aggregate accounting, not a chat or stream event.
    ReportedAggregate { usage: ModelCallUsage },

    /// Signals that usage accounting has been committed; not a chat or stream event.
    #[serde(rename = "usage_committed")]
    UsageCommitted {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        revision: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        usage: Option<crate::usage::RunUsage>,
    },

    // ── From InteractiveEvent ─────────────────────────────────────────
    #[serde(rename = "turn_started")]
    TurnStarted { stage_run_id: String },
    #[serde(rename = "turn_complete")]
    TurnComplete {
        turn: usize,
        text: String,
        tool_calls: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        stats: Option<TurnStats>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        totals: Option<UsageStats>,
    },
    #[serde(rename = "done")]
    Done { text: String, summary: String },
    #[serde(rename = "stream_chunk")]
    StreamChunk { text: String },
    #[serde(rename = "reasoning_chunk")]
    ReasoningChunk { text: String },
    #[serde(rename = "tool_output_chunk")]
    ToolOutputChunk {
        id: String,
        name: String,
        call: String,
        text: String,
    },
    #[serde(rename = "tool_result")]
    ToolResult {
        id: String,
        name: String,
        call: String,
        output: String,
    },
    #[serde(rename = "ended")]
    Ended { reason: String },
    #[serde(rename = "stream_reset")]
    StreamReset,

    // ── Stage-stream protocol ─────────────────────────────────────────
    #[serde(rename = "stage_boundary")]
    StageBoundary {
        // Legacy boundaries predate stage-run identities; new producers always supply one.
        #[serde(default)]
        stage_run_id: String,
        stage: String,
        stage_type: String,
        active: bool,
    },

    // ── Exec output (stdout/stderr from exec stages) ───────────────────
    #[serde(rename = "exec_output")]
    ExecOutput {
        is_stderr: bool,
        text: String,
        ts: String,
    },

    // ── Skill loading ─────────────────────────────────────────────────
    /// Emitted by the LoadSkill tool handler when a skill is successfully
    /// activated. The name is the canonical skill identifier.
    #[serde(rename = "skill_loaded")]
    SkillLoaded { name: String },

    // ── Operator messages ─────────────────────────────────────────────
    /// An operator message (correction) was delivered to the execution.
    #[serde(rename = "operator_message")]
    OperatorMessage { text: String },

    // ── Chat error / warning ──────────────────────────────────────────
    #[serde(rename = "error")]
    Error {
        message: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn: Option<String>,
    },
    #[serde(rename = "system_warning")]
    SystemWarning {
        message: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn: Option<String>,
    },
}

impl EventKind {
    pub(crate) fn is_usage(&self) -> bool {
        self.usage_record_parts().is_some()
    }

    pub(crate) fn usage_record_parts(&self) -> Option<(UsageRecordKind, &ModelCallUsage)> {
        match self {
            Self::ModelCallUsage { usage } => Some((UsageRecordKind::Request, usage)),
            Self::ReportedAggregate { usage } => Some((UsageRecordKind::ReportedAggregate, usage)),
            _ => None,
        }
    }

    /// Creates a log-line event with the given severity.
    pub fn log_line(level: LogLevel, line: impl Into<String>) -> Self {
        Self::LogLine {
            level,
            line: line.into(),
        }
    }

    /// Creates an informational log-line event.
    pub fn info(line: impl Into<String>) -> Self {
        Self::log_line(LogLevel::Info, line)
    }

    /// Returns `true` for events that are part of the chat streaming protocol.
    /// OperatorMessage is included so that a listener watching stream events
    /// also receives the delivered-message notification.
    pub fn is_chat_event(&self) -> bool {
        matches!(
            self,
            EventKind::TurnStarted { .. }
                | EventKind::StreamChunk { .. }
                | EventKind::ReasoningChunk { .. }
                | EventKind::ToolOutputChunk { .. }
                | EventKind::ToolResult { .. }
                | EventKind::TurnComplete { .. }
                | EventKind::Done { .. }
                | EventKind::Ended { .. }
                | EventKind::Error { .. }
                | EventKind::SystemWarning { .. }
                | EventKind::OperatorMessage { .. }
        )
    }

    /// Returns `true` for events that should NOT be forwarded on the control socket.
    /// Includes all chat stream events, skill-loaded events and operator messages.
    ///
    /// Exec output events are intentionally excluded so the TUI receives them
    /// via the control socket for stage-specific transcript routing.
    ///
    /// When adding a variant here, also update `run_display_kind` in
    /// `gremlins::executor::supervisor::attachment` and the supervisor watch framing tests.
    pub fn is_stream_event(&self) -> bool {
        matches!(
            self,
            EventKind::StreamChunk { .. }
                | EventKind::ReasoningChunk { .. }
                | EventKind::ToolOutputChunk { .. }
                | EventKind::ToolResult { .. }
                | EventKind::TurnComplete { .. }
                | EventKind::Done { .. }
                | EventKind::StreamReset
                | EventKind::Ended { .. }
                | EventKind::SkillLoaded { .. }
                | EventKind::Error { .. }
                | EventKind::SystemWarning { .. }
                | EventKind::OperatorMessage { .. }
        )
    }
}

#[cfg(test)]
mod tests {
    use super::{EventKind, LogLevel};
    use crate::events::ModelCallUsage;

    #[test]
    fn legacy_token_usage_ignores_running_totals() {
        let event: EventKind = serde_json::from_str(
            r#"{"type":"token_usage","prompt_tokens":42,"turns":1,"last_prompt_tokens":7}"#,
        )
        .unwrap();
        assert!(matches!(
            event,
            EventKind::TokenUsage {
                last_prompt_tokens: Some(7),
                last_cached_input_tokens: None
            }
        ));
        assert_eq!(
            serde_json::to_value(event).unwrap(),
            serde_json::json!({
                "type": "token_usage", "last_prompt_tokens": 7
            })
        );
    }

    #[test]
    fn legacy_done_ignores_usage() {
        let event: EventKind =
            serde_json::from_str(r#"{"type":"done","text":"t","summary":"s","usage":{"turns":1}}"#)
                .unwrap();
        assert!(
            matches!(&event, EventKind::Done { text, summary } if text == "t" && summary == "s")
        );
        assert_eq!(
            serde_json::to_value(event).unwrap(),
            serde_json::json!({
                "type": "done", "text": "t", "summary": "s"
            })
        );
    }

    #[test]
    fn log_levels_convert_in_both_directions() {
        for (external, internal) in [
            (log::Level::Error, LogLevel::Error),
            (log::Level::Warn, LogLevel::Warn),
            (log::Level::Info, LogLevel::Info),
            (log::Level::Debug, LogLevel::Debug),
        ] {
            assert_eq!(LogLevel::from_log(external), Some(internal));
            let converted: log::Level = internal.into();
            assert_eq!(converted, external);
            assert_eq!(LogLevel::from_log(converted), Some(internal));
        }
        assert_eq!(LogLevel::from_log(log::Level::Trace), None);
    }

    #[test]
    fn log_line_constructor_preserves_levels_and_payloads() {
        for level in [
            LogLevel::Error,
            LogLevel::Warn,
            LogLevel::Info,
            LogLevel::Debug,
        ] {
            for line in ["", "hello", "first\nsecond 🦀"] {
                for event in [
                    EventKind::log_line(level, line),
                    EventKind::log_line(level, line.to_owned()),
                ] {
                    assert!(matches!(
                        &event,
                        EventKind::LogLine { level: actual, line: text }
                            if *actual == level && text == line
                    ));
                }
            }
        }
    }

    #[test]
    fn info_constructor_accepts_borrowed_and_owned_lines() {
        for line in ["", "hello", "first\nsecond 🦀"] {
            for event in [EventKind::info(line), EventKind::info(line.to_owned())] {
                assert!(matches!(
                    &event,
                    EventKind::LogLine { level: LogLevel::Info, line: text } if text == line
                ));
            }
        }
    }

    #[test]
    fn active_producer_events_round_trip_with_stream_classification() {
        // Retries and execution endings still publish these events.
        let fixtures = [
            (serde_json::json!({"type": "stream_reset"}), false),
            (
                serde_json::json!({"type": "ended", "reason": "bailed"}),
                true,
            ),
        ];
        for (wire, chat) in fixtures {
            let event: EventKind = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(serde_json::to_value(&event).unwrap(), wire);
            assert!(event.is_stream_event());
            assert_eq!(event.is_chat_event(), chat);
        }
    }

    #[test]
    fn lifecycle_and_log_line_round_trip_without_payload_id() {
        for wire in [
            serde_json::json!({"type": "run_completed", "exit_code": 0}),
            serde_json::json!({"type": "run_stopped"}),
            serde_json::json!({"type": "log_line", "level": "info", "line": "hello"}),
        ] {
            let event: EventKind = serde_json::from_value(wire.clone()).unwrap();
            let encoded = serde_json::to_value(&event).unwrap();
            assert!(encoded.get("id").is_none());
            assert_eq!(encoded, wire);
            let decoded: EventKind = serde_json::from_value(encoded.clone()).unwrap();
            assert_eq!(serde_json::to_value(decoded).unwrap(), encoded);
        }
    }

    #[test]
    fn log_line_requires_a_known_level() {
        for (name, expected) in [
            ("error", super::LogLevel::Error),
            ("warn", super::LogLevel::Warn),
            ("info", super::LogLevel::Info),
            ("debug", super::LogLevel::Debug),
        ] {
            let wire = serde_json::json!({"type": "log_line", "level": name, "line": "hello"});
            let event: EventKind = serde_json::from_value(wire.clone()).unwrap();
            assert!(matches!(&event, EventKind::LogLine { level, .. } if *level == expected));
            assert_eq!(serde_json::to_value(event).unwrap(), wire);
        }
        for wire in [
            serde_json::json!({"type": "log_line", "line": "hello"}),
            serde_json::json!({"type": "log_line", "level": "trace", "line": "hello"}),
            serde_json::json!({"type": "log_line", "level": null, "line": "hello"}),
        ] {
            assert!(serde_json::from_value::<EventKind>(wire).is_err());
        }
    }

    #[test]
    fn obsolete_ready_frame_is_rejected() {
        assert!(serde_json::from_value::<EventKind>(
            serde_json::json!({"type": "ready", "turn": 3})
        )
        .is_err());
    }

    #[test]
    fn usage_committed_round_trips_without_payload_and_is_not_chat_or_stream() {
        let event = EventKind::UsageCommitted {
            revision: None,
            usage: None,
        };
        let expected = serde_json::json!({"type": "usage_committed"});
        assert_eq!(serde_json::to_value(&event).unwrap(), expected);
        let decoded: EventKind = serde_json::from_value(expected.clone()).unwrap();
        assert!(matches!(
            decoded,
            EventKind::UsageCommitted {
                revision: None,
                usage: None
            }
        ));
        assert!(!decoded.is_chat_event());
        assert!(!decoded.is_stream_event());
        assert_eq!(serde_json::to_value(decoded).unwrap(), expected);
    }

    #[test]
    fn model_call_usage_round_trips_nested_accounting_payload() {
        let payload = serde_json::json!({
            "request_id": "request-1",
            "provider": "provider",
            "model": "model",
            "agent_id": "agent-1",
            "reported": true,
            "completed": true,
            "raw": {"input_tokens": 12, "output_tokens": 0, "details": {"cached": 3}},
            "usage": {
                "prompt_tokens": 12,
                "completion_tokens": 0,
                "cached_input_tokens": 3,
                "cache_creation_input_tokens": 0,
                "reasoning_tokens": 0,
                "turns": 1
            }
        });
        let usage: ModelCallUsage = serde_json::from_value(payload.clone()).unwrap();
        assert_eq!(serde_json::to_value(&usage).unwrap(), payload);
        let event = EventKind::ModelCallUsage { usage };
        let expected = serde_json::json!({"type": "model_call_usage", "usage": payload});
        assert_eq!(serde_json::to_value(&event).unwrap(), expected);
        let decoded: EventKind = serde_json::from_value(expected.clone()).unwrap();
        assert_eq!(serde_json::to_value(decoded).unwrap(), expected);
        assert!(!event.is_chat_event());
        assert!(!event.is_stream_event());
    }

    #[test]
    fn reported_aggregate_round_trips_and_is_not_chat_or_stream() {
        let payload = serde_json::json!({
            "request_id": "aggregate-1",
            "request_kind": "workflow",
            "provider": "provider",
            "model": "model",
            "agent_id": "agent-1",
            "reported": true,
            "completed": true,
            "raw": {"input_tokens": 12, "details": {"cached": 3}},
            "usage": {
                "prompt_tokens": 12,
                "completion_tokens": 0,
                "cached_input_tokens": 3,
                "turns": 0
            }
        });
        let usage: ModelCallUsage = serde_json::from_value(payload.clone()).unwrap();
        let event = EventKind::ReportedAggregate { usage };
        let expected = serde_json::json!({"type": "reported_aggregate", "usage": payload});
        assert_eq!(serde_json::to_value(&event).unwrap(), expected);
        let decoded: EventKind = serde_json::from_value(expected.clone()).unwrap();
        assert!(matches!(&decoded, EventKind::ReportedAggregate { .. }));
        assert!(!decoded.is_chat_event());
        assert!(!decoded.is_stream_event());
        assert_eq!(serde_json::to_value(decoded).unwrap(), expected);
    }

    #[test]
    fn model_call_usage_preserves_missing_usage_and_incomplete_request() {
        let json = serde_json::json!({
            "type": "model_call_usage",
            "usage": {
                "request_id": "request-2",
                "provider": "provider",
                "model": "model",
                "agent_id": "agent-2",
                "reported": false,
                "completed": false,
                "raw": null,
                "usage": {"turns": 0}
            }
        });
        let event: EventKind = serde_json::from_value(json.clone()).unwrap();
        let EventKind::ModelCallUsage { usage } = &event else {
            panic!("expected model call usage");
        };
        assert!(!usage.reported);
        assert!(!usage.completed);
        assert!(usage.raw.is_null());
        assert_eq!(usage.usage.prompt_tokens, None);
        assert_eq!(usage.usage.completion_tokens, None);
        assert_eq!(usage.usage.cached_input_tokens, None);
        assert_eq!(usage.usage.cache_creation_input_tokens, None);
        assert_eq!(usage.usage.reasoning_tokens, None);
        assert_eq!(serde_json::to_value(event).unwrap(), json);
    }

    #[test]
    fn stage_boundary_preserves_invocation_payload() {
        let legacy = serde_json::json!({
            "type": "stage_boundary",
            "stage": "agent",
            "stage_type": "agent",
            "active": true
        });
        let event: EventKind = serde_json::from_value(legacy.clone()).unwrap();
        assert!(
            matches!(event, EventKind::StageBoundary { stage_run_id, .. } if stage_run_id.is_empty())
        );

        let mut current = legacy;
        current["stage_run_id"] = "stage-run-id".into();
        let event: EventKind = serde_json::from_value(current.clone()).unwrap();
        assert_eq!(serde_json::to_value(event).unwrap(), current);
    }
}
