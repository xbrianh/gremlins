//! Classify completed streams and report bounded, content-redacted diagnostics.

use rig_core::completion::message::ToolCall;
use rig_core::completion::{CompletionResponse, FinishReason};

pub(super) struct StreamDiagnostics {
    fields: String,
    reasons: Vec<&'static str>,
}

impl StreamDiagnostics {
    pub(super) fn report(
        &self,
        raw: &serde_json::Value,
        debug_enabled: impl Fn() -> bool,
        debug: impl Fn(&str),
        warn: impl Fn(&str),
    ) {
        debug(&format!("stream: {}", self.fields));
        if !self.reasons.is_empty() {
            warn(&format!(
                "stream anomaly [{}] {}",
                self.reasons.join(","),
                self.fields
            ));
            if debug_enabled() {
                debug(&format!("stream raw: {}", raw_preview(raw)));
            }
        }
    }
}

// Budget each field independently so a long list cannot crowd out later fields.
const VALUE_BYTES: usize = 192;
const LIST_ITEMS: usize = 6;

/// Keep a bounded, single-line prefix, never splitting UTF-8 or an escape.
fn diagnostic_value(value: &str) -> String {
    let mut escaped = String::new();
    for ch in value.chars() {
        let start = escaped.len();
        if ch.is_control() || matches!(ch, '\u{2028}' | '\u{2029}') {
            escaped.extend(ch.escape_default());
        } else {
            escaped.push(ch);
        }
        if escaped.len() > VALUE_BYTES {
            escaped.truncate(start);
            escaped.push_str("...");
            break;
        }
    }
    escaped
}

fn diagnostic_list(mut items: impl Iterator<Item = impl AsRef<str>>) -> String {
    let mut values: Vec<_> = items
        .by_ref()
        .take(LIST_ITEMS)
        .map(|item| diagnostic_value(item.as_ref()))
        .collect();
    if items.next().is_some() {
        values.push("...".into());
    }
    values.join(",")
}

/// A borrowed view: never clone the provider document or traverse redacted content.
/// Only known metadata string fields are retained; unknown strings are private.
struct RedactedRaw<'a> {
    value: &'a serde_json::Value,
    metadata: bool,
}

impl serde::Serialize for RedactedRaw<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::{SerializeMap, SerializeSeq};
        use serde_json::Value;
        match self.value {
            Value::Object(fields) => {
                let mut map = serializer.serialize_map(Some(fields.len()))?;
                for (key, value) in fields {
                    // Redact whole content subtrees, including structured content and tool args.
                    if matches!(
                        key.as_str(),
                        "content"
                            | "text"
                            | "reasoning"
                            | "reasoning_content"
                            | "thinking"
                            | "arguments"
                            | "input"
                            | "output"
                    ) {
                        map.serialize_entry(key, "[redacted]")?;
                    } else {
                        let metadata = matches!(
                            key.as_str(),
                            "id" | "object"
                                | "model"
                                | "role"
                                | "finish_reason"
                                | "type"
                                | "status"
                                | "request_id"
                        );
                        map.serialize_entry(key, &RedactedRaw { value, metadata })?;
                    }
                }
                map.end()
            }
            Value::Array(values) => {
                let mut seq = serializer.serialize_seq(Some(values.len()))?;
                for value in values {
                    seq.serialize_element(&RedactedRaw {
                        value,
                        metadata: false,
                    })?;
                }
                seq.end()
            }
            Value::String(_) if !self.metadata => serializer.serialize_str("[redacted]"),
            value => value.serialize(serializer),
        }
    }
}

struct PreviewWriter {
    text: String,
    remaining: usize,
}

impl std::io::Write for PreviewWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let text = std::str::from_utf8(bytes)
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
        for ch in text.chars() {
            if self.remaining == 0 {
                return Err(std::io::Error::other("preview limit reached"));
            }
            self.text.push(ch);
            self.remaining -= 1;
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn raw_preview(raw: &serde_json::Value) -> String {
    let mut writer = PreviewWriter {
        text: String::new(),
        remaining: 4000,
    };
    // Hitting the limit deliberately stops serialization, not just allocation.
    let _ = serde_json::to_writer(
        &mut writer,
        &RedactedRaw {
            value: raw,
            metadata: false,
        },
    );
    writer.text
}

pub(super) fn stream_diagnostics(
    turn: usize,
    text: &str,
    reasoning: &str,
    tool_calls: &[ToolCall],
    response: &CompletionResponse,
    confirms_saved_answer: bool,
    has_done_answer: bool,
) -> StreamDiagnostics {
    let metadata = EndMetadata {
        choices: response
            .raw
            .get("choices")
            .and_then(serde_json::Value::as_array)
            .map(Vec::len),
        finish: response.finish_reason(),
        unfinished_ids: diagnostic_list(response.unfinished_calls().map(|call| call.id.wire())),
    };
    StreamDiagnostics {
        fields: format_fields(turn, text, reasoning, tool_calls, response, &metadata),
        reasons: collect_reasons(
            text,
            reasoning,
            tool_calls,
            response,
            &metadata,
            confirms_saved_answer,
            has_done_answer,
        ),
    }
}

struct EndMetadata {
    choices: Option<usize>,
    finish: Option<FinishReason>,
    unfinished_ids: String,
}

fn collect_reasons(
    text: &str,
    reasoning: &str,
    tool_calls: &[ToolCall],
    response: &CompletionResponse,
    metadata: &EndMetadata,
    confirms_saved_answer: bool,
    has_done_answer: bool,
) -> Vec<&'static str> {
    let mut reasons = Vec::new();
    if text.is_empty() && reasoning.is_empty() && tool_calls.is_empty() {
        reasons.push("empty");
    }
    if metadata.choices.is_some_and(|n| n > 1) {
        reasons.push("multiple_choices");
    }
    if metadata
        .finish
        .as_ref()
        .is_some_and(|reason| !matches!(reason, FinishReason::Stop | FinishReason::ToolCalls))
    {
        reasons.push("finish_reason");
    }
    if !metadata.unfinished_ids.is_empty() {
        reasons.push("unfinished_calls");
    }
    if response.error.is_some() {
        reasons.push("error");
    }
    if response.aborted.is_some() {
        reasons.push("aborted");
    }
    if !confirms_saved_answer
        && !has_done_answer
        && text.trim().is_empty()
        && tool_calls
            .iter()
            .any(|call| call.function.name.as_str() == "Done")
    {
        reasons.push("done_without_text");
    }
    reasons
}

fn format_fields(
    turn: usize,
    text: &str,
    reasoning: &str,
    tool_calls: &[ToolCall],
    response: &CompletionResponse,
    metadata: &EndMetadata,
) -> String {
    let finish = metadata
        .finish
        .as_ref()
        .map(|reason| match reason {
            FinishReason::Other(value) => format!("Other({})", diagnostic_value(value)),
            reason => format!("{reason:?}"),
        })
        .unwrap_or_else(|| "-".into());
    let choices = metadata
        .choices
        .map(|n| n.to_string())
        .unwrap_or_else(|| "-".into());
    let names = diagnostic_list(tool_calls.iter().map(|call| call.function.name.as_str()));
    let ids = &metadata.unfinished_ids;
    let request_id = diagnostic_value(response.provider_request_id.as_deref().unwrap_or("-"));
    let output_tokens = response
        .usage
        .output_tokens
        .map(|n| n.to_string())
        .unwrap_or_else(|| "-".into());
    format!(
        "turn={turn} finish_reason={finish} choices={choices} text_len={} reasoning_len={} tool_calls=[{names}] unfinished_calls=[{ids}] error={} aborted={} request_id={request_id} output_tokens={output_tokens}",
        text.chars().count(), reasoning.chars().count(), diagnostic_value(response.error.as_deref().unwrap_or("-")), diagnostic_value(response.aborted.as_deref().unwrap_or("-"))
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use rig_core::completion::message::{AssistantContent, Origin, ToolCall, ToolFunction};
    use rig_core::message::ToolName;

    fn response() -> CompletionResponse {
        CompletionResponse::new(
            vec![],
            Default::default(),
            Origin::new("test", "provider", "model"),
            serde_json::json!({}),
        )
    }

    fn call(name: &str) -> ToolCall {
        ToolCall::from_wire(
            "call",
            ToolFunction::new(ToolName::new(name).unwrap(), serde_json::json!({})),
        )
    }

    #[test]
    fn report_checks_debug_after_warning_and_preserves_order() {
        use std::cell::{Cell, RefCell};

        let enabled = Cell::new(false);
        let lines = RefCell::new(Vec::new());
        let response = response();
        let diagnostics = stream_diagnostics(1, "", "", &[], &response, false, false);
        diagnostics.report(
            &response.raw,
            || {
                assert_eq!(lines.borrow().len(), 2);
                enabled.get()
            },
            |msg| lines.borrow_mut().push(msg.to_owned()),
            |msg| {
                lines.borrow_mut().push(msg.to_owned());
                enabled.set(true);
            },
        );
        assert_eq!(
            *lines.borrow(),
            [
                format!("stream: {}", diagnostics.fields),
                format!("stream anomaly [empty] {}", diagnostics.fields),
                "stream raw: {}".to_owned(),
            ]
        );
    }

    #[test]
    fn report_skips_debug_check_without_anomalies() {
        let response = response();
        stream_diagnostics(1, "answer", "", &[], &response, false, false).report(
            &response.raw,
            || panic!("normal turns must not query the debug level"),
            |msg| assert!(msg.starts_with("stream: ")),
            |_| panic!("normal turns must not warn"),
        );
    }

    #[test]
    fn report_omits_raw_preview_when_debug_is_disabled() {
        let response = response();
        stream_diagnostics(1, "", "", &[], &response, false, false).report(
            &response.raw,
            || false,
            |msg| assert!(msg.starts_with("stream: ")),
            |msg| assert!(msg.starts_with("stream anomaly [empty] ")),
        );
    }

    #[test]
    fn raw_preview_redacts_private_content_in_every_choice_and_wire_shape() {
        let raw = serde_json::json!({
            "choices": [
                {"index": 0, "message": {"content": "private answer", "reasoning_content": "private thought"}},
                {"index": 1, "delta": {"content": [{"text": "private second answer"}], "reasoning": "private second thought"}}
            ],
            "content": [{"type": "thinking", "thinking": "private native thought"}],
            "output": [{"content": "private native answer"}],
            "unknown_provider_field": "private extension"
        });
        let preview = raw_preview(&raw);
        assert!(!preview.contains("private"), "{preview}");
        let preview: serde_json::Value = serde_json::from_str(&preview).unwrap();
        assert_eq!(preview["choices"][1]["index"], 1);
        assert_eq!(preview["choices"][0]["message"]["content"], "[redacted]");
        assert_eq!(preview["choices"][1]["delta"]["reasoning"], "[redacted]");
    }

    #[test]
    fn raw_preview_bounds_unicode_output_and_stops_serialization() {
        let raw = serde_json::json!({"id": "界".repeat(10_000)});
        let preview = raw_preview(&raw);
        assert_eq!(preview.chars().count(), 4000);
        assert!(preview.starts_with("{\"id\":\"界"));
        // The writer signals exhaustion instead of silently accepting more data.
        let mut writer = PreviewWriter {
            text: String::new(),
            remaining: 2,
        };
        assert!(serde_json::to_writer(&mut writer, &raw).is_err());
        assert_eq!(writer.text.chars().count(), 2);
    }

    #[test]
    fn provider_diagnostic_values_cannot_inject_log_lines() {
        let mut response = response();
        response.error = Some("failure\nforged\r\t\0\u{1b}".into());
        response.aborted = Some("abort\u{2028}forged\u{2029}".into());
        let diagnostics = stream_diagnostics(1, "answer", "", &[], &response, false, false);
        assert_eq!(diagnostics.reasons, ["error", "aborted"]);
        assert!(!diagnostics.fields.chars().any(char::is_control));
        assert!(diagnostics
            .fields
            .contains(r"error=failure\nforged\r\t\u{0}\u{1b}"));
        assert!(diagnostics
            .fields
            .contains(r"aborted=abort\u{2028}forged\u{2029}"));
        assert_eq!(diagnostic_value("id\nname"), r"id\nname");
    }

    #[test]
    fn oversized_provider_fields_and_lists_leave_both_summaries_bounded() {
        let huge = format!("{}hidden-tail", "界\n".repeat(10_000));
        let name = "Tool".repeat(100);
        let tools: Vec<_> = (0..50)
            .map(|i| ToolCall::from_wire(format!("{i}{huge}"), call(&name).function))
            .collect();
        let mut response = CompletionResponse::new(
            tools
                .iter()
                .cloned()
                .map(AssistantContent::ToolCall)
                .collect(),
            Default::default(),
            Origin::new("test", "provider", "model"),
            serde_json::json!({}),
        )
        .with_unfinished_calls(tools.iter().map(|call| call.id.clone()))
        .with_finish_reason(FinishReason::Other(huge.clone()));
        response.error = Some(huge.clone());
        response.aborted = Some(huge.clone());
        response.provider_request_id = Some(huge);
        let check = |msg: &str| {
            assert!(msg.len() <= 4000);
            assert!(!msg.contains("hidden-tail"));
            assert!(!msg.contains('\n'));
            assert_eq!(msg.matches(",...]").count(), 2);
            assert!(msg.ends_with("... output_tokens=-"));
        };
        stream_diagnostics(1, "answer", "", &tools, &response, false, false).report(
            &response.raw,
            || false,
            check,
            check,
        );
    }

    #[test]
    fn diagnoses_normal_tool_turn() {
        let mut response = response();
        response = response.with_finish_reason(FinishReason::ToolCalls);
        response.raw = serde_json::json!({"choices": [{"index": 0}]});
        let diagnostics = stream_diagnostics(1, "", "", &[call("Read")], &response, false, false);
        assert!(diagnostics.reasons.is_empty());
        assert!(diagnostics.fields.contains("choices=1"));
    }

    #[test]
    fn diagnoses_empty_and_done_turns() {
        assert_eq!(
            stream_diagnostics(1, "", "", &[], &response(), false, false).reasons,
            ["empty"]
        );
        assert_eq!(
            stream_diagnostics(1, "  ", "", &[call("Done")], &response(), false, false).reasons,
            ["done_without_text"]
        );
        assert!(
            stream_diagnostics(1, "answer", "", &[call("Done")], &response(), false, false)
                .reasons
                .is_empty()
        );
    }

    #[test]
    fn diagnoses_provider_end_metadata() {
        let mut response = response();
        response.raw = serde_json::json!({"choices": [{"index": 0}, {"index": 1}]});
        assert_eq!(
            stream_diagnostics(1, "answer", "", &[], &response, false, false).reasons,
            ["multiple_choices"]
        );
        response.raw = serde_json::json!({});
        response = response.with_finish_reason(FinishReason::Length);
        assert_eq!(
            stream_diagnostics(1, "answer", "", &[], &response, false, false).reasons,
            ["finish_reason"]
        );
    }

    #[test]
    fn diagnoses_error_and_aborted_without_logging_content() {
        let mut response = response();
        response.error = Some("provider error".into());
        response.aborted = Some("provider abort".into());
        response.usage.output_tokens = Some(17);
        let diagnostics = stream_diagnostics(3, "秘密", "考え", &[], &response, false, false);
        assert_eq!(diagnostics.reasons, ["error", "aborted"]);
        assert_eq!(diagnostics.fields, "turn=3 finish_reason=- choices=- text_len=2 reasoning_len=2 tool_calls=[] unfinished_calls=[] error=provider error aborted=provider abort request_id=- output_tokens=17");
    }

    #[test]
    fn diagnoses_unfinished_call() {
        let tool = call("Read");
        let response = CompletionResponse::new(
            vec![AssistantContent::ToolCall(tool.clone())],
            Default::default(),
            Origin::new("test", "provider", "model"),
            serde_json::json!({}),
        )
        .with_unfinished_calls([tool.id]);
        let diagnostics = stream_diagnostics(1, "answer", "", &[], &response, false, false);
        assert_eq!(diagnostics.reasons, ["unfinished_calls"]);
        assert!(diagnostics.fields.contains("unfinished_calls=[call]"));
    }
}
