use rig_core::completion::message::{
    AssistantContent, AssistantMessage, Origin, Reasoning, ToolCall,
};
use rig_core::completion::Message;
use rig_core::streaming::{Item, StreamEvent};

/// Truncate a string to at most `n` characters, collapsing line breaks and
/// appending an ellipsis when it is cut. Shared by log rendering and TUI
/// tool-call titles.
pub(crate) fn trunc(s: &str, n: usize) -> String {
    let s = s.replace('\n', " ");
    if s.chars().count() > n {
        format!("{}...", s.chars().take(n).collect::<String>())
    } else {
        s
    }
}

pub(crate) fn apply_chunk(
    chunk: Item<StreamEvent>,
    text: &mut String,
    reasoning: &mut String,
    reasoning_items: &mut Vec<Reasoning>,
    tool_calls: &mut Vec<ToolCall>,
) {
    match chunk {
        Item::Event(StreamEvent::End { content, .. }) => match content {
            AssistantContent::Text(t) => text.push_str(&t.text),
            AssistantContent::ToolCall(tc) => tool_calls.push(tc),
            AssistantContent::Reasoning(r) => reasoning_items.push(r),
            _ => {}
        },
        Item::Event(StreamEvent::Reasoning { text: r, .. }) => reasoning.push_str(&r),
        _ => {}
    }
}

/// Format a tool call for human display — name plus the key argument.
pub(crate) fn format_tool_call(tc: &ToolCall) -> String {
    format_tool_call_parts(&tc.function.name, &tc.function.arguments_value())
}

/// Format a tool call from its already-parsed name and arguments.
///
/// This is the single formatting routine shared by the FIFO tool-event path
/// and the live-output forwarder so both always render the same string.
///
/// Primary details and full, ordered secondary arguments come from the handler
/// registry rather than from a name table here.
pub(crate) fn format_tool_call_parts(name: &str, args: &serde_json::Value) -> String {
    let mut parts: Vec<String> = Vec::new();
    if let Some(detail) = super::tools::title_detail(name, args) {
        parts.push(detail);
    } else if let Some((key, value)) = key_arg(args) {
        parts.push(format!("{key}={:?}", trunc(value, 200)));
    }
    parts.extend(super::tools::secondary_args(name, args));

    if parts.is_empty() {
        name.to_string()
    } else {
        format!("{name}({})", parts.join(", "))
    }
}

pub(crate) fn assistant_tool_message(
    text: &str,
    reasoning_items: &[Reasoning],
    tool_calls: &[ToolCall],
    include_reasoning_items: bool,
    origin: Option<Origin>,
) -> Message {
    let mut contents = Vec::new();
    // Omit structured reasoning items from persistent history unless the
    // backend needs them (Azure Responses `function_call` → `reasoning` id
    // linkage) or the message would otherwise be empty. A reasoning-only turn
    // has no text and no tool calls, so dropping its reasoning items would
    // force the empty-text fallback below and produce a degenerate assistant
    // turn in history.
    if include_reasoning_items || (text.is_empty() && tool_calls.is_empty()) {
        contents.extend(
            reasoning_items
                .iter()
                .cloned()
                .map(AssistantContent::Reasoning),
        );
    }
    if !text.is_empty() {
        contents.push(AssistantContent::text(text.to_string()));
    }
    for tc in tool_calls {
        contents.push(AssistantContent::ToolCall(tc.clone()));
    }
    if contents.is_empty() {
        contents.push(AssistantContent::text(String::new()));
    }
    let mut msg = AssistantMessage::new(contents);
    // Preserve the producing provider/model so rig's `adapt` keeps native
    // provider metadata when the turn is replayed to the same model.
    msg.origin = origin;
    Message::Assistant(msg)
}

pub(crate) fn key_arg(args: &serde_json::Value) -> Option<(&'static str, &str)> {
    let obj = args.as_object()?;
    ["file_path", "command", "pattern", "summary", "url", "kind"]
        .into_iter()
        .find_map(|key| {
            obj.get(key)
                .and_then(|value| value.as_str())
                .filter(|value| !value.is_empty())
                .map(|value| (key, value))
        })
}
