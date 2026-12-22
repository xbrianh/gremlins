use rig_core::completion::message::ToolCall;
use rig_core::completion::Message;

pub(super) fn done_answer(call: &ToolCall) -> Option<&str> {
    if call.function.name.as_str() != "Done" {
        return None;
    }
    call.function
        .arguments
        .get("answer")
        .and_then(|value| value.as_str())
        .filter(|answer| !answer.trim().is_empty())
}

/// Build the merged Done action-ledger + tool_result user message.
pub(crate) fn done_user_message(
    ledger: &str,
    call_id: rig_core::completion::message::CallId,
    tool_name: rig_core::completion::message::ToolName,
    result_text: &str,
) -> Message {
    use rig_core::completion::message::{Text, ToolResult, ToolResultContent, UserContent};
    Message::User {
        content: vec![
            UserContent::ToolResult(ToolResult {
                call: call_id,
                name: tool_name,
                content: vec![ToolResultContent::Text(Text::new(result_text))],
                is_error: false,
            }),
            UserContent::Text(Text::new(ledger)),
        ],
    }
}
