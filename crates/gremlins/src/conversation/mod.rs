pub(crate) mod compaction;
pub(crate) mod standard;

#[cfg(test)]
use rig_core::completion::Message;

/// Test-only convenience: build a fresh [`StandardConversation`] and box it
/// so tests don't have to spell out the concrete type at every call site.
#[cfg(test)]
pub(crate) fn new_blank_conversation(
    prompt: &str,
    preserve_reasoning: bool,
    prepopulated_messages: Option<Vec<Message>>,
) -> Box<dyn crate::clients::conversation::Conversation> {
    Box::new(standard::StandardConversation::new(
        prompt,
        preserve_reasoning,
        prepopulated_messages,
        None,
        crate::config::RunLimits::default(),
    ))
}

/// Production blank conversation for callers that must build a
/// [`RunParams`] before a real backend has prepared one. The returned
/// conversation is intentionally inert — callers are expected to overwrite
/// it immediately.
pub(crate) fn new_blank_for_run_params() -> Box<dyn crate::clients::conversation::Conversation> {
    Box::new(standard::StandardConversation::new(
        "",
        false,
        None,
        None,
        crate::config::RunLimits::default(),
    ))
}
