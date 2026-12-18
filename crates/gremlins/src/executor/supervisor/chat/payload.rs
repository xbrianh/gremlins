//! Leaf module shared by the chat request handler and the turn loop:
//! usage accounting and the chat JSON-line envelope.
//!
//! Keeping these in a leaf module lets [`super::turn`] import downward instead
//! of reaching back into its parent, so `chat → turn` stays a one-way edge.
//!
//! [`PromptMsg`] is re-exported from [`super::super::prompt_msg`] so the
//! chat module and [`super::super::chat_handle`] share a neutral prompt type
//! without creating a dependency cycle.

pub(crate) use super::super::prompt_msg::PromptMsg;
