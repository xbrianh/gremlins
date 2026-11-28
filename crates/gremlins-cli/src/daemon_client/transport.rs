//! Raw capabilities used by session chat, independent of the socket client.
use super::{stream::Opened, ChatEvent};
use serde_json::Value;
use std::{future::Future, pin::Pin};
use tokio::sync::mpsc::UnboundedSender;

pub(crate) type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
#[derive(Debug, PartialEq)]
pub(crate) struct ReplyEnvelope {
    pub(crate) value: Value,
    pub(crate) order: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct TransportState {
    pub(crate) generation: u64,
    pub(crate) session_id: String,
    pub(crate) retired: bool,
}

pub(crate) trait ChatTransport: Send + Sync {
    fn state(&self) -> BoxFuture<'_, TransportState>;
    fn send(&self, request: Value, generation: u64)
        -> BoxFuture<'_, Result<ReplyEnvelope, String>>;
    fn open_watch(
        &self,
        session: String,
        run: String,
        replay: bool,
    ) -> BoxFuture<'_, Result<Opened, String>>;
    fn chat_sender(&self) -> UnboundedSender<ChatEvent>;
    fn publish_raw(&self, frame: Value);
}
