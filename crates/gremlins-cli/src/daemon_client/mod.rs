pub(crate) mod chat;
mod stream;
pub(crate) mod transport;
mod types;
pub(crate) mod watch;
pub(crate) use types::{ChatEvent, Execution};

#[cfg(test)]
mod chat_integration_tests;

use crate::daemon_connection::{self as client, DaemonClient};
use gremlins_magic_bus::EventKind;
use serde_json::Value;
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex};

async fn recreate_chat_session(
    lifecycle: &Mutex<()>,
    chat: &chat::ChatWatch,
    recreate: impl std::future::Future<Output = Result<String, String>>,
) -> Result<(), String> {
    let _guard = lifecycle.lock().await;
    chat.retire().await;
    let run = recreate.await?;
    chat.reset(run).await;
    Ok(())
}

async fn close_chat_session(
    lifecycle: &Mutex<()>,
    chat: &chat::ChatWatch,
    close: impl std::future::Future<Output = ()>,
) {
    let _guard = lifecycle.lock().await;
    chat.close().await;
    close.await;
}

/// Owns default-chat identity, display and session retirement sequencing.
pub(crate) struct DaemonSession {
    client: Arc<DaemonClient>,
    chat: Arc<chat::ChatWatch>,
    event_rx: Option<mpsc::UnboundedReceiver<EventKind>>,
    chat_rx: Option<mpsc::UnboundedReceiver<ChatEvent>>,
    raw_rx: Option<mpsc::UnboundedReceiver<Value>>,
    closed: bool,
    lifecycle: Arc<Mutex<()>>,
}
impl DaemonSession {
    pub(crate) async fn connect() -> Result<Self, String> {
        let (client, events, chat, raw, run) = client::connect().await?;
        Ok(Self::new(client, events, chat, raw, run))
    }
    fn new(
        client: DaemonClient,
        events: mpsc::UnboundedReceiver<EventKind>,
        chat_rx: mpsc::UnboundedReceiver<ChatEvent>,
        raw: mpsc::UnboundedReceiver<Value>,
        run: String,
    ) -> Self {
        let client = Arc::new(client);
        let chat = Arc::new(chat::ChatWatch::new(client.clone(), run));
        Self {
            client,
            chat,
            event_rx: Some(events),
            chat_rx: Some(chat_rx),
            raw_rx: Some(raw),
            closed: false,
            lifecycle: Arc::new(Mutex::new(())),
        }
    }
    #[cfg(test)]
    pub(crate) fn from_client(
        client: DaemonClient,
        events: mpsc::UnboundedReceiver<EventKind>,
        chat: mpsc::UnboundedReceiver<ChatEvent>,
        raw: mpsc::UnboundedReceiver<Value>,
        run: String,
    ) -> Self {
        Self::new(client, events, chat, raw, run)
    }
    /// Raw connection access remains for non-chat operations (inputs, log follows,
    /// and run/stage watches). Default-chat submission and recreation must use
    /// the session-owned operations instead. The migration's no-`client()` gate
    /// applies to chat tests, not this non-chat transport accessor.
    pub(crate) fn client(&self) -> &Arc<DaemonClient> {
        &self.client
    }
    pub(crate) fn chat_handle(&self) -> Arc<chat::ChatWatch> {
        self.chat.clone()
    }
    pub(crate) async fn chat_run_id(&self) -> String {
        self.chat.run_id().await
    }
    pub(crate) fn recreate_session(
        &self,
    ) -> impl std::future::Future<Output = Result<(), String>> + Send + 'static {
        let client = self.client.clone();
        let chat = self.chat.clone();
        let lifecycle = self.lifecycle.clone();
        async move { recreate_chat_session(&lifecycle, &chat, client.recreate_session()).await }
    }
    pub(crate) fn take_event_rx(&mut self) -> mpsc::UnboundedReceiver<EventKind> {
        assert!(
            !self.closed,
            "cannot take event receiver after session close"
        );
        self.event_rx.take().expect("event receiver already taken")
    }
    pub(crate) fn take_chat_rx(&mut self) -> mpsc::UnboundedReceiver<ChatEvent> {
        assert!(
            !self.closed,
            "cannot take chat receiver after session close"
        );
        self.chat_rx.take().expect("chat receiver already taken")
    }
    pub(crate) fn take_raw_rx(&mut self) -> mpsc::UnboundedReceiver<Value> {
        assert!(!self.closed, "cannot take raw receiver after session close");
        self.raw_rx.take().expect("raw receiver already taken")
    }
    pub(crate) async fn close(&mut self) {
        if self.closed {
            return;
        }
        self.event_rx.take();
        self.chat_rx.take();
        self.raw_rx.take();
        close_chat_session(&self.lifecycle, &self.chat, async {
            self.client.release_inputs();
            self.client.shutdown().await;
        })
        .await;
        self.closed = true;
    }
}
