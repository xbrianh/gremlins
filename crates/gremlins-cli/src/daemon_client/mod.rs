pub(crate) mod chat;
mod native_input;
mod pending;
mod stream;
mod transport;
mod types;
mod watch;
pub(crate) use types::{ChatEvent, ChatRoute, Execution};
#[cfg(test)]
mod chat_integration_tests;

use gremlins_magic_bus::EventKind;
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
};
use tokio::sync::{mpsc, Mutex, RwLock};
use transport::{BoxFuture, ReplyEnvelope, SessionTransport, SocketConnection, TransportState};

const EVENT_CAPACITY: usize = 256;
#[derive(Debug)]
pub(crate) enum SessionEvent {
    Bus(EventKind),
    Chat(ChatEvent),
    Raw(Value),
    Subscription {
        id: u64,
        frame: Value,
    },
    SubscriptionCompleted {
        id: u64,
    },
    SubscriptionOpened {
        id: u64,
        tag: Value,
        result: Result<(), String>,
    },
    Request {
        tag: Value,
        result: Result<Value, String>,
    },
}
pub(crate) enum SessionRequest {
    Version,
    CliList,
    CliStatus {
        id: String,
    },
    CliInfo {
        id: String,
    },
    CliRemove {
        id: String,
        purge: bool,
    },
    Snapshot {
        id: String,
    },
    ResumeWithOptions {
        id: String,
        stage: Option<String>,
        model: Option<String>,
    },
    ArtifactExists {
        id: String,
        uris: Vec<String>,
        scope: Option<String>,
    },
    ArtifactPut {
        id: String,
        uri: String,
        content: String,
    },
    LaunchWithOptions {
        definition: String,
        args: Vec<String>,
        project_root: String,
        ephemeral: bool,
        model: Option<String>,
    },
    Model,
    SetModel {
        model: String,
    },
    CancelChat {
        turn: Option<String>,
        mode: String,
    },
    List,
    Definition {
        id: String,
    },
    Stop {
        id: String,
    },
    Resume {
        id: String,
    },
    Compact,
    ClearModel,
    Status {
        id: String,
    },
    Info {
        id: String,
    },
    Remove {
        id: String,
        purge: bool,
    },
    Artifact {
        id: String,
        uri: Option<String>,
        json_path: Option<String>,
    },
    Config,
    Launch {
        definition: String,
        args: Vec<String>,
    },
    Clear,
    Input {
        execution: Execution,
        command: Value,
    },
    Chat {
        request: Pin<Box<dyn Future<Output = Value> + Send>>,
    },
}
struct SocketTransport {
    control: SocketConnection,
    socket: SocketConnection,
    id: String,
    inputs: Mutex<HashMap<Execution, native_input::InputConnection>>,
}
impl SessionTransport for SocketTransport {
    fn state(&self) -> BoxFuture<'_, TransportState> {
        Box::pin(async {
            TransportState {
                session_id: self.id.clone(),
                retired: false,
            }
        })
    }
    fn send(&self, request: Value, _epoch: u64) -> BoxFuture<'_, Result<ReplyEnvelope, String>> {
        Box::pin(async move {
            let mut value = self.socket.request(request).await?;
            let order = value
                .as_object_mut()
                .and_then(|v| v.remove("__client_reply_order"))
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            Ok(ReplyEnvelope { value, order })
        })
    }
    fn request(&self, control: bool, request: Value) -> BoxFuture<'_, Result<Value, String>> {
        Box::pin(async move {
            if control {
                self.control.request(request).await
            } else {
                self.socket.request(request).await
            }
        })
    }
    fn open_subscription(
        &self,
        session: String,
        request: Value,
    ) -> BoxFuture<'_, Result<stream::Opened, String>> {
        Box::pin(watch::open(session, request))
    }
    fn enqueue_input(
        self: Arc<Self>,
        execution: Execution,
        command: Value,
    ) -> BoxFuture<'static, Result<BoxFuture<'static, Result<Value, String>>, String>> {
        Box::pin(async move { self.enqueue_command(execution, command).await })
    }
    fn release_input(&self, execution: Execution) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let mut inputs = self.inputs.lock().await;
            if let Some(connection) = inputs.remove(&execution) {
                connection.release().await;
            }
        })
    }
    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {
            for (_, connection) in self.inputs.lock().await.drain() {
                connection.close().await;
            }
            self.socket.close().await;
            self.control.close().await;
        })
    }
}
impl SocketTransport {
    async fn enqueue_command(
        &self,
        execution: Execution,
        command: Value,
    ) -> Result<BoxFuture<'static, Result<Value, String>>, String> {
        let mut inputs = self.inputs.lock().await;
        if inputs
            .get(&execution)
            .is_some_and(|connection| connection.is_failed())
        {
            inputs.remove(&execution);
        }
        if !inputs.contains_key(&execution) {
            let connection = native_input::InputConnection::bind(&self.id, &execution).await?;
            inputs.insert(execution.clone(), connection);
        }
        let receipt = inputs[&execution].enqueue(command)?;
        Ok(Box::pin(async move {
            receipt
                .await
                .map_err(|_| "input connection closed".to_owned())?
        }))
    }
}
struct Subscription {
    cancel: tokio::sync::watch::Sender<bool>,
    forward: tokio::task::JoinHandle<()>,
}
impl Drop for Subscription {
    fn drop(&mut self) {
        self.forward.abort();
    }
}
/// Owns policy and lifecycle; every daemon operation crosses the same transport seam.
pub(crate) struct DaemonSession {
    transport: Arc<dyn SessionTransport>,
    chat: chat::ChatWatch,
    events: Option<mpsc::Receiver<SessionEvent>>,
    sender: mpsc::Sender<SessionEvent>,
    epoch: AtomicU64,
    closed: AtomicBool,
    retired: AtomicBool,
    lifecycle: Mutex<()>,
    chat_send: RwLock<()>,
    input_tail: std::sync::Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    subscriptions: std::sync::Mutex<HashMap<u64, Subscription>>,
    next_subscription: AtomicU64,
}
impl DaemonSession {
    pub(crate) async fn connect(ensure: bool) -> Result<Self, String> {
        let (sender, events) = mpsc::channel(EVENT_CAPACITY);
        let (control, id, run) = SocketConnection::connect_control(sender.clone(), ensure).await?;
        let socket = SocketConnection::connect_session(id.clone(), sender.clone()).await?;
        Ok(Self::build(
            Arc::new(SocketTransport {
                control,
                socket,
                id,
                inputs: Mutex::new(HashMap::new()),
            }),
            run,
            sender,
            events,
        ))
    }
    #[cfg(test)]
    fn from_transport(transport: Arc<dyn SessionTransport>, run: String) -> Self {
        let (sender, events) = mpsc::channel(EVENT_CAPACITY);
        Self::build(transport, run, sender, events)
    }
    fn build(
        transport: Arc<dyn SessionTransport>,
        run: String,
        sender: mpsc::Sender<SessionEvent>,
        events: mpsc::Receiver<SessionEvent>,
    ) -> Self {
        Self {
            chat: chat::ChatWatch::new(transport.clone(), run, sender.clone()),
            transport,
            events: Some(events),
            sender,
            epoch: AtomicU64::new(0),
            closed: AtomicBool::new(false),
            retired: AtomicBool::new(false),
            lifecycle: Mutex::new(()),
            chat_send: RwLock::new(()),
            input_tail: Default::default(),
            subscriptions: std::sync::Mutex::new(HashMap::new()),
            next_subscription: AtomicU64::new(1),
        }
    }
    pub(crate) fn take_events(&mut self) -> mpsc::Receiver<SessionEvent> {
        self.events.take().expect("session events already taken")
    }
    pub(crate) async fn chat_run_id(&self) -> String {
        self.chat.run_id().await
    }
    pub(crate) fn reserve_chat_turn(&self) -> String {
        format!(
            "chat-{}",
            self.next_subscription.fetch_add(1, Ordering::Relaxed)
        )
    }
    pub(crate) fn submit_chat_request(
        self: &Arc<Self>,
        request: impl Future<Output = Value> + Send + 'static,
    ) -> impl Future<Output = Result<Value, String>> + Send + 'static {
        let epoch = self.epoch.load(Ordering::SeqCst);
        let session = self.clone();
        async move {
            let mut request = request.await;
            if session.closed.load(Ordering::SeqCst)
                || session.retired.load(Ordering::SeqCst)
                || session.epoch.load(Ordering::SeqCst) != epoch
            {
                return Err("session epoch is stale".into());
            }
            request["op"] = json!("chat");
            if request["turn"].as_str().is_none() {
                request["turn"] = json!(session.reserve_chat_turn());
            }
            let identity = session.transport.state().await;
            if identity.retired {
                return Err(chat::RETIRED.into());
            }
            if let Err(error) = session.chat.ensure(epoch, &identity.session_id).await {
                if error == chat::RETIRED {
                    return Err(error);
                }
            }
            let turn = request["turn"].as_str().map(str::to_owned);
            let send_guard = session.chat_send.read().await;
            if session.epoch.load(Ordering::SeqCst) != epoch
                || session.retired.load(Ordering::SeqCst)
            {
                return Err(chat::RETIRED.into());
            }
            let mut response = session.transport.send(request, epoch).await?;
            drop(send_guard);
            if session.epoch.load(Ordering::SeqCst) != epoch
                || session.retired.load(Ordering::SeqCst)
                || session.closed.load(Ordering::SeqCst)
            {
                return Err(chat::RETIRED.into());
            }
            if response.value["type"] != "error" {
                session
                    .chat
                    .confirmed_ordered(
                        epoch,
                        &identity.session_id,
                        &response.value,
                        turn,
                        response.order,
                    )
                    .await?;
            }
            if let Some(object) = response.value.as_object_mut() {
                object.remove("__client_reply_order");
            }
            Ok(response.value)
        }
    }
    // Reserve in UI call order, not task poll order. Only binding changes and
    // command enqueue are serialized; final receipts remain independent.
    fn queue_input_op(self: &Arc<Self>, op: impl Future<Output = ()> + Send + 'static) {
        let (done, next) = tokio::sync::oneshot::channel();
        let previous = self.input_tail.lock().unwrap().replace(next);
        tokio::spawn(async move {
            if let Some(previous) = previous {
                let _ = previous.await;
            }
            op.await;
            let _ = done.send(());
        });
    }

    pub(crate) fn release_input(self: &Arc<Self>, execution: Execution) {
        let session = self.clone();
        self.queue_input_op(async move { session.transport.release_input(execution).await });
    }
    pub(crate) fn request_async(self: &Arc<Self>, tag: Value, operation: SessionRequest) {
        let session = self.clone();
        // Chat captures its epoch synchronously, before task scheduling or attachment IO.
        let events = self.sender.clone();
        let operation = match operation {
            SessionRequest::Input { execution, command } => {
                self.queue_input_op(async move {
                    let receipt = session.enqueue_input(execution, command).await;
                    tokio::spawn(async move {
                        let result = match receipt {
                            Ok(receipt) => receipt.await,
                            Err(error) => Err(error),
                        };
                        let _ = events.send(SessionEvent::Request { tag, result }).await;
                    });
                });
                return;
            }
            SessionRequest::Chat { request } => {
                let chat = self.submit_chat_request(request);
                tokio::spawn(async move {
                    let result = chat.await.and_then(|response| {
                        check(&response)?;
                        Ok(response)
                    });
                    let success = result.is_ok();
                    let mut model_tag = tag.clone();
                    model_tag["kind"] = json!("model");
                    let _ = events.send(SessionEvent::Request { tag, result }).await;
                    if success {
                        let result = session.execute(SessionRequest::Model).await;
                        let _ = events
                            .send(SessionEvent::Request {
                                tag: model_tag,
                                result,
                            })
                            .await;
                    }
                });
                return;
            }
            operation => operation,
        };
        tokio::spawn(async move {
            let result = session.execute(operation).await;
            let _ = events.send(SessionEvent::Request { tag, result }).await;
        });
    }
    pub(crate) async fn execute(&self, operation: SessionRequest) -> Result<Value, String> {
        if self.closed.load(Ordering::SeqCst) {
            return Err("session closed".into());
        }
        let (control, request) = match operation {
            // CLI probes distinguish daemon error replies from connection failures.
            SessionRequest::CliList => {
                return self.transport.request(true, json!({"op":"ls"})).await
            }
            SessionRequest::CliStatus { id } => {
                return self
                    .transport
                    .request(true, json!({"op":"status","id":id}))
                    .await
            }
            SessionRequest::CliInfo { id } => {
                return self
                    .transport
                    .request(true, json!({"op":"info","id":id}))
                    .await
            }
            SessionRequest::CliRemove { id, purge } => {
                return self
                    .transport
                    .request(true, json!({"op":"rm","id":id,"purge":purge}))
                    .await
            }
            SessionRequest::Version => {
                return self.transport.request(true, json!({"op":"version"})).await
            }
            SessionRequest::Snapshot { id } => (true, json!({"op":"snapshot","id":id})),
            SessionRequest::ResumeWithOptions { id, stage, model } => {
                let mut request = json!({"op":"resume","id":id});
                if let Some(stage) = stage {
                    request["stage"] = json!(stage);
                }
                if let Some(model) = model {
                    request["model"] = json!(model);
                }
                (true, request)
            }
            SessionRequest::ArtifactExists { id, uris, scope } => {
                let mut request = json!({"op":"artifact","id":id,"exists":uris});
                if let Some(scope) = scope {
                    request["scope"] = json!(scope);
                }
                (true, request)
            }
            SessionRequest::ArtifactPut { id, uri, content } => (
                true,
                json!({"op":"artifact","id":id,"artifact":uri,"put":content}),
            ),
            SessionRequest::LaunchWithOptions {
                definition,
                args,
                project_root,
                ephemeral,
                model,
            } => (
                true,
                json!({"op":"launch","definition":definition,"args":args,"project_root":project_root,"ephemeral":ephemeral,"model":model}),
            ),
            SessionRequest::ClearModel => (true, json!({"op":"model","clear":true})),
            SessionRequest::Status { id } => (true, json!({"op":"status","id":id})),
            SessionRequest::Info { id } => (true, json!({"op":"info","id":id})),
            SessionRequest::Remove { id, purge } => {
                (true, json!({"op":"rm","id":id,"purge":purge}))
            }
            SessionRequest::Artifact { id, uri, json_path } => {
                let mut request = json!({"op":"artifact","id":id});
                if let Some(uri) = uri {
                    request["artifact"] = json!(uri);
                } else {
                    request["list"] = json!(true);
                }
                if let Some(path) = json_path {
                    request["json_path"] = json!(path);
                }
                (true, request)
            }
            SessionRequest::Config => (true, json!({"op":"config"})),
            SessionRequest::Launch { definition, args } => (
                true,
                json!({"op":"launch","definition":definition,"args":args}),
            ),
            SessionRequest::Model => (false, json!({"op":"chat_model"})),
            SessionRequest::SetModel { model } => (true, json!({"op":"model","model":model})),
            SessionRequest::CancelChat { turn, mode } => {
                (false, json!({"op":"cancel_chat","turn":turn,"mode":mode}))
            }
            SessionRequest::List => (true, json!({"op":"ls"})),
            SessionRequest::Definition { id } => (true, json!({"op":"definition","id":id})),
            SessionRequest::Stop { id } => (true, json!({"op":"stop","id":id})),
            SessionRequest::Resume { id } => (true, json!({"op":"resume","id":id})),
            SessionRequest::Compact => (false, json!({"op":"compact"})),
            SessionRequest::Clear => {
                self.clear().await?;
                return Ok(json!({"chat_run_id":self.chat_run_id().await}));
            }
            SessionRequest::Input { execution, command } => {
                return self.input(execution, command).await
            }
            SessionRequest::Chat { .. } => unreachable!(),
        };
        let response = self.transport.request(control, request).await?;
        check(&response)?;
        Ok(response)
    }
    pub(crate) async fn clear(&self) -> Result<(), String> {
        // Intentionally serialize replacement and close, including the handshake:
        // a failed replacement stays retired, but a later clear may retry.
        let _lifecycle = self.lifecycle.lock().await;
        if self.closed.load(Ordering::SeqCst) {
            return Err("session closed".into());
        }
        self.retired.store(true, Ordering::SeqCst);
        let epoch = self.epoch.fetch_add(1, Ordering::SeqCst) + 1;
        self.chat.retire().await;
        // A transport send may still be awaiting its wire write. Finish it before
        // replacing the chat; no retired request can cross the replacement.
        let _send = self.chat_send.write().await;
        let response = self
            .transport
            .request(false, json!({"op":"replace_chat"}))
            .await?;
        check(&response)?;
        let run = response["chat_run_id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or("replace_chat missing chat_run_id")?
            .to_owned();
        self.chat.reset(epoch, run).await;
        self.retired.store(false, Ordering::SeqCst);
        Ok(())
    }
    /// Returns only after the command is enqueued, not after its receipt arrives.
    pub(crate) async fn enqueue_input(
        &self,
        execution: Execution,
        command: Value,
    ) -> Result<Pin<Box<dyn Future<Output = Result<Value, String>> + Send>>, String> {
        if self.closed.load(Ordering::SeqCst) {
            return Err("session closed".into());
        }
        self.transport
            .clone()
            .enqueue_input(execution, command)
            .await
    }
    pub(crate) async fn input(
        &self,
        execution: Execution,
        command: Value,
    ) -> Result<Value, String> {
        if self.closed.load(Ordering::SeqCst) {
            return Err("session closed".into());
        }
        self.enqueue_input(execution, command).await?.await
    }
    pub(crate) async fn open_watch(
        &self,
        id: String,
        stage: Option<String>,
        stage_run_id: Option<String>,
    ) -> Result<u64, String> {
        self.subscribe(stream::watch_request(id, stage, stage_run_id)?)
            .await
    }
    pub(crate) async fn open_log(&self, id: String, stream: String) -> Result<u64, String> {
        self.subscribe(json!({"op":"log","id":id,"stream":stream,"follow":true,"replay":true}))
            .await
    }
    pub(crate) fn open_watch_async(
        &self,
        tag: Value,
        id: String,
        stage: Option<String>,
        stage_run_id: Option<String>,
    ) -> u64 {
        self.start_subscription(Some(tag), stream::watch_request(id, stage, stage_run_id))
            .0
    }
    pub(crate) fn open_log_async(&self, tag: Value, id: String, stream: String) -> u64 {
        self.start_subscription(
            Some(tag),
            Ok(json!({"op":"log","id":id,"stream":stream,"follow":true,"replay":true})),
        )
        .0
    }
    async fn subscribe(&self, request: Value) -> Result<u64, String> {
        let (id, ready) = self.start_subscription(None, Ok(request));
        ready
            .await
            .map_err(|_| "subscription cancelled".to_owned())??;
        Ok(id)
    }
    // Register cancellation synchronously, before scheduling any handshake. No
    // lifecycle guard is held across network IO, so close can interrupt opens.
    fn start_subscription(
        &self,
        tag: Option<Value>,
        request: Result<Value, String>,
    ) -> (u64, tokio::sync::oneshot::Receiver<Result<(), String>>) {
        let id = self.next_subscription.fetch_add(1, Ordering::Relaxed);
        let (ready, receiver) = tokio::sync::oneshot::channel();
        let (cancel, mut cancelled) = tokio::sync::watch::channel(false);
        let transport = self.transport.clone();
        let events = self.sender.clone();
        let mut subscriptions = self.subscriptions.lock().unwrap();
        let closed = self.closed.load(Ordering::SeqCst);
        let forward = tokio::spawn(async move {
            let operation = async {
                let opened = async {
                    if closed {
                        return Err("session closed".to_owned());
                    }
                    let request = request?;
                    let session = transport.state().await.session_id;
                    let initial = transport
                        .open_subscription(session.clone(), request.clone())
                        .await?;
                    let identity = request["id"].as_str().unwrap_or_default().to_owned();
                    let terminal_request = request.clone();
                    let (stream, rx) = stream::spawn_with_terminal(
                        identity,
                        initial,
                        move || {
                            let transport = transport.clone();
                            let session = session.clone();
                            let request = request.clone();
                            async move { transport.open_subscription(session, request).await }
                        },
                        move |frame| stream::subscription_terminal(&terminal_request, frame),
                    );
                    Ok((stream, rx))
                }
                .await;
                let result = opened.as_ref().map(|_| ()).map_err(Clone::clone);
                // Stream ownership is already guarded while event delivery waits.
                // Opened must reach the consumer before any subscription frame.
                if let Some(tag) = tag {
                    let _ = events
                        .send(SessionEvent::SubscriptionOpened {
                            id,
                            tag,
                            result: result.clone(),
                        })
                        .await;
                }
                let _ = ready.send(result);
                if let Ok((mut stream, mut rx)) = opened {
                    while let Some(frame) = rx.recv().await {
                        if events
                            .send(SessionEvent::Subscription { id, frame })
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    let _ = events
                        .send(SessionEvent::SubscriptionCompleted { id })
                        .await;
                    stream.cancel().await;
                }
            };
            tokio::select! {
                biased;
                _ = cancelled.changed() => {},
                _ = operation => {},
            }
        });
        subscriptions.insert(id, Subscription { cancel, forward });
        (id, receiver)
    }
    pub(crate) async fn close_subscription(&self, id: u64) {
        let subscription = self.subscriptions.lock().unwrap().remove(&id);
        if let Some(mut subscription) = subscription {
            let _ = subscription.cancel.send(true);
            let _ = (&mut subscription.forward).await;
        }
    }
    pub(crate) async fn close(&self) {
        let _lifecycle = self.lifecycle.lock().await;
        if self.closed.swap(true, Ordering::SeqCst) {
            return;
        }
        self.retired.store(true, Ordering::SeqCst);
        self.epoch.fetch_add(1, Ordering::SeqCst);
        self.chat.close().await;
        let subscriptions: Vec<_> = self
            .subscriptions
            .lock()
            .unwrap()
            .drain()
            .map(|(_, sub)| sub)
            .collect();
        for subscription in &subscriptions {
            let _ = subscription.cancel.send(true);
        }
        for mut subscription in subscriptions {
            let _ = (&mut subscription.forward).await;
        }
        self.transport.close().await;
    }
}
fn check(response: &Value) -> Result<(), String> {
    if response["type"] == "error" {
        Err(response["message"]
            .as_str()
            .unwrap_or("daemon request failed")
            .to_owned())
    } else {
        Ok(())
    }
}
