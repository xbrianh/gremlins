use std::{
    path::Path,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

use serde_json::{Map, Value};

use crate::events::{emit_corr_event, CorrId, EventKind};
use crate::{
    definition::{DefinitionError, ExecutorStage, GremlinDefinition},
    executor::gremlin::GremlinView,
    executor::state::{
        contracts::{
            CheckpointAppend, CheckpointRecovery, CheckpointReplacement, CheckpointSnapshot,
            CheckpointVersion, CheckpointWrite, DurableCheckpointReplacement, LockedNamespace,
            MissingArtifact, StateError, StateStore, ACTIVE_INVOCATIONS, FINISHED_MARKER,
        },
        StateData,
    },
    model_uri::ModelURI,
    schemas::bootstrap::Bootstrap,
    test_support::Sandbox,
};
use tokio::sync::{oneshot, watch};

use super::{
    chat::create_chat_gremlin,
    ops::control::handle_stop,
    run_registry::{LaunchOutcome, RunRegistry},
};

#[derive(Debug)]
struct CountingStore {
    inner: Arc<dyn StateStore + Send + Sync>,
    terminal_writes: Arc<AtomicUsize>,
    fault: TerminalFault,
    command_probe: Option<Arc<CommandProbe>>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum TerminalFault {
    #[default]
    None,
    Patch,
    Marker,
}

fn injected_error(operation: &str) -> StateError {
    StateError::Io(std::io::Error::other(format!(
        "injected terminal {operation} failure"
    )))
}

#[derive(Debug, Default)]
struct CommandProbe {
    pid: AtomicUsize,
    closing: tokio::sync::Notify,
    release_close: tokio::sync::Notify,
    closed: AtomicUsize,
    drains: AtomicUsize,
}

impl CommandProbe {
    fn assert_reaped(&self) {
        let pid = self.pid.load(Ordering::SeqCst) as libc::pid_t;
        assert!(pid > 0);
        assert_eq!(unsafe { libc::kill(pid, 0) }, -1, "command still alive");
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::ESRCH)
        );
    }
}

struct GatedCommandWriter {
    inner: Box<dyn crate::executor::state::contracts::StreamWriter>,
    probe: Arc<CommandProbe>,
}

#[async_trait::async_trait]
impl crate::executor::state::contracts::StreamWriter for GatedCommandWriter {
    async fn write(&mut self, bytes: &[u8]) -> Result<(), StateError> {
        self.inner.write(bytes).await
    }
    async fn flush(&mut self) -> Result<(), StateError> {
        self.inner.flush().await
    }
    async fn sync(&mut self) -> Result<(), StateError> {
        self.inner.sync().await
    }
    async fn close(self: Box<Self>) -> Result<(), StateError> {
        self.probe.closing.notify_one();
        self.probe.release_close.notified().await;
        self.inner.close().await?;
        self.probe.closed.store(1, Ordering::SeqCst);
        Ok(())
    }
}

// The state module's private delegation macro, limited to the sync form needed here.
macro_rules! delegate {
    ($field:ident, fn $name:ident(&self $(, $arg:ident: $aty:ty)*) $(-> $ret:ty)?) => {
        fn $name(&self $(, $arg: $aty)*) $(-> $ret)? {
            self.$field.$name($($arg),*)
        }
    };
}

#[async_trait::async_trait]
impl StateStore for CountingStore {
    async fn append_stream(
        &self,
        name: &str,
    ) -> Result<Box<dyn crate::executor::state::contracts::StreamWriter>, StateError> {
        let writer = self.inner.append_stream(name).await?;
        if name.starts_with("command_logs/") {
            if let Some(probe) = &self.command_probe {
                return Ok(Box::new(GatedCommandWriter {
                    inner: writer,
                    probe: probe.clone(),
                }));
            }
        }
        Ok(writer)
    }
    fn read_stream(
        &self,
        name: &str,
        range: std::ops::Range<u64>,
    ) -> Result<crate::executor::state::contracts::StreamChunk, StateError> {
        self.inner.read_stream(name, range)
    }

    async fn drain_writers(&self) {
        if let Some(probe) = &self.command_probe {
            probe.assert_reaped();
            assert_eq!(
                probe.closed.load(Ordering::SeqCst),
                1,
                "pump not joined before drain"
            );
            probe.drains.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.drain_writers().await;
    }
    async fn lock_namespace(&self) -> Result<Box<dyn LockedNamespace + '_>, StateError> {
        self.inner.lock_namespace().await
    }

    async fn reserve_checkpoint_writer(
        &self,
    ) -> Result<crate::executor::state::contracts::RegisteredCheckpointWriter, StateError> {
        self.inner.reserve_checkpoint_writer().await
    }

    delegate!(inner, fn recover_checkpoint(&self) -> Result<CheckpointRecovery, StateError>);
    delegate!(inner, fn replace_checkpoint_durable(&self, replacement: &DurableCheckpointReplacement) -> Result<CheckpointWrite, StateError>);
    delegate!(inner, fn read_checkpoint(&self) -> Result<CheckpointSnapshot, StateError>);
    fn replace_checkpoint(
        &self,
        expected: &CheckpointVersion,
        bytes: &[u8],
    ) -> Result<CheckpointWrite, StateError> {
        let candidate: Map<String, Value> = serde_json::from_slice(bytes)?;
        let terminal = candidate
            .get("exit_code")
            .and_then(Value::as_i64)
            .is_some_and(|exit| {
                candidate.get("status").and_then(Value::as_str)
                    == Some(if exit == 0 { "done" } else { "stopped" })
            })
            && candidate.get("ended_at").is_some_and(Value::is_string)
            && !candidate.contains_key(ACTIVE_INVOCATIONS);
        if terminal && self.fault == TerminalFault::Patch {
            return Err(injected_error("patch"));
        }
        self.inner.replace_checkpoint(expected, bytes)
    }
    delegate!(inner, fn replace_checkpoint_with_append(&self, expected: &CheckpointVersion, bytes: &[u8], append: &CheckpointAppend) -> Result<CheckpointWrite, StateError>);
    delegate!(inner, fn state_tree(&self) -> Map<String, Value>);
    delegate!(inner, fn write_state(&self, data: &Map<String, Value>) -> Result<(), StateError>);

    delegate!(inner, fn read_blob(&self, name: &str) -> Result<Vec<u8>, StateError>);
    delegate!(inner, fn list_blobs(&self, prefix: &str) -> Result<Vec<String>, StateError>);
    delegate!(inner, fn try_exists(&self, name: &str) -> Result<bool, StateError>);
    fn publish_blob_if_absent(&self, name: &str, bytes: &[u8]) -> Result<bool, StateError> {
        if name == FINISHED_MARKER {
            self.terminal_writes.fetch_add(1, Ordering::SeqCst);
            if self.fault == TerminalFault::Marker {
                return Err(injected_error("marker"));
            }
        }
        self.inner.publish_blob_if_absent(name, bytes)
    }
    delegate!(inner, fn delete_blob(&self, name: &str) -> Result<(), StateError>);
    delegate!(inner, fn read_str(&self, field: &str) -> String);
    delegate!(inner, fn read_field(&self, field: &str) -> Option<Value>);
    delegate!(inner, fn get_field(&self, field: &str) -> Option<Value>);
    async fn replace_checkpoint_with_replacements(
        &self,
        expected: CheckpointVersion,
        replacement: Vec<u8>,
        replacements: Vec<CheckpointReplacement>,
    ) -> Result<CheckpointWrite, StateError> {
        self.inner
            .replace_checkpoint_with_replacements(expected, replacement, replacements)
            .await
    }
    delegate!(inner, fn state_uri_display(&self) -> String);
    delegate!(inner, fn artifact_uri_display(&self) -> String);
    delegate!(inner, fn blob_uri_display(&self, name: &str) -> String);

    async fn data_uri(&self, key: &str) -> Result<String, MissingArtifact> {
        self.inner.data_uri(key).await
    }
    async fn read_bound_bytes(&self, key: &str) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        self.inner.read_bound_bytes(key).await
    }
    async fn copy_bound_to(
        &self,
        key: &str,
        destination: &Path,
    ) -> Result<bool, Box<dyn std::error::Error>> {
        self.inner.copy_bound_to(key, destination).await
    }
    async fn commit(&self, key: &str, path: &str) -> Result<(), Box<dyn std::error::Error>> {
        self.inner.commit(key, path).await
    }
    async fn write_bound_bytes(
        &self,
        uri: &crate::artifacts::uri::Uri,
        bytes: &[u8],
    ) -> Result<String, Box<dyn std::error::Error>> {
        self.inner.write_bound_bytes(uri, bytes).await
    }
    async fn copy_into_registry(
        &self,
        uri: &crate::artifacts::uri::Uri,
        source: &Path,
    ) -> Result<String, Box<dyn std::error::Error>> {
        self.inner.copy_into_registry(uri, source).await
    }

    async fn read_bindings(&self) -> Result<std::collections::HashMap<String, String>, StateError> {
        self.inner.read_bindings().await
    }

    async fn keys(&self) -> Vec<String> {
        self.inner.keys().await
    }
    async fn bound_regular_files(
        &self,
        keys: &[String],
    ) -> Result<std::collections::HashSet<String>, Box<dyn std::error::Error>> {
        self.inner.bound_regular_files(keys).await
    }
    async fn prepare_binding_namespace(
        &self,
        name: &str,
        remove_blob: &str,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
        self.inner
            .prepare_binding_namespace(name, remove_blob)
            .await
    }
}

struct WritingDefinition {
    inner: Box<dyn GremlinDefinition>,
    id: String,
    store: Arc<dyn StateStore + Send + Sync>,
    stop: bool,
    accepted: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait::async_trait]
impl GremlinDefinition for WritingDefinition {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn default_model(&self) -> Option<&ModelURI> {
        self.inner.default_model()
    }
    fn bootstrap(&self) -> &Bootstrap {
        self.inner.bootstrap()
    }
    fn land(&self) -> Option<ExecutorStage> {
        None
    }
    fn is_at_start(&self) -> bool {
        false
    }
    fn is_stub(&self) -> bool {
        false
    }
    fn with_model(&mut self, model: &ModelURI) {
        self.inner.with_model(model);
    }
    fn clone_box(&self) -> Box<dyn GremlinDefinition> {
        Box::new(Self {
            inner: self.inner.clone_box(),
            id: self.id.clone(),
            store: self.store.clone(),
            stop: self.stop,
            accepted: self.accepted.clone(),
        })
    }
    fn path(&self) -> &Path {
        self.inner.path()
    }
    fn goto(&mut self, _: &str) {}
    async fn next_stage(&mut self) -> Result<ExecutorStage, DefinitionError> {
        for i in 0.. {
            emit_corr_event(
                &CorrId::new().with_run(&self.id),
                EventKind::LogLine {
                    level: crate::events::LogLevel::Info,
                    line: format!("accepted-{i}"),
                },
            );
            self.accepted
                .store(i + 1, std::sync::atomic::Ordering::SeqCst);
            if !self.stop && i == 31 {
                break;
            }
            tokio::task::yield_now().await;
        }
        self.store
            .publish_blob_if_absent("final", b"complete")
            .unwrap();
        Ok(ExecutorStage::Done)
    }
}

async fn race(stop: bool) {
    let sandbox = Sandbox::new();
    let id = format!("marker-race-{}", crate::executor::state::token_hex(8));
    let mut gremlin = create_chat_gremlin(
        &id,
        &ModelURI::parse("openai/true").unwrap(),
        "helpful",
        sandbox.path(),
        &Default::default(),
        std::sync::Arc::new(crate::config::Config::default()),
    )
    .unwrap();
    let terminal_writes = Arc::new(AtomicUsize::new(0));
    let view = GremlinView::from(&id).unwrap();
    gremlin.state = StateData::from_store(
        gremlin.state.gremlin_id.clone(),
        Box::new(CountingStore {
            inner: gremlin.state.store_handle(),
            terminal_writes: terminal_writes.clone(),
            fault: TerminalFault::None,
            command_probe: None,
        }),
    );
    let store = gremlin.state.store_handle();
    let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    gremlin.definition = Box::new(WritingDefinition {
        inner: gremlin.definition,
        id: id.clone(),
        store: store.clone(),
        stop,
        accepted: accepted.clone(),
    });
    let (shutdown, _) = watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    registry
        .launch_run(gremlin, "starting".into(), None, "race".into(), false)
        .await;
    let _store_lifetime = store.clone();
    let progress = accepted.clone();
    let (seen_tx, seen_rx) = oneshot::channel();
    let reader = tokio::spawn(async move {
        while !view.is_finished() {
            tokio::task::yield_now().await;
        }
        let _ = seen_tx.send(());
        let count = accepted.load(std::sync::atomic::Ordering::SeqCst);
        assert!(count >= 10);
        let log = String::from_utf8(store.read_stream("log", 0..u64::MAX).unwrap().bytes).unwrap();
        let lines: Vec<_> = log
            .lines()
            .map(|line| crate::log_record::LogRecord::decode(line).unwrap())
            .filter_map(|record| match record.event {
                EventKind::LogLine { line, .. } => Some(line),
                _ => None,
            })
            .collect();
        for i in 0..count {
            assert!(lines.contains(&format!("accepted-{i}")), "missing {i}");
        }
        assert_eq!(store.state_tree()["exit_code"], if stop { 1 } else { 0 });
        assert_eq!(
            store.read_str("status"),
            if stop { "stopped" } else { "done" }
        );
        if !stop {
            assert_eq!(store.read_blob("final").unwrap(), b"complete");
            assert_eq!(count, 32);
        }
    });
    if stop {
        // The definition is actively producing when control-plane stop aborts it.
        while progress.load(std::sync::atomic::Ordering::SeqCst) < 10 {
            tokio::task::yield_now().await;
        }
        let response = handle_stop(&serde_json::json!({"id": id}), &registry).await;
        assert_eq!(response["type"], "ok");
        assert_eq!(terminal_writes.load(Ordering::SeqCst), 1);
    }
    seen_rx.await.unwrap();
    reader.await.unwrap();
    assert_eq!(terminal_writes.load(Ordering::SeqCst), 1);
}

async fn terminal_fault_case(stop: bool, fault: TerminalFault) {
    let sandbox = Sandbox::new();
    let id = format!("terminal-fault-{}", crate::executor::state::token_hex(8));
    let mut gremlin = create_chat_gremlin(
        &id,
        &ModelURI::parse("openai/true").unwrap(),
        "helpful",
        sandbox.path(),
        &Default::default(),
        Arc::new(crate::config::Config::default()),
    )
    .unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    gremlin.state = StateData::from_store(
        gremlin.state.gremlin_id.clone(),
        Box::new(CountingStore {
            inner: gremlin.state.store_handle(),
            terminal_writes: attempts.clone(),
            fault,
            command_probe: None,
        }),
    );
    let store = gremlin.state.store_handle();
    let accepted = Arc::new(AtomicUsize::new(0));
    gremlin.definition = Box::new(WritingDefinition {
        inner: gremlin.definition,
        id: id.clone(),
        store: store.clone(),
        stop,
        accepted: accepted.clone(),
    });
    let (subscription, mut events) = crate::events::subscribe_run(&id);
    let (shutdown, mut shutdown_rx) = watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let (tx, rx) = oneshot::channel();
    registry
        .launch_run_with_outcome(
            gremlin,
            "starting".into(),
            None,
            "fault".into(),
            true,
            Some(tx),
        )
        .await;
    if stop {
        while accepted.load(Ordering::SeqCst) < 10 {
            tokio::task::yield_now().await;
        }
        let response = handle_stop(&serde_json::json!({"id": id}), &registry).await;
        assert_eq!(response["type"], "error", "{fault:?}: {response}");
    }
    assert_eq!(rx.await.unwrap(), LaunchOutcome::Failure);
    // The receipt precedes terminal events; idle notification follows them.
    if !stop {
        shutdown_rx.wait_for(|idle| *idle).await.unwrap();
    }
    drop(subscription);
    let (mut failed, mut completed, mut stopped) = (0, 0, 0);
    loop {
        match events.recv().await {
            crate::events::Recv::Event(event) => match event.kind() {
                EventKind::RunFailed { exit_code, error } => {
                    failed += 1;
                    assert_eq!(*exit_code, 1);
                    let detail = error.as_deref().expect("publication failure detail");
                    assert!(detail.contains(&format!(
                        "failed to publish terminal state for gremlin {id}"
                    )));
                    let operation = match fault {
                        TerminalFault::Patch => "patch",
                        TerminalFault::Marker => "marker",
                        TerminalFault::None => unreachable!(),
                    };
                    assert!(detail.contains(&format!("injected terminal {operation} failure")));
                }
                EventKind::RunCompleted { exit_code } => {
                    completed += 1;
                    assert_eq!(*exit_code, 0);
                }
                EventKind::RunStopped {} => stopped += 1,
                _ => {}
            },
            crate::events::Recv::Closed => break,
            other => panic!("unexpected lifecycle receive result: {other:?}"),
        }
    }
    assert_eq!(failed, 1);
    assert_eq!(completed, 0);
    assert_eq!(stopped, 0);
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        usize::from(fault != TerminalFault::Patch)
    );
    assert!(!store.exists(FINISHED_MARKER));
    let tree = store.state_tree();
    if fault != TerminalFault::Patch {
        assert_eq!(tree["status"], if stop { "stopped" } else { "done" });
        assert_eq!(tree["exit_code"], if stop { 1 } else { 0 });
        assert!(tree["ended_at"].is_string());
    } else {
        assert!(tree.get("exit_code").is_none_or(Value::is_null));
        assert!(tree.get("ended_at").is_none_or(Value::is_null));
        assert_ne!(store.read_str("status"), "done");
        assert_ne!(store.read_str("status"), "stopped");
    }
    if !stop {
        assert_eq!(accepted.load(Ordering::SeqCst), 32);
        assert_eq!(store.read_blob("final").unwrap(), b"complete");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminal_publication_fault_table() {
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        for stop in [false, true] {
            for fault in [TerminalFault::Patch, TerminalFault::Marker] {
                terminal_fault_case(stop, fault).await;
            }
        }
    })
    .await
    .expect("terminal publication did not finish");
}

#[tokio::test]
async fn success_marker_race() {
    for _ in 0..50 {
        race(false).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_marker_race() {
    race(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_joins_background_command_before_drain_and_finished_marker() {
    use crate::clients::tools::{
        command_streams::CommandStreams, handlers::bash::bash_invoke, AgentLoopRuntime, SandboxMode,
    };
    use crate::events::{EventContext, EventRoute};

    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        let sandbox = Sandbox::new();
        let id = format!("background-marker-{}", crate::executor::state::token_hex(8));
        let mut gremlin = create_chat_gremlin(
            &id,
            &ModelURI::parse("openai/true").unwrap(),
            "helpful",
            sandbox.path(),
            &Default::default(),
            std::sync::Arc::new(crate::config::Config::default()),
        )
        .unwrap();
        let commands = gremlin.background_commands.clone().unwrap();
        let probe = Arc::new(CommandProbe::default());
        let terminal_writes = Arc::new(AtomicUsize::new(0));
        let view = GremlinView::from(&id).unwrap();
        gremlin.state = StateData::from_store(
            gremlin.state.gremlin_id.clone(),
            Box::new(CountingStore {
                inner: gremlin.state.store_handle(),
                terminal_writes: terminal_writes.clone(),
                fault: TerminalFault::None,
                command_probe: Some(probe.clone()),
            }),
        );
        let store = gremlin.state.store_handle();
        let streams = CommandStreams::new(store.clone());
        let runtime = AgentLoopRuntime {
            max_read_tokens: crate::config::RunLimits::default().max_read_tokens,
            max_landscape_tool_tokens: None,
            route: EventRoute::new(CorrId::new().with_run(&id), EventContext::default()),
            command_context: crate::clients::tools::CommandContext {
                cwd: Some(sandbox.path().to_path_buf()),
                command_streams: Some(streams.clone()),
                background_commands: Some(commands.clone()),
                extra_env: None,
                base_env: None,
                max_tool_output_bytes: crate::config::RunLimits::default().max_tool_output_bytes,
            },
            tool_hooks: None,
            sandbox: SandboxMode::AllowAll,
            policy: crate::clients::tools::runtime::ToolPolicy {
                allowed_tools: None,
                ..Default::default()
            },
            task_fn: None,
            turn: 0,
            id_prefix: String::new(),
            event_payload_id: String::new(),
            path_context: Default::default(),
        };
        // exec preserves the printed PID, so ESRCH proves the direct child was
        // killed AND reaped, rather than merely left as a zombie.
        let outcome = bash_invoke(
            &runtime,
            r#"{"command":"printf '%s\\n' \"$$\"; exec sleep 300","timeout":1}"#,
            "background-marker",
        )
        .await;
        assert_eq!(outcome.status, crate::events::ToolStatus::Running);
        let text = outcome.text;
        assert!(
            text.starts_with("[still running in background]\nbash://"),
            "{text}"
        );
        let stream_id = text
            .split("bash://")
            .nth(1)
            .unwrap()
            .lines()
            .next()
            .unwrap();
        let output = streams.read(stream_id, 0..u64::MAX).unwrap().bytes;
        let pid = String::from_utf8(output.clone())
            .unwrap()
            .trim()
            .parse::<usize>()
            .unwrap();
        probe.pid.store(pid, Ordering::SeqCst);
        assert_eq!(unsafe { libc::kill(pid as libc::pid_t, 0) }, 0);

        let accepted = Arc::new(AtomicUsize::new(0));
        gremlin.definition = Box::new(WritingDefinition {
            inner: gremlin.definition,
            id: id.clone(),
            store: store.clone(),
            stop: true,
            accepted: accepted.clone(),
        });
        let (shutdown, _) = watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        registry
            .launch_run(gremlin, "starting".into(), None, "race".into(), false)
            .await;
        while accepted.load(Ordering::SeqCst) < 10 {
            tokio::task::yield_now().await;
        }
        let stopping = tokio::spawn({
            let registry = registry.clone();
            async move { handle_stop(&serde_json::json!({"id": id}), &registry).await }
        });

        // Hold the pump's final close after child.wait(). stop_run must join
        // this pump, not just signal it or rely on dropping the command table.
        probe.closing.notified().await;
        probe.assert_reaped();
        assert!(!stopping.is_finished());
        assert!(!view.is_finished());
        assert_eq!(terminal_writes.load(Ordering::SeqCst), 0);
        assert_eq!(probe.drains.load(Ordering::SeqCst), 0);
        probe.release_close.notify_one();

        assert_eq!(stopping.await.unwrap()["type"], "ok");
        assert!(view.is_finished());
        probe.assert_reaped();
        assert_eq!(probe.closed.load(Ordering::SeqCst), 1);
        assert!(probe.drains.load(Ordering::SeqCst) > 0);
        assert_eq!(terminal_writes.load(Ordering::SeqCst), 1);
        assert_eq!(streams.read(stream_id, 0..u64::MAX).unwrap().bytes, output);
        assert!(commands.notices().0.contains("background finished: killed"));
    })
    .await
    .expect("background stop did not finish");
}
