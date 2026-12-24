use std::{
    io::Read,
    path::Path,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

use crate::events::{emit_corr_event, CorrId, EventKind};
use crate::{
    definition::{DefinitionError, ExecutorStage, GremlinDefinition},
    executor::{gremlin::GremlinView, state::AttemptPin},
    model_uri::ModelURI,
    schemas::bootstrap::Bootstrap,
    test_support::Sandbox,
};
use tokio::sync::{oneshot, watch};

use super::{
    ops::control::handle_stop,
    run_registry::{LaunchOutcome, RunRegistry},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TerminalFault {
    Patch,
    Marker,
}

struct WritingDefinition {
    inner: Box<dyn GremlinDefinition>,
    id: String,
    pin: Arc<AttemptPin>,
    stop: bool,
    accepted: Arc<AtomicUsize>,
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
            pin: self.pin.clone(),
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
            self.accepted.store(i + 1, Ordering::SeqCst);
            if !self.stop && i == 31 {
                break;
            }
            tokio::task::yield_now().await;
        }
        self.pin.publish_final();
        Ok(ExecutorStage::Done)
    }
}

async fn race(stop: bool) {
    let sandbox = Sandbox::new();
    let (shutdown, _) = watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let gremlin = crate::executor::gremlin::Gremlin::init_chat(
        &registry.reserve_chat_id().await.unwrap(),
        &ModelURI::parse("openai/true").unwrap(),
        "helpful",
        sandbox.path(),
        &Default::default(),
        Arc::new(crate::config::Config::default()),
    )
    .unwrap();
    let mut gremlin = gremlin;
    let id = gremlin.id().to_string();
    let lock = registry.lock_inactive(&id).await.unwrap();
    let pin = Arc::new(AttemptPin::select(&id));
    gremlin.assert_attempt_pin(&pin);
    let observation = pin.observe_terminal();
    let view = GremlinView::from(&id).unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    gremlin.definition = Box::new(WritingDefinition {
        inner: gremlin.definition,
        id: id.clone(),
        pin: pin.clone(),
        stop,
        accepted: accepted.clone(),
    });
    registry
        .launch_locked(
            lock,
            gremlin,
            "starting".into(),
            None,
            "race".into(),
            false,
            None,
        )
        .await
        .unwrap();
    let progress = accepted.clone();
    let (seen_tx, seen_rx) = oneshot::channel();
    let reader = tokio::spawn(async move {
        while !view.is_finished() {
            tokio::task::yield_now().await;
        }
        let _ = seen_tx.send(());
        let count = accepted.load(Ordering::SeqCst);
        assert!(count >= 10);
        let mut log = String::new();
        view.open_log().unwrap().read_to_string(&mut log).unwrap();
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
        pin.assert_terminal(
            if stop { "stopped" } else { "done" },
            if stop { 1 } else { 0 },
        );
        if !stop {
            pin.assert_final();
            assert_eq!(count, 32);
        }
    });
    if stop {
        // The definition is actively producing when control-plane stop aborts it.
        while progress.load(Ordering::SeqCst) < 10 {
            tokio::task::yield_now().await;
        }
        let response = handle_stop(&serde_json::json!({"id": id}), &registry).await;
        assert_eq!(response["type"], "ok");
        assert_eq!(observation.marker_attempts(), 1);
    }
    seen_rx.await.unwrap();
    reader.await.unwrap();
    assert_eq!(observation.marker_attempts(), 1);
}

async fn terminal_fault_case(stop: bool, fault: TerminalFault) {
    let sandbox = Sandbox::new();
    let (shutdown, mut shutdown_rx) = watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let gremlin = crate::executor::gremlin::Gremlin::init_chat(
        &registry.reserve_chat_id().await.unwrap(),
        &ModelURI::parse("openai/true").unwrap(),
        "helpful",
        sandbox.path(),
        &Default::default(),
        Arc::new(crate::config::Config::default()),
    )
    .unwrap();
    let mut gremlin = gremlin;
    let id = gremlin.id().to_string();
    let lock = registry.lock_inactive(&id).await.unwrap();
    let pin = Arc::new(AttemptPin::select(&id));
    gremlin.assert_attempt_pin(&pin);
    let observation = match fault {
        TerminalFault::Patch => pin.arrange_terminal_patch_failure(),
        TerminalFault::Marker => pin.arrange_terminal_marker_failure(),
    };
    let accepted = Arc::new(AtomicUsize::new(0));
    gremlin.definition = Box::new(WritingDefinition {
        inner: gremlin.definition,
        id: id.clone(),
        pin: pin.clone(),
        stop,
        accepted: accepted.clone(),
    });
    let (subscription, mut events) = crate::events::subscribe_run(&id);
    let (tx, rx) = oneshot::channel();
    registry
        .launch_locked(
            lock,
            gremlin,
            "starting".into(),
            None,
            "fault".into(),
            true,
            Some(tx),
        )
        .await
        .unwrap();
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
        observation.marker_attempts(),
        usize::from(fault != TerminalFault::Patch)
    );
    pin.assert_no_finished_marker();
    if fault != TerminalFault::Patch {
        pin.assert_terminal(
            if stop { "stopped" } else { "done" },
            if stop { 1 } else { 0 },
        );
        pin.assert_terminal_end_time();
    } else {
        pin.assert_nonterminal();
    }
    if !stop {
        assert_eq!(accepted.load(Ordering::SeqCst), 32);
        pin.assert_final();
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
    use crate::clients::tools::{handlers::bash::bash_invoke, AgentLoopRuntime, SandboxMode};
    use crate::events::{EventContext, EventRoute};

    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        let sandbox = Sandbox::new();
        let (shutdown, mut shutdown_rx) = watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let gremlin = crate::executor::gremlin::Gremlin::init_chat(
            &registry.reserve_chat_id().await.unwrap(),
            &ModelURI::parse("openai/true").unwrap(),
            "helpful",
            sandbox.path(),
            &Default::default(),
            Arc::new(crate::config::Config::default()),
        )
        .unwrap();
        let mut gremlin = gremlin;
        let id = gremlin.id().to_string();
        let lock = registry.lock_inactive(&id).await.unwrap();
        let pin = Arc::new(AttemptPin::select(&id));
        gremlin.assert_attempt_pin(&pin);
        let observation = pin.gate_command_close();
        let commands = gremlin.background_commands.clone().unwrap();
        let view = GremlinView::from(&id).unwrap();
        let streams = gremlin.command_context(None).command_streams.unwrap();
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
        observation.record_command_pid(pid);
        assert_eq!(unsafe { libc::kill(pid as libc::pid_t, 0) }, 0);

        let accepted = Arc::new(AtomicUsize::new(0));
        gremlin.definition = Box::new(WritingDefinition {
            inner: gremlin.definition,
            id: id.clone(),
            pin: pin.clone(),
            stop: true,
            accepted: accepted.clone(),
        });
        let (subscription, mut events) = crate::events::subscribe_run(&id);
        let (receipt_tx, mut receipt) = oneshot::channel();
        registry
            .launch_locked(
                lock,
                gremlin,
                "starting".into(),
                None,
                "race".into(),
                true,
                Some(receipt_tx),
            )
            .await
            .unwrap();
        while accepted.load(Ordering::SeqCst) < 10 {
            tokio::task::yield_now().await;
        }
        let stopping = tokio::spawn({
            let registry = registry.clone();
            let id = id.clone();
            async move { handle_stop(&serde_json::json!({"id": id}), &registry).await }
        });

        // Hold the pump's final close after child.wait(). stop_run must join
        // this pump, not just signal it or rely on dropping the command table.
        observation.wait_for_command_close().await;
        observation.assert_command_reaped();
        assert!(!stopping.is_finished());
        assert!(!view.is_finished());
        assert_eq!(observation.marker_attempts(), 0);
        assert_eq!(observation.drains(), 0);
        stopping.abort();
        assert!(stopping.await.unwrap_err().is_cancelled());
        assert!(!registry.contains_run(&id).await);
        assert!(!registry.is_idle().await);
        registry.check_idle();
        assert!(!shutdown_rx.has_changed().unwrap());
        assert!(!*shutdown_rx.borrow());
        assert!(futures::poll!(&mut receipt).is_pending());
        let lock = registry.lock_inactive(&id);
        tokio::pin!(lock);
        assert!(futures::poll!(&mut lock).is_pending());
        // The observation's Drop also releases the pump if an assertion fails.
        observation.release_command_close();

        assert_eq!(receipt.await.unwrap(), LaunchOutcome::Stopped);
        let lock = lock.await.expect("stop must release the run's ID lock");
        shutdown_rx.wait_for(|idle| *idle).await.unwrap();
        assert!(registry.is_idle().await);
        drop(lock);
        drop(subscription);
        let mut stopped = 0;
        loop {
            match events.recv().await {
                crate::events::Recv::Event(event) => match event.kind() {
                    EventKind::RunStopped {} => {
                        assert_eq!(event.corr_id(), &CorrId::new().with_run(&id));
                        stopped += 1;
                    }
                    EventKind::RunCompleted { .. } | EventKind::RunFailed { .. } => {
                        panic!("unexpected terminal event: {:?}", event.kind());
                    }
                    _ => {}
                },
                crate::events::Recv::Closed => break,
                other => panic!("unexpected lifecycle receive result: {other:?}"),
            }
        }
        assert_eq!(stopped, 1);
        assert!(view.is_finished());
        assert_eq!(observation.marker_attempts(), 1);
        observation.assert_command_reaped();
        assert_eq!(observation.successful_command_closes(), 1);
        assert!(observation.drains() > 0);
        assert_eq!(streams.read(stream_id, 0..u64::MAX).unwrap().bytes, output);
        assert!(commands.notices().0.contains("background finished: killed"));
    })
    .await
    .expect("background stop did not finish");
}
