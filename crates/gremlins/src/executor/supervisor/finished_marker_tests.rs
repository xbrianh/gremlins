use std::{
    path::Path,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

use crate::events::{emit_corr_event, CorrId, EventKind};
use crate::{
    definition::{DefinitionError, ExecutorStage, GremlinDefinition, StageSpec},
    executor::{gremlin::Attempt, gremlin::GremlinView},
    model_uri::ModelURI,
    schemas::bootstrap::Bootstrap,
    test_support::Sandbox,
};
use tokio::sync::{oneshot, watch};

use super::{
    ops::control::handle_stop,
    run_registry::{LaunchOutcome, RunRegistry},
};

struct WritingDefinition {
    inner: Box<dyn GremlinDefinition>,
    id: String,
    pin: Arc<Attempt>,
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
    fn stages(&self) -> &[StageSpec] {
        &[]
    }
    fn path(&self) -> &Path {
        self.inner.path()
    }
    fn goto(&mut self, _: &str) -> Result<(), DefinitionError> {
        Ok(())
    }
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
        self.pin.publish_final().await;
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
        "test",
    )
    .await
    .unwrap();
    let mut gremlin = gremlin;
    let id = gremlin.id().to_string();
    let lock = registry.lock_inactive(&id).await.unwrap();
    let pin = Arc::new(Attempt::select(&id).await);
    gremlin.assert_attempt(&pin).await;
    let observation = pin.observe_terminal();
    let view = GremlinView::from(&id).await.unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    gremlin.set_fixture_definition(Box::new(WritingDefinition {
        inner: gremlin.clone_definition(),
        id: id.clone(),
        pin: pin.clone(),
        stop,
        accepted: accepted.clone(),
    }));
    registry
        .launch_locked(
            std::sync::Arc::new(lock),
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
        while !view.is_finished().await.unwrap() {
            tokio::task::yield_now().await;
        }
        let _ = seen_tx.send(());
        let count = accepted.load(Ordering::SeqCst);
        assert!(count >= 10);
        let log = String::from_utf8(
            view.open_log()
                .await
                .unwrap()
                .unwrap()
                .chunk(0..u64::MAX)
                .await
                .unwrap()
                .bytes,
        )
        .unwrap();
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
        )
        .await;
        if !stop {
            pin.assert_final().await;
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
    use crate::clients::tools::{invoke_with_conversation, AgentLoopRuntime, SandboxMode};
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
            "test",
        )
        .await
        .unwrap();
        let mut gremlin = gremlin;
        let id = gremlin.id().to_string();
        let lock = registry.lock_inactive(&id).await.unwrap();
        let pin = Arc::new(Attempt::select(&id).await);
        gremlin.assert_attempt(&pin).await;
        let observation = pin.gate_command_close();
        let commands = gremlin.command_context(None).jobs.unwrap();
        let view = GremlinView::from(&id).await.unwrap();
        let streams = gremlin.command_context(None).command_streams.unwrap();
        let runtime = AgentLoopRuntime {
            max_read_tokens: crate::config::RunLimits::default().max_read_tokens,
            max_landscape_tool_tokens: None,
            route: EventRoute::new(CorrId::new().with_run(&id), EventContext::default()),
            command_context: crate::clients::tools::CommandContext {
                cwd: Some(sandbox.path().to_path_buf()),
                command_streams: Some(streams.clone()),
                jobs: Some(commands.clone()),
                extra_env: None,
                base_env: None,
                max_tool_output_bytes: crate::config::RunLimits::default().max_tool_output_bytes,
            },
            tool_hooks: None,
            sandbox: SandboxMode::AllowAll,
            policy: crate::clients::tools::ToolPolicy {
                allowed_tools: None,
                ..Default::default()
            },
            task_fn: None,
            task_jobs: None,
            turn: 0,
            id_prefix: String::new(),
            event_payload_id: String::new(),
            path_context: Default::default(),
        };
        // exec preserves the printed PID, so ESRCH proves the direct child was
        // killed AND reaped, rather than merely left as a zombie.
        let outcome = invoke_with_conversation(
            "background-marker",
            "Bash",
            &runtime,
            r#"{"command":"printf '%s\\n' \"$$\"; exec sleep 300","timeout":1}"#,
            &crate::clients::tools::Invocation::new(
                crate::conversation::new_blank_conversation("", false, None).as_ref(),
                &crate::clients::cancel::CancelToken::new(),
            ),
        )
        .await
        .unwrap();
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
        let output = streams.read(stream_id, 0..u64::MAX).await.unwrap().bytes;
        let pid = String::from_utf8(output.clone())
            .unwrap()
            .trim()
            .parse::<usize>()
            .unwrap();
        observation.record_command_pid(pid);
        assert_eq!(unsafe { libc::kill(pid as libc::pid_t, 0) }, 0);

        let accepted = Arc::new(AtomicUsize::new(0));
        gremlin.set_fixture_definition(Box::new(WritingDefinition {
            inner: gremlin.clone_definition(),
            id: id.clone(),
            pin: pin.clone(),
            stop: true,
            accepted: accepted.clone(),
        }));
        let (subscription, mut events) = crate::events::subscribe_run(&id);
        let (receipt_tx, mut receipt) = oneshot::channel();
        registry
            .launch_locked(
                std::sync::Arc::new(lock),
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
        assert!(!view.is_finished().await.unwrap());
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
        assert!(view.is_finished().await.unwrap());
        assert_eq!(observation.marker_attempts(), 1);
        observation.assert_command_reaped();
        assert_eq!(observation.successful_command_closes(), 1);
        assert!(observation.drains() > 0);
        assert_eq!(
            streams.read(stream_id, 0..u64::MAX).await.unwrap().bytes,
            output
        );
        assert!(commands.notices().0.contains("background finished: killed"));
    })
    .await
    .expect("background stop did not finish");
}
