//! Invocation-scoped stage boundaries produced by the executor.

use std::sync::Arc;

use crate::events::{emit_corr_event_with_context, CorrId, EventContext, EventKind};

use super::state::contracts::{StateStore, ACTIVE_INVOCATIONS};
use crate::definition::ExecutorStage;

/// Artifact/accounting key: `{scope}/{name}` or just `name` at top level.
pub(crate) fn stage_key(scope: &str, name: &str) -> String {
    if scope.is_empty() {
        name.to_string()
    } else {
        format!("{scope}/{name}")
    }
}

/// Structural bus identity, independent of artifact scopes and loop iterations.
pub(crate) fn stage_path(sequences: &[&str], name: &str) -> String {
    let capacity =
        sequences.iter().map(|segment| segment.len()).sum::<usize>() + sequences.len() + name.len();
    let mut path = String::with_capacity(capacity);
    for segment in sequences {
        path.push_str(segment);
        path.push(gremlins_magic_bus::HIERARCHY_SEPARATOR);
    }
    path.push_str(name);
    path
}

/// Captured before dispatch; dropping the guard also closes aborted futures.
///
/// The process-global bus must outlive every invocation (it is never shut down).
/// Publication retains the bus's intentional panic on poisoned state; it must not
/// be used after a panic has poisoned the bus.
pub(crate) struct StageInvocation {
    pub(crate) stage_run_id: String,
    corr_id: CorrId,
    run_id: String,
    name: String,
    stage_type: String,
    state: Option<Arc<dyn StateStore>>,
    context: EventContext,
}

impl StageInvocation {
    #[cfg(test)]
    pub(crate) fn enter(run_id: &str, name: &str, stage_type: &str) -> Self {
        Self::new_inner(run_id, name, stage_type, None, None, None)
    }

    #[cfg(test)]
    pub(crate) fn new(
        run_id: &str,
        name: &str,
        stage_type: &str,
        turn: Option<&str>,
        store: Arc<dyn StateStore>,
    ) -> Self {
        Self::new_inner(run_id, name, stage_type, turn, Some(store), None)
    }

    pub(crate) fn new_with_model(
        run_id: &str,
        name: &str,
        stage: &ExecutorStage,
        turn: Option<&str>,
        state: Arc<dyn StateStore>,
        model: Option<String>,
    ) -> Self {
        let model = matches!(stage, ExecutorStage::Agent { .. })
            .then_some(model)
            .flatten();
        Self::new_inner(run_id, name, stage.stage_type(), turn, Some(state), model)
    }

    fn new_inner(
        run_id: &str,
        name: &str,
        stage_type: &str,
        turn: Option<&str>,
        state: Option<Arc<dyn StateStore>>,
        model: Option<String>,
    ) -> Self {
        let stage_run_id = super::state::token_hex(16);
        let mut corr_id = CorrId::new()
            .with_run(run_id)
            .with_stage(name)
            .with_stage_run_id(&stage_run_id);
        if !stage_type.is_empty() {
            corr_id = corr_id.with_stage_type(stage_type);
        }
        if let Some(turn) = turn.filter(|t| !t.is_empty()) {
            corr_id = corr_id.with_turn_token(turn);
        }
        let invocation = Self {
            corr_id,
            stage_run_id,
            run_id: run_id.to_owned(),
            name: name.to_owned(),
            stage_type: stage_type.to_owned(),
            state,
            context: EventContext {
                model,
                task_kind: None,
            },
        };
        if let Some(state) = &invocation.state {
            state.patch_map_entry(
                ACTIVE_INVOCATIONS,
                &invocation.stage_run_id,
                Some(serde_json::json!({"stage": name, "stage_type": stage_type})),
            );
        }
        invocation.publish(true);
        invocation
    }

    pub(crate) fn input_identity(&self) -> crate::clients::execution_input::ExecutionIdentity {
        crate::clients::execution_input::ExecutionIdentity {
            run_id: self.run_id.clone(),
            stage_name: self.name.clone(),
            stage_run_id: self.stage_run_id.clone(),
        }
    }

    pub(crate) fn corr_id(&self) -> CorrId {
        self.corr_id.clone()
    }

    fn publish(&self, active: bool) {
        emit_corr_event_with_context(
            &self.corr_id,
            self.context.clone(),
            EventKind::StageBoundary {
                stage: self.name.clone(),
                stage_run_id: self.stage_run_id.clone(),
                stage_type: self.stage_type.clone(),
                active,
            },
        );
    }
}

impl Drop for StageInvocation {
    fn drop(&mut self) {
        // Intentionally blocking: cancellation/abort must persist removal before
        // publishing the closing boundary. Drop cannot await; spawning cleanup
        // would race terminal writes and violate run-owned writer ordering.
        if let Some(state) = &self.state {
            state.patch_map_entry(ACTIVE_INVOCATIONS, &self.stage_run_id, None);
        }
        self.publish(false);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::Recv;

    fn agent_stage() -> ExecutorStage {
        ExecutorStage::Agent {
            stage: crate::definition::Agent {
                name: "worker".into(),
                prompts: vec![],
                options: Default::default(),
                interpolation_map: Default::default(),
                outputs_map: Default::default(),
                landscape: true,
                project_guidance: true,
                done_check: None,
                tool_hooks: None,
                retained_inputs: Vec::new(),
            },
            model: None,
            task_models: None,
            skip_if_exists: String::new(),
        }
    }

    #[tokio::test]
    async fn original_boundaries_retain_model_context_when_logs_are_off() {
        use crate::events::{remove_run_log_level, set_run_log_level, RunLogLevel};

        let run = format!("boundary-context-{}", super::super::state::token_hex(16));
        let (_subscription, mut events) = crate::events::subscribe_run(&run);
        set_run_log_level(&run, RunLogLevel::Off);
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(super::super::state::FileSystemStateStore::from_path(
            dir.path().to_path_buf(),
        ));
        let context = EventContext {
            model: Some("model://openai/selected?temperature=0.2,reasoning_effort=high".into()),
            task_kind: None,
        };
        let invocation = StageInvocation::new_with_model(
            &run,
            "pipeline.worker",
            &agent_stage(),
            Some("turn-1"),
            store,
            context.model.clone(),
        );
        let corr = invocation.corr_id();
        drop(invocation);
        remove_run_log_level(&run);
        for active in [true, false] {
            let Recv::Event(event) = events.recv().await else {
                panic!("missing lifecycle boundary");
            };
            assert_eq!(event.corr_id(), &corr);
            assert_eq!(event.context(), &context);
            assert!(
                matches!(event.kind(), EventKind::StageBoundary { active: value, .. } if *value == active)
            );
        }
        assert!(
            events.try_recv().is_err(),
            "no duplicate synthetic boundaries"
        );
    }

    #[test]
    fn only_agent_boundaries_get_model_context() {
        for stage in [agent_stage(), ExecutorStage::Done] {
            let dir = tempfile::tempdir().unwrap();
            let store = Arc::new(super::super::state::FileSystemStateStore::from_path(
                dir.path().to_path_buf(),
            ));
            let invocation = StageInvocation::new_with_model(
                "boundary-model-types",
                "worker",
                &stage,
                None,
                store,
                Some("openai/selected".into()),
            );
            assert_eq!(
                invocation.context.model.as_deref(),
                matches!(stage, ExecutorStage::Agent { .. }).then_some("openai/selected")
            );
            assert_eq!(invocation.context.task_kind, None);
        }
    }

    #[test]
    fn structural_paths_do_not_change_artifact_keys_or_chat_names() {
        assert_eq!(
            stage_path(&["inspect", "inner"], "plan"),
            "inspect.inner.plan"
        );
        assert_eq!(stage_key("inspect/inner", "plan"), "inspect/inner/plan");
        assert_eq!(stage_path(&[], "plan"), "plan");
        assert_eq!(stage_path(&[], "chat-1"), "chat-1");
    }

    #[tokio::test]
    async fn invocation_corr_id_carries_stage_type() {
        let run = format!("stage-type-{}", super::super::state::token_hex(16));
        let (_subscription, mut events) = crate::events::subscribe_run(&run);
        let invocation = StageInvocation::enter(&run, "worker", "exec");
        assert_eq!(invocation.corr_id().stage_type(), Some("exec"));
        assert_eq!(invocation.corr_id().with_turn(1).stage_type(), Some("exec"));
        let Recv::Event(event) =
            tokio::time::timeout(std::time::Duration::from_secs(5), events.recv())
                .await
                .expect("timed out waiting for opening boundary")
        else {
            panic!("missing opening boundary");
        };
        assert_eq!(event.corr_id().stage_type(), Some("exec"));
        assert!(matches!(
            event.kind(),
            EventKind::StageBoundary { active: true, .. }
        ));
        drop(invocation);
        let Recv::Event(event) =
            tokio::time::timeout(std::time::Duration::from_secs(5), events.recv())
                .await
                .expect("timed out waiting for closing boundary")
        else {
            panic!("missing closing boundary");
        };
        assert_eq!(event.corr_id().stage_type(), Some("exec"));
        assert!(matches!(
            event.kind(),
            EventKind::StageBoundary { active: false, .. }
        ));
    }

    #[test]
    fn persistent_guards_coexist_and_drop_independently_across_threads() {
        use super::super::state::contracts::StateStore;
        use super::super::state::FileSystemStateStore;
        use std::sync::{mpsc, Arc, Barrier};

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("state.json"),
            r#"{"cursor":{"name":"pipeline","type":"sequence","done":false}}"#,
        )
        .unwrap();
        let store = Arc::new(FileSystemStateStore::from_path(dir.path().to_path_buf()));
        let run = format!("concurrent-{}", super::super::state::token_hex(16));
        let barrier = Arc::new(Barrier::new(8));
        let (entered_tx, entered_rx) = mpsc::channel();
        let (dropped_tx, dropped_rx) = mpsc::channel();

        std::thread::scope(|scope| {
            let mut releases = Vec::new();
            for index in 0..8 {
                let (release_tx, release_rx) = mpsc::channel();
                releases.push(release_tx);
                let (store, barrier, run) = (store.clone(), barrier.clone(), run.clone());
                let (entered_tx, dropped_tx) = (entered_tx.clone(), dropped_tx.clone());
                scope.spawn(move || {
                    barrier.wait();
                    let guard = StageInvocation::new(&run, "pipeline/worker", "exec", None, store);
                    entered_tx
                        .send((index, guard.stage_run_id.clone()))
                        .unwrap();
                    let _ = release_rx.recv();
                    drop(guard);
                    let _ = dropped_tx.send(index);
                });
            }
            let mut ids = vec![String::new(); 8];
            for _ in 0..8 {
                let (index, id) = entered_rx.recv().unwrap();
                ids[index] = id;
            }
            let mut expected = serde_json::Map::new();
            for id in &ids {
                assert!(
                    expected
                        .insert(
                            id.clone(),
                            serde_json::json!({"stage": "pipeline/worker", "stage_type": "exec"}),
                        )
                        .is_none(),
                    "each guard needs a unique identity"
                );
            }
            assert_eq!(
                store.read_field(ACTIVE_INVOCATIONS),
                Some(expected.clone().into())
            );
            for (index, release) in releases.into_iter().enumerate() {
                release.send(()).unwrap();
                assert_eq!(dropped_rx.recv().unwrap(), index);
                expected.remove(&ids[index]);
                assert_eq!(
                    store.read_field(ACTIVE_INVOCATIONS),
                    Some(expected.clone().into())
                );
                assert_eq!(store.read_str("stage"), "pipeline");
            }
        });
    }

    #[tokio::test]
    async fn failed_persistence_still_emits_matching_active_and_inactive_boundaries() {
        use super::super::state::{acquire_lock, FileSystemStateStore};
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        let state_file = dir.path().join("state.json");
        let initial = r#"{"stage":"pipeline"}"#;
        std::fs::write(&state_file, initial).unwrap();
        // A directory at the lock-file path rejects writes even when running as root.
        std::fs::create_dir(dir.path().join("state.json.lock")).unwrap();
        assert!(acquire_lock(&state_file).is_err());
        let store = Arc::new(FileSystemStateStore::from_path(dir.path().to_path_buf()));
        let run = format!("failed-persistence-{}", super::super::state::token_hex(16));
        let (_subscription, mut events) = crate::events::subscribe_run(&run);
        let guard =
            StageInvocation::new(&run, "pipeline/worker", "agent", Some("turn-token"), store);
        let identity = guard.input_identity();
        drop(guard);

        for expected_active in [true, false] {
            let Recv::Event(event) =
                tokio::time::timeout(std::time::Duration::from_secs(5), events.recv())
                    .await
                    .expect("timed out waiting for boundary after persistence failure")
            else {
                panic!("missing boundary after persistence failure");
            };
            let EventKind::StageBoundary {
                stage,
                stage_run_id,
                stage_type,
                active,
            } = event.kind()
            else {
                panic!("expected stage boundary");
            };
            assert_eq!(event.corr_id().run(), Some(identity.run_id.as_str()));
            assert_eq!(stage, &identity.stage_name);
            assert_eq!(stage_run_id, &identity.stage_run_id);
            assert_eq!(stage_type, "agent");
            assert_eq!(*active, expected_active);
            assert_eq!(event.corr_id().run(), Some(identity.run_id.as_str()));
            assert_eq!(event.corr_id().stage(), Some(identity.stage_name.as_str()));
            assert_eq!(
                event.corr_id().stage_run_id(),
                Some(identity.stage_run_id.as_str())
            );
            assert_eq!(event.corr_id().stage_type(), Some("agent"));
            assert_eq!(event.corr_id().turn_token(), Some("turn-token"));
        }
        assert_eq!(std::fs::read_to_string(state_file).unwrap(), initial);
    }

    #[test]
    fn empty_stage_type_is_omitted() {
        let invocation = StageInvocation::enter("untyped-invocation", "worker", "");
        assert_eq!(invocation.corr_id().stage_type(), None);
    }
}
