//! Invocation-scoped stage boundaries produced by the executor.

use crate::events::{emit_corr_event_with_context, CorrId, EventContext, EventKind};

use super::gremlin::{Gremlin, InvocationRegistration};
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
/// Gremlin retains backing and checked mutation authority behind an opaque,
/// non-cloneable registration. Registration precedes the opening boundary;
/// synchronous retirement precedes the closing boundary, including cancellation.
/// Display persistence failures are reported externally and never suppress events.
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
    registration: Option<InvocationRegistration>,
    context: EventContext,
}

impl StageInvocation {
    #[cfg(test)]
    pub(crate) fn enter(run_id: &str, name: &str, stage_type: &str) -> Self {
        Self::new_inner(run_id, name, stage_type, None, None, None)
    }

    #[cfg(test)]
    pub(crate) fn new(worker: &Gremlin, name: &str, stage_type: &str, turn: Option<&str>) -> Self {
        Self::new_inner(
            worker.id.as_str(),
            name,
            stage_type,
            turn,
            Some(worker),
            None,
        )
    }

    pub(crate) fn new_with_model(
        worker: &Gremlin,
        name: &str,
        stage: &ExecutorStage,
        turn: Option<&str>,
        model: Option<String>,
    ) -> Self {
        let model = matches!(stage, ExecutorStage::Agent { .. })
            .then_some(model)
            .flatten();
        Self::new_inner(
            worker.id.as_str(),
            name,
            stage.stage_type(),
            turn,
            Some(worker),
            model,
        )
    }

    fn new_inner(
        run_id: &str,
        name: &str,
        stage_type: &str,
        turn: Option<&str>,
        worker: Option<&Gremlin>,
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
            stage_run_id: stage_run_id.clone(),
            run_id: run_id.to_owned(),
            name: name.to_owned(),
            stage_type: stage_type.to_owned(),
            registration: worker
                .and_then(|worker| worker.register_invocation(&stage_run_id, name, stage_type)),
            context: EventContext {
                model,
                task_kind: None,
            },
        };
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
        // Intentionally blocking: cancellation/abort must attempt retirement before
        // publishing the closing boundary. Drop cannot await; spawning cleanup
        // would race terminal writes and violate run-owned writer ordering.
        if let Some(registration) = self.registration.take() {
            registration.retire();
        }
        self.publish(false);
    }
}

#[cfg(test)]
mod tests {
    use super::super::state::contracts::ACTIVE_INVOCATIONS;
    use super::super::test_harness::GremlinBuilder;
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
        let (_sandbox, worker) = GremlinBuilder::new([]).id(&run).build();
        let context = EventContext {
            model: Some("model://openai/selected?temperature=0.2,reasoning_effort=high".into()),
            task_kind: None,
        };
        let invocation = StageInvocation::new_with_model(
            &worker,
            "pipeline.worker",
            &agent_stage(),
            Some("turn-1"),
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
            let (_sandbox, worker) = GremlinBuilder::new([])
                .id(&format!("boundary-{}", super::super::state::token_hex(16)))
                .build();
            let invocation = StageInvocation::new_with_model(
                &worker,
                "worker",
                &stage,
                None,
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
        use std::sync::mpsc;

        let (_sandbox, worker) = GremlinBuilder::new([])
            .id(&format!("guards-{}", super::super::state::token_hex(16)))
            .build();
        let store = worker.state.store_ref();
        let snapshot = store.read_checkpoint().unwrap();
        let mut state = snapshot.decode_object().unwrap();
        state.insert(
            "cursor".into(),
            serde_json::json!({"name": "pipeline", "type": "sequence", "done": false}),
        );
        assert!(matches!(
            store
                .replace_checkpoint(snapshot.version(), &serde_json::to_vec(&state).unwrap())
                .unwrap(),
            super::super::state::contracts::CheckpointWrite::Applied
        ));
        let guards: Vec<_> = (0..8)
            .map(|_| StageInvocation::new(&worker, "pipeline/worker", "exec", None))
            .collect();
        let ids: Vec<_> = guards
            .iter()
            .map(|guard| guard.stage_run_id.clone())
            .collect();
        let (dropped_tx, dropped_rx) = mpsc::channel();

        std::thread::scope(|scope| {
            let mut releases = Vec::new();
            for (index, guard) in guards.into_iter().enumerate() {
                let (release_tx, release_rx) = mpsc::channel();
                releases.push(release_tx);
                let dropped_tx = dropped_tx.clone();
                scope.spawn(move || {
                    let _ = release_rx.recv();
                    drop(guard);
                    let _ = dropped_tx.send(index);
                });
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
                worker.state.read_field(ACTIVE_INVOCATIONS),
                Some(expected.clone().into())
            );
            for (index, release) in releases.into_iter().enumerate() {
                release.send(()).unwrap();
                assert_eq!(dropped_rx.recv().unwrap(), index);
                expected.remove(&ids[index]);
                assert_eq!(
                    worker.state.read_field(ACTIVE_INVOCATIONS),
                    Some(expected.clone().into())
                );
                assert_eq!(worker.state.read_str("stage"), "pipeline");
            }
        });
    }

    #[tokio::test]
    async fn failed_persistence_still_emits_matching_active_and_inactive_boundaries() {
        use super::super::state::acquire_lock;
        let dir = tempfile::tempdir().unwrap();
        let state_file = dir.path().join("state.json");
        let run = format!("failed-persistence-{}", super::super::state::token_hex(16));
        let initial = format!(r#"{{"id":"{run}","attempt":"test-0001","stage":"pipeline"}}"#);
        std::fs::write(&state_file, &initial).unwrap();
        // A directory at the lock-file path rejects writes even when running as root.
        std::fs::create_dir(dir.path().join("state.json.lock")).unwrap();
        assert!(acquire_lock(&state_file).is_err());
        let worker = GremlinBuilder::new([]).id(&run).at(
            dir.path().to_path_buf(),
            None,
            dir.path().to_path_buf(),
        );
        let (_subscription, mut events) = crate::events::subscribe_run(&run);
        let guard = StageInvocation::new(&worker, "pipeline/worker", "agent", Some("turn-token"));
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
