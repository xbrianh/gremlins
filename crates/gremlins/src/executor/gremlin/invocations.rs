//! Exact-backing invocation ownership. Only explicit version conflicts retry.
use super::{Gremlin, TerminalOwner};
use crate::executor::state::contracts::{
    CheckpointSnapshot, CheckpointWrite, StateError, StateStore, ACTIVE_INVOCATIONS,
};
use serde_json::{Map, Value};
use std::sync::Arc;

/// Non-cloneable authority to retire one exact invocation, including uncertain writes.
pub(in crate::executor) struct InvocationRegistration {
    owner: InvocationOwner,
    execution: String,
    payload: Value,
}

struct InvocationOwner<S = Arc<dyn StateStore + Send + Sync>> {
    store: S,
    id: String,
    attempt: Option<Value>,
}

struct Observation {
    snapshot: CheckpointSnapshot,
    tree: Map<String, Value>,
}

impl Observation {
    fn read(store: &(impl StateStore + ?Sized)) -> Result<Self, StateError> {
        let snapshot = store.read_checkpoint()?;
        let tree = snapshot.decode_object()?;
        Ok(Self { snapshot, tree })
    }
}

enum Edit<'a> {
    Register {
        execution: &'a str,
        payload: &'a Value,
        attempted: &'a mut bool,
    },
    Retire {
        execution: &'a str,
        payload: &'a Value,
    },
    Reset {
        original: Option<Value>,
    },
}

impl<S> InvocationOwner<S>
where
    S: std::ops::Deref,
    S::Target: StateStore,
{
    fn observe(store: S, id: &str) -> Result<(Self, Observation), StateError> {
        let observation = Observation::read(&*store)?;
        let tree = &observation.tree;
        if tree.get("id").and_then(Value::as_str) != Some(id) {
            return Err(StateError::Other(
                "invocation checkpoint identity changed".into(),
            ));
        }
        let attempt = tree.get("attempt").cloned();
        Ok((
            Self {
                store,
                id: id.into(),
                attempt,
            },
            observation,
        ))
    }

    fn mutate(&self, edit: Edit<'_>) -> Result<(), StateError> {
        self.commit(Observation::read(&*self.store)?, edit)
    }

    fn commit(&self, mut observation: Observation, mut edit: Edit<'_>) -> Result<(), StateError> {
        loop {
            let tree = &mut observation.tree;
            if tree.get("id").and_then(Value::as_str) != Some(self.id.as_str())
                || tree.get("attempt") != self.attempt.as_ref()
            {
                return Err(StateError::Other(
                    "invocation checkpoint identity or attempt changed".into(),
                ));
            }
            match &mut edit {
                Edit::Register {
                    execution, payload, ..
                } => {
                    let map = tree
                        .entry(ACTIVE_INVOCATIONS)
                        .or_insert_with(|| Value::Object(Map::new()));
                    if !map.is_object() {
                        *map = Value::Object(Map::new());
                    }
                    let Value::Object(map) = map else {
                        return Err(StateError::Other("invocation map repair failed".into()));
                    };
                    if map.contains_key(*execution) {
                        return Err(StateError::Other(
                            "invocation execution ID is occupied".into(),
                        ));
                    }
                    map.insert((*execution).into(), (*payload).clone());
                }
                Edit::Retire { execution, payload } => {
                    let Some(map) = tree
                        .get_mut(ACTIVE_INVOCATIONS)
                        .and_then(Value::as_object_mut)
                    else {
                        return Ok(());
                    };
                    let Some(current) = map.get(*execution) else {
                        return Ok(());
                    };
                    if current != *payload {
                        return Err(StateError::Other("invocation payload changed".into()));
                    }
                    map.remove(*execution);
                }
                Edit::Reset { original } => {
                    if tree.get(ACTIVE_INVOCATIONS) != original.as_ref() {
                        return Err(StateError::Other(
                            "invocation map changed during stale reset".into(),
                        ));
                    }
                    if tree.remove(ACTIVE_INVOCATIONS).is_none() {
                        return Ok(());
                    }
                }
            }
            let bytes = serde_json::to_vec(tree)?;
            if let Edit::Register { attempted, .. } = &mut edit {
                **attempted = true;
            }
            match self
                .store
                .replace_checkpoint(observation.snapshot.version(), &bytes)?
            {
                CheckpointWrite::Applied => return Ok(()),
                CheckpointWrite::Conflict => {
                    // A definitive conflict did not publish this candidate.
                    if let Edit::Register { attempted, .. } = &mut edit {
                        **attempted = false;
                    }
                    observation = Observation::read(&*self.store)?;
                }
            }
        }
    }
}

impl<'a> InvocationOwner<&'a dyn StateStore> {
    fn reset(store: &'a dyn StateStore, id: &str) -> Result<(), StateError> {
        let (owner, observation) = Self::observe(store, id)?;
        let original = observation.tree.get(ACTIVE_INVOCATIONS).cloned();
        owner.commit(observation, Edit::Reset { original })
    }
}

#[cfg(test)]
fn assert_invocations(store: &(impl StateStore + ?Sized), expected: &Map<String, Value>) {
    let observation = Observation::read(store).expect("read invocation checkpoint object");
    let actual = observation
        .tree
        .get(ACTIVE_INVOCATIONS)
        .and_then(Value::as_object)
        .expect("active_invocations must be a present object");
    assert_eq!(actual, expected, "persisted active invocations");
}

impl Gremlin {
    #[cfg(test)]
    pub(in crate::executor) fn assert_active_invocations(&self, expected: &Map<String, Value>) {
        assert_invocations(self.state.store_ref(), expected);
    }

    #[cfg(test)]
    pub(in crate::executor) fn bind_active_invocations_assertion(
        &self,
    ) -> impl Fn(&Map<String, Value>) + Send + Sync + 'static {
        let store = self.state.store_handle();
        move |expected| assert_invocations(store.as_ref(), expected)
    }

    #[cfg(test)]
    pub(in crate::executor) fn bind_active_invocations_absence_assertion(
        &self,
    ) -> impl FnOnce() + 'static {
        let store = self.state.store_handle();
        move || {
            let observation =
                Observation::read(store.as_ref()).expect("read invocation checkpoint object");
            assert!(
                !observation.tree.contains_key(ACTIVE_INVOCATIONS),
                "active_invocations must be absent"
            );
        }
    }

    pub(in crate::executor) fn register_invocation(
        &self,
        execution: &str,
        stage: &str,
        stage_type: &str,
    ) -> Option<InvocationRegistration> {
        let (owner, observation) =
            match InvocationOwner::observe(self.state.store_handle(), self.id.as_str()) {
                Ok(owner) => owner,
                Err(error) => {
                    log::warn!(
                        "invocation registration run={} execution={}: {}",
                        self.id,
                        execution,
                        error
                    );
                    return None;
                }
            };
        let registration = InvocationRegistration {
            owner,
            execution: execution.into(),
            payload: serde_json::json!({"stage": stage, "stage_type": stage_type}),
        };
        let mut attempted = false;
        let result = registration.owner.commit(
            observation,
            Edit::Register {
                execution,
                payload: &registration.payload,
                attempted: &mut attempted,
            },
        );
        match result {
            Ok(()) => Some(registration),
            Err(error) => {
                log::warn!(
                    "invocation registration run={} execution={}: {}",
                    self.id,
                    execution,
                    error
                );
                attempted.then_some(registration)
            }
        }
    }

    pub(in crate::executor) fn clear_stale_active_invocations(&self) {
        if let Err(error) = InvocationOwner::reset(self.state.store_ref(), self.id.as_str()) {
            log::warn!("invocation stale reset run={}: {}", self.id, error);
        }
    }
}

impl InvocationRegistration {
    pub(in crate::executor) fn retire(self) {
        if let Err(error) = self.owner.mutate(Edit::Retire {
            execution: &self.execution,
            payload: &self.payload,
        }) {
            log::warn!(
                "invocation retirement run={} execution={}: {}",
                self.owner.id,
                self.execution,
                error
            );
        }
    }
}

impl TerminalOwner {
    pub(in crate::executor) fn clear_stale_active_invocations(&self) {
        if let Err(error) = InvocationOwner::reset(self.store.as_ref(), self.id.as_str()) {
            log::warn!("invocation stale reset run={}: {}", self.id, error);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::test_harness::GremlinBuilder;

    fn payload(stage: &str) -> Value {
        serde_json::json!({"stage": stage, "stage_type": "exec"})
    }

    #[test]
    fn concurrent_registrations_preserve_siblings() {
        let (_sandbox, worker) = GremlinBuilder::new([]).build();
        let backing = worker.state.store_handle();
        let id = worker.id.as_str();
        let barrier = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            for index in 0..8 {
                let (owner, observation) = InvocationOwner::observe(backing.clone(), id).unwrap();
                let barrier = &barrier;
                scope.spawn(move || {
                    let execution = format!("execution-{index}");
                    let payload = payload("pipeline/worker");
                    let mut attempted = false;
                    barrier.wait();
                    owner
                        .commit(
                            observation,
                            Edit::Register {
                                execution: &execution,
                                payload: &payload,
                                attempted: &mut attempted,
                            },
                        )
                        .unwrap();
                });
            }
        });
        let expected: Map<String, Value> = (0..8)
            .map(|index| (format!("execution-{index}"), payload("pipeline/worker")))
            .collect();
        assert_eq!(
            backing.read_checkpoint().unwrap().decode_object().unwrap()[ACTIVE_INVOCATIONS],
            Value::Object(expected)
        );
    }

    #[test]
    fn checked_edits_merge_siblings_but_never_retire_replacements_or_reset_new_work() {
        let (_sandbox, worker) = GremlinBuilder::new([]).build();
        let backing = worker.state.store_handle();
        let (owner, observed) =
            InvocationOwner::observe(backing.clone(), worker.id.as_str()).unwrap();
        let mut competing = observed.tree.clone();
        competing.insert(
            ACTIVE_INVOCATIONS.into(),
            serde_json::json!({"sibling": payload("sibling")}),
        );
        competing.insert("journal_boundary".into(), serde_json::json!({"bytes": 123}));
        assert_eq!(
            backing
                .replace_checkpoint(
                    observed.snapshot.version(),
                    &serde_json::to_vec(&competing).unwrap()
                )
                .unwrap(),
            CheckpointWrite::Applied
        );
        let own_payload = payload("worker");
        let mut attempted = false;
        owner
            .commit(
                observed,
                Edit::Register {
                    execution: "own",
                    payload: &own_payload,
                    attempted: &mut attempted,
                },
            )
            .unwrap();
        let tree = backing.read_checkpoint().unwrap().decode_object().unwrap();
        assert_eq!(
            tree[ACTIVE_INVOCATIONS],
            serde_json::json!({"sibling": payload("sibling"), "own": own_payload})
        );
        assert_eq!(tree["journal_boundary"], competing["journal_boundary"]);

        let (reset_owner, before_reset) =
            InvocationOwner::observe(backing.clone(), worker.id.as_str()).unwrap();
        let reset_map = before_reset.tree.get(ACTIVE_INVOCATIONS).cloned();
        let mut replacement = before_reset.tree.clone();
        replacement
            .get_mut(ACTIVE_INVOCATIONS)
            .unwrap()
            .as_object_mut()
            .unwrap()
            .insert("own".into(), payload("replacement"));
        assert_eq!(
            backing
                .replace_checkpoint(
                    before_reset.snapshot.version(),
                    &serde_json::to_vec(&replacement).unwrap()
                )
                .unwrap(),
            CheckpointWrite::Applied
        );
        assert!(reset_owner
            .commit(
                before_reset,
                Edit::Reset {
                    original: reset_map
                }
            )
            .is_err());
        assert!(owner
            .mutate(Edit::Retire {
                execution: "own",
                payload: &own_payload
            })
            .is_err());
        assert_eq!(
            backing.read_checkpoint().unwrap().decode_object().unwrap(),
            replacement
        );

        let snapshot = backing.read_checkpoint().unwrap();
        replacement.insert("attempt".into(), Value::Null);
        replacement
            .get_mut(ACTIVE_INVOCATIONS)
            .unwrap()
            .as_object_mut()
            .unwrap()
            .insert("own".into(), own_payload.clone());
        assert_eq!(
            backing
                .replace_checkpoint(
                    snapshot.version(),
                    &serde_json::to_vec(&replacement).unwrap()
                )
                .unwrap(),
            CheckpointWrite::Applied
        );
        assert!(owner
            .mutate(Edit::Retire {
                execution: "own",
                payload: &own_payload
            })
            .is_err());
        assert_eq!(
            backing.read_checkpoint().unwrap().decode_object().unwrap(),
            replacement
        );
    }
}
