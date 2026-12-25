//! Active invocation records in the checkpoint. Only version conflicts retry.

use super::checkpoint_edit::{edit_checkpoint, Change};
use super::{Gremlin, TerminalOwner, ACTIVE_INVOCATIONS};
use crate::executor::state::contracts::{StateError, StateStore};
use serde_json::{Map, Value};
use std::sync::Arc;

/// Non-cloneable authority to retire one exact invocation, including uncertain writes.
pub(in crate::executor) struct InvocationRegistration {
    store: Arc<dyn StateStore + Send + Sync>,
    id: String,
    execution: String,
    payload: Value,
}

fn register(
    store: Arc<dyn StateStore + Send + Sync>,
    id: &str,
    execution: &str,
    payload: Value,
) -> Option<InvocationRegistration> {
    // Set once a candidate may have been published; a definitive conflict rereads.
    let mut attempted = false;
    let result = edit_checkpoint(store.as_ref(), |tree| {
        attempted = false;
        let map = tree
            .entry(ACTIVE_INVOCATIONS)
            .or_insert_with(|| Value::Object(Map::new()));
        if !map.is_object() {
            *map = Value::Object(Map::new());
        }
        let map = map.as_object_mut().expect("object initialized");
        if map.contains_key(execution) {
            return Err(StateError::Other(
                "invocation execution ID is occupied".into(),
            ));
        }
        map.insert(execution.into(), payload.clone());
        attempted = true;
        Ok(Change::Write(()))
    });
    let registration = InvocationRegistration {
        store,
        id: id.into(),
        execution: execution.into(),
        payload,
    };
    match result {
        Ok(()) => Some(registration),
        Err(error) => {
            log::warn!("invocation registration run={id} execution={execution}: {error}");
            attempted.then_some(registration)
        }
    }
}

fn reset(store: &dyn StateStore, id: &str) {
    let result = edit_checkpoint(store, |tree| {
        Ok::<_, StateError>(match tree.remove(ACTIVE_INVOCATIONS) {
            Some(_) => Change::Write(()),
            None => Change::Keep(()),
        })
    });
    if let Err(error) = result {
        log::warn!("invocation stale reset run={id}: {error}");
    }
}

#[cfg(test)]
fn assert_invocations(store: &(impl StateStore + ?Sized), expected: &Map<String, Value>) {
    let tree = store.read_checkpoint().unwrap().decode_object().unwrap();
    let actual = tree
        .get(ACTIVE_INVOCATIONS)
        .and_then(Value::as_object)
        .expect("active_invocations must be a present object");
    assert_eq!(actual, expected, "persisted active invocations");
}

impl Gremlin {
    #[cfg(test)]
    pub(in crate::executor) fn assert_active_invocations(&self, expected: &Map<String, Value>) {
        assert_invocations(self.state.as_ref(), expected);
    }

    #[cfg(test)]
    pub(in crate::executor) fn bind_active_invocations_assertion(
        &self,
    ) -> impl Fn(&Map<String, Value>) + Send + Sync + 'static {
        let store = self.state.clone();
        move |expected| assert_invocations(store.as_ref(), expected)
    }

    #[cfg(test)]
    pub(in crate::executor) fn bind_active_invocations_absence_assertion(
        &self,
    ) -> impl FnOnce() + 'static {
        let store = self.state.clone();
        move || {
            let tree = store.read_checkpoint().unwrap().decode_object().unwrap();
            assert!(
                !tree.contains_key(ACTIVE_INVOCATIONS),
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
        register(
            self.state.clone(),
            self.id.as_str(),
            execution,
            serde_json::json!({"stage": stage, "stage_type": stage_type}),
        )
    }

    pub(in crate::executor) fn clear_stale_active_invocations(&self) {
        reset(self.state.as_ref(), self.id.as_str());
    }
}

impl InvocationRegistration {
    pub(in crate::executor) fn retire(self) {
        let result = edit_checkpoint(self.store.as_ref(), |tree| {
            let map = tree
                .get_mut(ACTIVE_INVOCATIONS)
                .and_then(Value::as_object_mut);
            Ok::<_, StateError>(match map {
                Some(map) if map.get(&self.execution) == Some(&self.payload) => {
                    map.remove(&self.execution);
                    Change::Write(())
                }
                _ => Change::Keep(()),
            })
        });
        if let Err(error) = result {
            log::warn!(
                "invocation retirement run={} execution={}: {}",
                self.id,
                self.execution,
                error
            );
        }
    }
}

impl TerminalOwner {
    pub(in crate::executor) fn clear_stale_active_invocations(&self) {
        reset(self.store.as_ref(), self.id.as_str());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::test_harness::GremlinBuilder;

    #[test]
    fn concurrent_registrations_preserve_siblings() {
        let (_sandbox, worker) = GremlinBuilder::new([]).build();
        let backing = worker.state.clone();
        let id = worker.id().as_str();
        let payload = serde_json::json!({"stage": "pipeline/worker", "stage_type": "exec"});
        let barrier = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            for index in 0..8 {
                let (backing, barrier, payload) = (backing.clone(), &barrier, payload.clone());
                scope.spawn(move || {
                    barrier.wait();
                    register(backing, id, &format!("execution-{index}"), payload).unwrap();
                });
            }
        });
        let expected: Map<String, Value> = (0..8)
            .map(|index| (format!("execution-{index}"), payload.clone()))
            .collect();
        assert_invocations(backing.as_ref(), &expected);
    }
}
