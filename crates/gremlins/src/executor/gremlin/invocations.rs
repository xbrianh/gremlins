//! Active invocation records in the checkpoint. Only version conflicts retry.

use super::checkpoint_edit::{edit_checkpoint, Change};
use super::{Gremlin, TerminalOwner, ACTIVE_INVOCATIONS};
use crate::executor::state::contracts::{StateError, StateStore};
use serde_json::{Map, Value};
use std::sync::Arc;

/// Non-cloneable authority to retire one exact invocation, including uncertain writes.
pub(in crate::executor) struct InvocationRegistration {
    entry: InvocationEntry,
    cleanup: InvocationCleanup,
}

struct InvocationEntry {
    store: Arc<dyn StateStore + Send + Sync>,
    id: String,
    execution: String,
    payload: Value,
}

async fn register(
    store: Arc<dyn StateStore + Send + Sync>,
    id: &str,
    execution: &str,
    payload: Value,
) -> Option<InvocationEntry> {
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
    })
    .await;
    let registration = InvocationEntry {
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

async fn reset(store: &dyn StateStore, id: &str) {
    let result = edit_checkpoint(store, |tree| {
        Ok::<_, StateError>(match tree.remove(ACTIVE_INVOCATIONS) {
            Some(_) => Change::Write(()),
            None => Change::Keep(()),
        })
    })
    .await;
    if let Err(error) = result {
        log::warn!("invocation stale reset run={id}: {error}");
    }
}

#[cfg(test)]
async fn assert_invocations(store: &(impl StateStore + ?Sized), expected: &Map<String, Value>) {
    let tree = store
        .read_checkpoint()
        .await
        .unwrap()
        .decode_object()
        .unwrap();
    let actual = tree
        .get(ACTIVE_INVOCATIONS)
        .and_then(Value::as_object)
        .expect("active_invocations must be a present object");
    assert_eq!(actual, expected, "persisted active invocations");
}

impl Gremlin {
    #[cfg(test)]
    pub(in crate::executor) async fn assert_active_invocations(
        &self,
        expected: &Map<String, Value>,
    ) {
        self.invocation_cleanup.drain().await;
        assert_invocations(self.state.as_ref(), expected).await;
    }

    #[cfg(test)]
    pub(in crate::executor) fn bind_active_invocations_assertion(
        &self,
    ) -> impl Fn(
        &Map<String, Value>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
           + Send
           + Sync
           + 'static {
        let store = self.state.clone();
        let cleanup = self.invocation_cleanup.clone();
        move |expected| {
            let expected = expected.clone();
            let store = store.clone();
            let cleanup = cleanup.clone();
            Box::pin(async move {
                cleanup.drain().await;
                assert_invocations(store.as_ref(), &expected).await;
            })
        }
    }

    #[cfg(test)]
    pub(in crate::executor) fn bind_active_invocations_absence_assertion(
        &self,
    ) -> impl FnOnce() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + 'static
    {
        let store = self.state.clone();
        move || {
            Box::pin(async move {
                let tree = store
                    .read_checkpoint()
                    .await
                    .unwrap()
                    .decode_object()
                    .unwrap();
                assert!(
                    !tree.contains_key(ACTIVE_INVOCATIONS),
                    "active_invocations must be absent"
                );
            })
        }
    }

    pub(in crate::executor) fn direct_run_cleanup(&self) -> impl Drop + Send + 'static {
        DirectRunCleanup {
            handle: tokio::runtime::Handle::current(),
            cleanup: self.invocation_cleanup.clone(),
        }
    }

    pub(in crate::executor) async fn register_invocation(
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
        .await
        .map(|entry| InvocationRegistration {
            entry,
            cleanup: self.invocation_cleanup.clone(),
        })
    }

    pub(in crate::executor) async fn clear_stale_active_invocations(&self) {
        reset(self.state.as_ref(), self.id.as_str()).await;
    }
}

impl InvocationRegistration {
    pub(in crate::executor) fn defer_close(self, callback: impl FnOnce() + Send + 'static) {
        self.cleanup.enqueue(self.entry, callback);
    }

    pub(in crate::executor) async fn close(self, callback: impl FnOnce() + Send + 'static) {
        self.cleanup.enqueue(self.entry, callback);
        self.cleanup.drain().await;
    }
}

impl InvocationEntry {
    async fn retire(&self) {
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
        })
        .await;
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
    pub(in crate::executor) async fn clear_stale_active_invocations(&self) {
        reset(self.store.as_ref(), self.id.as_str()).await;
    }
}

struct DirectRunCleanup {
    handle: tokio::runtime::Handle,
    cleanup: InvocationCleanup,
}

impl Drop for DirectRunCleanup {
    fn drop(&mut self) {
        let pending = !self.cleanup.inner.pending.lock().unwrap().is_empty();
        if pending {
            let cleanup = self.cleanup.clone();
            self.handle.spawn(async move { cleanup.drain().await });
        }
    }
}

/// Run-owned cancellation cleanup, driven by normal completion and terminal barriers.
#[derive(Clone, Default)]
pub(super) struct InvocationCleanup {
    inner: Arc<CleanupQueue>,
}

#[derive(Default)]
struct CleanupQueue {
    pending: std::sync::Mutex<std::collections::VecDeque<Arc<PendingRetirement>>>,
    draining: tokio::sync::Mutex<()>,
}

struct PendingRetirement {
    entry: InvocationEntry,
    closed: std::sync::Mutex<Option<Box<dyn FnOnce() + Send + 'static>>>,
}

impl InvocationCleanup {
    fn enqueue(&self, entry: InvocationEntry, closed: impl FnOnce() + Send + 'static) {
        self.inner
            .pending
            .lock()
            .unwrap()
            .push_back(Arc::new(PendingRetirement {
                entry,
                closed: std::sync::Mutex::new(Some(Box::new(closed))),
            }));
    }

    pub(super) async fn drain(&self) {
        let _draining = self.inner.draining.lock().await;
        loop {
            let next = self.inner.pending.lock().unwrap().front().cloned();
            let Some(next) = next else { break };
            // Keep the entry queued across the await so cancellation cannot lose it.
            next.entry.retire().await;
            self.inner.pending.lock().unwrap().pop_front();
            let closed = next.closed.lock().unwrap().take();
            if let Some(closed) = closed {
                closed();
            }
        }
    }
}
