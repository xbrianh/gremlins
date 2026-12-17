//! Global event bus.

use std::sync::OnceLock;

use super::{EventContext, EventKind};
use gremlins_magic_bus::{
    Bus, CorrId, DispatchEvent, ReceiverHalf, Subscriber, SubscriberRegistration,
};

// ---------------------------------------------------------------------------
// Global event bus
// ---------------------------------------------------------------------------

static BUS: OnceLock<Bus<EventKind>> = OnceLock::new();

/// A producer's captured correlation identity and descriptive context.
#[derive(Clone, Debug)]
pub(crate) struct EventRoute {
    pub(crate) corr_id: CorrId,
    pub(crate) context: EventContext,
}

impl EventRoute {
    pub(crate) fn new(corr_id: CorrId, context: EventContext) -> Self {
        Self { corr_id, context }
    }

    pub(crate) fn emit(&self, kind: EventKind) {
        emit_corr_event_with_context(&self.corr_id, self.context.clone(), kind);
    }

    pub(crate) async fn emit_async(&self, kind: EventKind) {
        emit_corr_event_async_with_context(&self.corr_id, self.context.clone(), kind).await;
    }

    /// Publish immediately; the returned future only waits for blocked delivery.
    pub(crate) fn emit_started(
        &self,
        kind: EventKind,
    ) -> impl std::future::Future<Output = ()> + '_ {
        use futures::FutureExt;

        let mut delivery = Box::pin(self.emit_async(kind));
        let complete = delivery.as_mut().now_or_never().is_some();
        async move {
            if !complete {
                delivery.await;
            }
        }
    }
}

/// Initialize the process-wide bus without starting any background tasks.
pub fn init_bus() -> &'static Bus<EventKind> {
    BUS.get_or_init(Bus::new)
}

/// Subscribe to all events on the bus with lag-tolerant delivery (replaces
/// the old broadcast-channel subscribe for the connection forwarder).
pub fn subscribe_all() -> (Subscriber<EventKind>, ReceiverHalf<EventKind>) {
    init_bus()
        .subscribe(SubscriberRegistration::lag_tolerant(CorrId::new(), 10_000))
        .expect("lag-tolerant subscription cannot fail")
}

/// Subscribe to a single gremlin's run-scoped events with lossless delivery.
pub fn subscribe_run(id: &str) -> (Subscriber<EventKind>, ReceiverHalf<EventKind>) {
    init_bus()
        .subscribe(SubscriberRegistration::lossless(CorrId::new().with_run(id)))
        .expect("lossless subscription cannot fail")
}

/// Subscribe to a single gremlin's run-scoped stream events with lag-tolerant
/// (broadcast) delivery. Drops events on overflow instead of buffering
/// unboundedly — appropriate for passive attachment viewers where a slow
/// consumer should not grow daemon memory.
pub fn subscribe_run_lag_tolerant(
    id: &str,
    capacity: usize,
) -> (Subscriber<EventKind>, ReceiverHalf<EventKind>) {
    init_bus()
        .subscribe(SubscriberRegistration::lag_tolerant(
            CorrId::new().with_run(id),
            capacity,
        ))
        .expect("lag-tolerant subscription cannot fail")
}

/// Subscribe to a single gremlin's run-scoped stream events with bounded,
/// backpressured delivery.
///
/// The chat turn is the sole consumer of a run's stream events. A bounded
/// buffer caps daemon memory for a runaway chat while an awaited send (see
/// [`emit_corr_event_async`]) applies backpressure to the agent loop instead
/// of dropping live stream events.
pub fn subscribe_run_backpressured(
    id: &str,
    bound: usize,
) -> (Subscriber<EventKind>, ReceiverHalf<EventKind>) {
    init_bus()
        .subscribe(SubscriberRegistration::backpressured(
            CorrId::new().with_run(id),
            bound,
        ))
        .expect("backpressured subscription cannot fail")
}

fn checked(corr_id: &CorrId, event: EventKind) -> DispatchEvent<EventKind> {
    debug_assert!(
        corr_id.run().is_some() || corr_id.daemon().is_some(),
        "emitted events require a run or daemon CorrId"
    );
    DispatchEvent::new(corr_id.clone(), event)
}

fn should_emit(corr_id: &CorrId, kind: &EventKind) -> bool {
    match (corr_id.run(), kind) {
        (Some(run), EventKind::LogLine { level, .. }) => super::run_log_level(run).allows(*level),
        _ => true,
    }
}

/// Emit at the producer with its captured correlation identity.
pub fn emit_corr_event(corr_id: &CorrId, event: EventKind) {
    if !should_emit(corr_id, &event) {
        return;
    }
    let event = checked(corr_id, event);
    init_bus().emit(event);
}

/// Emit with descriptive context and the producer's captured correlation identity.
pub fn emit_corr_event_with_context(corr_id: &CorrId, context: EventContext, kind: EventKind) {
    if !should_emit(corr_id, &kind) {
        return;
    }
    let event = checked(corr_id, kind).with_context(context);
    init_bus().emit(event);
}

/// Await delivery with descriptive context and the producer's captured identity.
pub async fn emit_corr_event_async_with_context(
    corr_id: &CorrId,
    context: EventContext,
    kind: EventKind,
) {
    if !should_emit(corr_id, &kind) {
        return;
    }
    let event = checked(corr_id, kind).with_context(context);
    init_bus().emit_async(event).await;
}

/// Await delivery using the producer's captured correlation identity.
pub async fn emit_corr_event_async(corr_id: &CorrId, event: EventKind) {
    if !should_emit(corr_id, &event) {
        return;
    }
    let event = checked(corr_id, event);
    init_bus().emit_async(event).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::Recv;

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "emitted events require a run or daemon CorrId")]
    fn route_preserves_run_identity_assertion() {
        EventRoute::new(CorrId::new(), EventContext::default()).emit(EventKind::LogLine {
            level: crate::events::LogLevel::Info,
            line: String::new(),
        });
    }

    #[test]
    fn checked_accepts_daemon_identity() {
        let corr_id = CorrId::new().with_daemon("logging");
        let event = checked(
            &corr_id,
            EventKind::LogLine {
                level: crate::events::LogLevel::Info,
                line: "daemon diagnostic".into(),
            },
        );
        assert_eq!(event.corr_id(), &corr_id);
    }

    #[tokio::test]
    async fn emit_helpers_preserve_context_and_default_legacy_events() {
        let corr_id = CorrId::new()
            .with_run("context-emit-helpers")
            .with_stage("implement")
            .with_stage_run_id("context-invocation");
        let (_subscription, mut events) = subscribe_run(corr_id.run().unwrap());
        let context = EventContext {
            model: Some("provider/model".into()),
            task_kind: Some("implement".into()),
        };
        let kind = || EventKind::LogLine {
            level: crate::events::LogLevel::Info,
            line: "context test".into(),
        };
        let route = EventRoute::new(corr_id.clone(), context.clone());
        route.emit(kind());
        route.emit_async(kind()).await;
        emit_corr_event_with_context(&corr_id, context.clone(), kind());
        emit_corr_event_async_with_context(&corr_id, context.clone(), kind()).await;
        emit_corr_event(&corr_id, kind());
        emit_corr_event_async(&corr_id, kind()).await;

        let mut previous_seq = 0;
        for expected in [
            context.clone(),
            context.clone(),
            context.clone(),
            context,
            EventContext::default(),
            EventContext::default(),
        ] {
            let received = tokio::time::timeout(std::time::Duration::from_secs(5), events.recv())
                .await
                .unwrap();
            let Recv::Event(event) = received else {
                panic!("expected emitted event, got {received:?}");
            };
            assert_eq!(event.corr_id(), &corr_id);
            assert_eq!(event.context(), &expected);
            match event.kind() {
                EventKind::LogLine { line, .. } => {
                    assert_eq!(line, "context test");
                }
                other => panic!("expected LogLine, got {other:?}"),
            }
            assert!(event.seq() > previous_seq);
            previous_seq = event.seq();
        }
    }
}
