//! Global event bus.

use std::sync::OnceLock;

use super::EventKind;
use gremlins_magic_bus::{
    Bus, CorrId, DispatchEvent, ReceiverHalf, Subscriber, SubscriberRegistration,
};

// ---------------------------------------------------------------------------
// Global event bus
// ---------------------------------------------------------------------------

static BUS: OnceLock<Bus<EventKind>> = OnceLock::new();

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
        corr_id.run().is_some(),
        "emitted events require a run CorrId"
    );
    DispatchEvent::new(corr_id.clone(), event)
}

/// Emit at the producer with its captured correlation identity.
pub fn emit_corr_event(corr_id: &CorrId, event: EventKind) {
    let event = checked(corr_id, event);
    init_bus().emit(event);
}

/// Await delivery using the producer's captured correlation identity.
pub async fn emit_corr_event_async(corr_id: &CorrId, event: EventKind) {
    let event = checked(corr_id, event);
    init_bus().emit_async(event).await;
}
