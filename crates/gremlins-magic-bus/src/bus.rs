//! Magic bus: a domain-agnostic fan-out event registry.
//!
//! The bus knows nothing about gremlin event kinds. It routes
//! [`DispatchEvent<P>`] values to subscribers based on segment-aware
//! [`CorrId`] prefix matching, using the delivery primitive implied by each
//! subscriber's [`DeliveryPolicy`].
//!
//! Registration, routing, and nonblocking delivery share one mutex.
//! Bounded channel capacity waits happen after unlocking. See the canonical [stage-type documentation](crate::corr_id#stage-type)
//! for correlation metadata semantics.

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll};

use futures::future::join_all;

use crate::subscriber::SubscriberMailbox;
use crate::{
    CorrId, DispatchEvent, ReceiverHalf, Subscriber, SubscriberError, SubscriberRegistration,
};

/// A fan-out registry keyed by correlation-id prefixes.
pub struct Bus<P> {
    state: Arc<Mutex<BusState<P>>>,
    next_id: AtomicU64,
}

type EventPredicate<P> = Box<dyn Fn(&DispatchEvent<P>) -> bool + Send + Sync>;

struct Subscription<P> {
    id: u64,
    prefix: CorrId,
    mailbox: SubscriberMailbox<P>,
    predicate: EventPredicate<P>,
}

impl<P> Subscription<P> {
    fn matches(&self, event: &DispatchEvent<P>) -> bool {
        event.corr_id().matches_prefix(&self.prefix) && (self.predicate)(event)
    }
}

struct BusState<P> {
    subscribers: Vec<Subscription<P>>,
    last_seq: u64,
}

impl<P> BusState<P> {
    fn stamp(&mut self, event: &mut DispatchEvent<P>) {
        self.last_seq = self
            .last_seq
            .checked_add(1)
            .expect("bus sequence exhausted");
        event.set_seq(self.last_seq);
    }

    // Return ownership so filters and mailboxes are destroyed after unlocking.
    fn remove(&mut self, id: u64) -> Option<Subscription<P>> {
        let index = self.subscribers.iter().position(|entry| entry.id == id)?;
        Some(self.subscribers.remove(index))
    }
}

/// A non-owning link used only to unregister a subscriber on drop.
#[derive(Debug)]
pub(crate) struct RegistryLink<P> {
    state: Weak<Mutex<BusState<P>>>,
}

impl<P> RegistryLink<P> {
    pub(crate) fn unregister(&self, id: u64) {
        if let Some(state) = self.state.upgrade() {
            let removed = state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(id);
            drop(removed);
        }
    }
}

impl<P: Clone + Send + 'static> Default for Bus<P> {
    fn default() -> Self {
        Self::new()
    }
}

impl<P: Clone + Send + 'static> Bus<P> {
    /// Construct a live-only fan-out registry. Late subscribers receive no replay.
    pub fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(BusState {
                subscribers: Vec::new(),
                last_seq: 0,
            })),
            next_id: AtomicU64::new(1),
        }
    }

    /// Register a subscriber and receive its receiver half.
    /// Keep the subscriber handle alive while receiving; dropping it unregisters it.
    pub fn subscribe(
        &self,
        registration: SubscriberRegistration,
    ) -> Result<(Subscriber<P>, ReceiverHalf<P>), SubscriberError> {
        self.subscribe_filtered(registration, |_| true)
    }

    /// Register one mailbox for events matching both the prefix and predicate.
    ///
    /// The predicate runs under the bus state mutex during live routing.
    /// It must be cheap, nonblocking, and must not re-enter the bus. Direct
    /// `Subscriber::send` calls bypass this filter.
    pub fn subscribe_filtered(
        &self,
        registration: SubscriberRegistration,
        predicate: impl Fn(&DispatchEvent<P>) -> bool + Send + Sync + 'static,
    ) -> Result<(Subscriber<P>, ReceiverHalf<P>), SubscriberError> {
        let prefix = registration.prefix().clone();
        let policy = registration.policy();
        let (mailbox, receiver) = SubscriberMailbox::for_policy(policy)?;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let subscriber = Subscriber::new(
            id,
            prefix.clone(),
            mailbox.clone(),
            Some(RegistryLink {
                state: Arc::downgrade(&self.state),
            }),
        );

        self.state
            .lock()
            .expect("bus state poisoned")
            .subscribers
            .push(Subscription {
                id,
                prefix,
                mailbox,
                predicate: Box::new(predicate),
            });

        Ok((subscriber, receiver))
    }

    /// Remove a subscriber by its handle. Idempotent (no-op if already gone).
    ///
    /// This stops bus routing. The handle still supports direct sends; drop it
    /// to close the receiver once buffered and in-flight deliveries drain.
    pub fn unsubscribe(&self, subscriber: &Subscriber<P>) {
        let id = subscriber.id();
        let removed = self.state.lock().expect("bus state poisoned").remove(id);
        drop(removed);
    }

    /// Assign a bus-local sequence under the routing lock, even without matches.
    /// Every matching subscriber receives the same sequence and context.
    /// Fan out synchronously. Never blocks; backpressured subscribers drop
    /// events when full. This is the path for log-shaped records.
    pub fn emit(&self, mut event: DispatchEvent<P>) {
        let mut state = self.state.lock().expect("bus state poisoned");
        state.stamp(&mut event);
        for subscription in &state.subscribers {
            if subscription.matches(&event) {
                subscription.mailbox.try_send(event.clone());
            }
        }
    }

    /// Fan out asynchronously, awaiting capacity on backpressured subscribers.
    ///
    /// Nonbackpressured delivery happens under the state mutex. Bounded
    /// capacity reservations are first polled under that same mutex to enter
    /// Tokio's FIFO waiter queue in emission order, then awaited concurrently.
    /// FIFO reservations prevent capacity-wait overtaking, but concurrently
    /// resumed tasks can send out of order when multiple permits are available.
    /// Cancellation can drop pending bounded deliveries.
    /// Direct `Subscriber::send` calls bypass this bus ordering contract.
    pub async fn emit_async(&self, mut event: DispatchEvent<P>) {
        let pending = {
            let mut state = self.state.lock().expect("bus state poisoned");
            state.stamp(&mut event);
            let mut pending = Vec::new();
            let waker = futures::task::noop_waker();
            let mut cx = Context::from_waker(&waker);
            for subscription in &state.subscribers {
                if !subscription.matches(&event) {
                    continue;
                }
                let mailbox = &subscription.mailbox;
                if let SubscriberMailbox::Backpressured(tx) = mailbox {
                    let mut reservation = Box::pin(tx.clone().reserve_owned());
                    match reservation.as_mut().poll(&mut cx) {
                        Poll::Ready(Ok(permit)) => {
                            permit.send(event.clone());
                        }
                        Poll::Ready(Err(_)) => {}
                        Poll::Pending => pending.push(reservation),
                    }
                } else {
                    mailbox.try_send(event.clone());
                }
            }
            pending
        };
        join_all(pending.into_iter().map(|reservation| {
            let event = event.clone();
            async move {
                if let Ok(permit) = reservation.await {
                    permit.send(event);
                }
            }
        }))
        .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Recv, TryRecvError};

    #[derive(Clone, Debug, PartialEq)]
    struct Payload(u64);

    fn assert_same(actual: &DispatchEvent<Payload>, expected: &DispatchEvent<Payload>) {
        assert_eq!(actual.corr_id(), expected.corr_id());
        assert_eq!(actual.kind(), expected.kind());
        assert_eq!(actual.ts().monotonic(), expected.ts().monotonic());
        assert_eq!(actual.ts().wall(), expected.ts().wall());
    }

    #[tokio::test]
    async fn producer_stage_type_survives_live_prefix_routing() {
        let bus = Bus::new();
        let base = CorrId::new()
            .with_run("parent.child")
            .with_stage("build")
            .with_stage_run_id("exec");
        // Ordinary payloads need no invocation boundaries. Metadata is per event:
        // a later event with the same identity must not inherit a stage type.
        let events = [
            DispatchEvent::new(base.clone().with_stage_type("shell"), Payload(0)),
            DispatchEvent::new(base.clone().with_stage_type("other"), Payload(0)),
            DispatchEvent::new(base, Payload(0)),
        ];
        let prefix = CorrId::new().with_run("parent").with_stage("build");
        let (_all_subscriber, mut all) = bus
            .subscribe(SubscriberRegistration::lossless(prefix.clone()))
            .unwrap();
        let (_shell_subscriber, mut shell) = bus
            .subscribe(SubscriberRegistration::lossless(
                prefix.with_stage_type("shell"),
            ))
            .unwrap();
        for asynchronous in [false, true] {
            for event in &events {
                if asynchronous {
                    bus.emit_async(event.clone()).await;
                } else {
                    bus.emit(event.clone());
                }
            }
            for expected in &events {
                assert_same(&all.try_recv().unwrap(), expected);
            }
            assert_same(&shell.try_recv().unwrap(), &events[0]);
            assert!(matches!(all.try_recv(), Err(TryRecvError::Empty)));
            assert!(matches!(shell.try_recv(), Err(TryRecvError::Empty)));
        }
    }

    #[tokio::test]
    async fn late_subscription_no_replay_preserves_envelopes_and_filter_scope() {
        for lag_tolerant in [false, true] {
            let bus = Bus::new();
            let base = CorrId::new()
                .with_run("parent")
                .with_stage("build")
                .with_stage_run_id("exec");
            let ids = [
                base.clone(),
                CorrId::new()
                    .with_run("parent.child")
                    .with_stage("build")
                    .with_stage_run_id("exec"),
                base.clone().with_run("parentish"),
                base.clone().with_stage("test"),
                base.clone().with_stage_run_id("exec:child"),
                CorrId::new(),
            ];
            let events: Vec<_> = ids
                .into_iter()
                .enumerate()
                .map(|(i, id)| DispatchEvent::new(id, Payload(i as u64)))
                .collect();
            for (i, event) in events.iter().enumerate() {
                if i % 2 == 0 {
                    bus.emit(event.clone());
                } else {
                    bus.emit_async(event.clone()).await;
                }
            }
            let registration = if lag_tolerant {
                SubscriberRegistration::lag_tolerant(base, 32)
            } else {
                SubscriberRegistration::lossless(base)
            };
            let (_subscriber, mut rx) = bus.subscribe(registration.clone()).unwrap();
            assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
            for asynchronous in [false, true] {
                for event in &events {
                    if asynchronous {
                        bus.emit_async(event.clone()).await;
                    } else {
                        bus.emit(event.clone());
                    }
                }
                // Only the first two match: parent and parent.child share the exact
                // build/exec stage identity. parentish is not a run descendant;
                // test and exec:child differ from the exact stage/stage-run filters,
                // and the unscoped event has no matching run.
                for expected in &events[..2] {
                    assert_same(&rx.try_recv().unwrap(), expected);
                }
                assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
            }
            let (_late_subscriber, mut late) = bus.subscribe(registration).unwrap();
            assert!(matches!(late.try_recv(), Err(TryRecvError::Empty)));
        }
    }

    #[tokio::test]
    async fn pending_bounded_send_does_not_delay_live_or_replay_to_late_subscribers() {
        for lag_tolerant in [false, true] {
            let bus = Bus::new();
            let id = CorrId::new().with_run("X");
            let (_bounded_subscriber, mut bounded) = bus
                .subscribe(SubscriberRegistration::backpressured(id.clone(), 1))
                .unwrap();
            let registration = if lag_tolerant {
                SubscriberRegistration::lag_tolerant(id.clone(), 32)
            } else {
                SubscriberRegistration::lossless(id.clone())
            };
            let (_live_subscriber, mut live) = bus.subscribe(registration.clone()).unwrap();
            let events: Vec<_> = (0..4)
                .map(|i| DispatchEvent::new(id.clone(), Payload(i)))
                .collect();
            bus.emit(events[0].clone());
            let mut pending = Box::pin(bus.emit_async(events[1].clone()));
            assert!(matches!(futures::poll!(&mut pending), Poll::Pending));
            // Nonbounded delivery finishes on the first poll, before capacity is freed.
            for expected in &events[..2] {
                assert_same(&live.try_recv().unwrap(), expected);
            }
            assert!(matches!(live.try_recv(), Err(TryRecvError::Empty)));
            let (_future_subscriber, mut future) = bus.subscribe(registration.clone()).unwrap();
            assert!(matches!(future.try_recv(), Err(TryRecvError::Empty)));
            bus.emit(events[2].clone());
            let mut later = Box::pin(bus.emit_async(events[3].clone()));
            assert!(matches!(futures::poll!(&mut later), Poll::Pending));
            for expected in &events[2..] {
                assert_same(&live.try_recv().unwrap(), expected);
                assert_same(&future.try_recv().unwrap(), expected);
            }
            assert!(matches!(live.try_recv(), Err(TryRecvError::Empty)));
            assert!(matches!(future.try_recv(), Err(TryRecvError::Empty)));
            assert_same(&bounded.try_recv().unwrap(), &events[0]);
            pending.await;
            let delivered = bounded.try_recv().unwrap();
            assert_same(&delivered, &events[1]);
            later.await;
            assert_same(&bounded.try_recv().unwrap(), &events[3]);
            // The synchronous send while full was dropped; pending sends kept FIFO order.
            assert!(matches!(bounded.try_recv(), Err(TryRecvError::Empty)));
            assert!(matches!(live.try_recv(), Err(TryRecvError::Empty)));
            assert!(matches!(future.try_recv(), Err(TryRecvError::Empty)));
            let (_late_subscriber, mut late) = bus.subscribe(registration).unwrap();
            assert!(matches!(late.try_recv(), Err(TryRecvError::Empty)));
        }
    }

    #[tokio::test]
    async fn emits_only_to_matching_prefixes() {
        let bus: Bus<Payload> = Bus::new();
        let (_subscriber_a, mut rx_a) = bus
            .subscribe(SubscriberRegistration::lossless(
                CorrId::new().with_run("X").with_stage("a"),
            ))
            .expect("lossless subscription cannot fail");
        let (_subscriber_b, mut rx_b) = bus
            .subscribe(SubscriberRegistration::lossless(
                CorrId::new().with_run("X").with_stage("b"),
            ))
            .expect("lossless subscription cannot fail");

        bus.emit(DispatchEvent::new(
            CorrId::new().with_run("X").with_stage("a").with_turn(1),
            Payload(42),
        ));

        match rx_a.recv().await {
            Recv::Event(received) => assert_eq!(received.kind(), &Payload(42)),
            other => panic!("subscriber a should receive an event, got {other:?}"),
        }

        assert!(
            matches!(rx_b.try_recv(), Err(TryRecvError::Empty)),
            "subscriber b must not receive the event"
        );
    }

    #[tokio::test]
    async fn run_routing_uses_only_dot_boundaries_and_keeps_colons_opaque() {
        for asynchronous in [false, true] {
            for policy in 0..3 {
                let bus = Bus::new();
                let mut subscriptions: Vec<_> = ["parent", "parent:child", "parent.child"]
                    .into_iter()
                    .map(|run| {
                        let prefix = CorrId::new().with_run(run);
                        let registration = match policy {
                            0 => SubscriberRegistration::lossless(prefix),
                            1 => SubscriberRegistration::backpressured(prefix, 16),
                            _ => SubscriberRegistration::lag_tolerant(prefix, 16),
                        };
                        bus.subscribe(registration).unwrap()
                    })
                    .collect();
                let runs = [
                    "parent",
                    "parent.child",
                    "parent.child.grand",
                    "parent:child",
                    "parent:child.grand",
                    "parent:child:grand",
                    "parentish",
                    "parent.child:grand",
                    "parent:childish",
                ];
                for (index, run) in runs.into_iter().enumerate() {
                    let event =
                        DispatchEvent::new(CorrId::new().with_run(run), Payload(index as u64));
                    if asynchronous {
                        bus.emit_async(event).await;
                    } else {
                        bus.emit(event);
                    }
                }
                // Colons are literal: exact colon values and their dot descendants
                // route, but neither colon extensions nor partial values do.
                let expected: &[&[u64]] = &[&[0, 1, 2, 7], &[3, 4], &[1, 2]];
                for ((_, rx), expected) in subscriptions.iter_mut().zip(expected) {
                    for value in *expected {
                        assert_eq!(rx.try_recv().unwrap().kind(), &Payload(*value));
                    }
                    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
                }
            }
        }
    }

    #[tokio::test]
    async fn stage_run_filters_route_exactly_without_changing_run_filters() {
        for asynchronous in [false, true] {
            let bus: Bus<Payload> = Bus::new();
            let prefixes = [
                CorrId::new(),
                CorrId::new().with_run("parent"),
                CorrId::new().with_stage_run_id("exec"),
                CorrId::new().with_run("parent").with_stage_run_id("exec"),
                CorrId::new().with_run("other").with_stage_run_id("exec"),
            ];
            let mut subscriptions: Vec<_> = prefixes
                .into_iter()
                .map(|prefix| {
                    bus.subscribe(SubscriberRegistration::lossless(prefix))
                        .unwrap()
                })
                .collect();
            let base = CorrId::new().with_run("parent.child").with_stage("build");
            let events = [
                base.clone().with_stage_run_id("exec"),
                base.clone().with_stage_run_id("exec:child"),
                base.clone().with_stage_run_id("exec-longer"),
                base.clone().with_stage_run_id("other"),
                base,
            ];
            for (index, corr_id) in events.into_iter().enumerate() {
                let event = DispatchEvent::new(corr_id, Payload(index as u64));
                if asynchronous {
                    bus.emit_async(event).await;
                } else {
                    bus.emit(event);
                }
            }
            let expected: &[&[u64]] = &[&[0, 1, 2, 3, 4], &[0, 1, 2, 3, 4], &[0], &[0], &[]];
            for ((_, rx), expected) in subscriptions.iter_mut().zip(expected) {
                for value in *expected {
                    assert_eq!(rx.try_recv().unwrap().kind(), &Payload(*value));
                }
                assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
            }
        }
    }

    #[tokio::test]
    async fn emit_async_delivers_to_lossless_subscribers() {
        let bus: Bus<Payload> = Bus::new();
        let (_subscriber, mut rx) = bus
            .subscribe(SubscriberRegistration::lossless(
                CorrId::new().with_run("X"),
            ))
            .expect("lossless subscription cannot fail");

        bus.emit_async(DispatchEvent::new(
            CorrId::new().with_run("X").with_tool("call_0"),
            Payload(7),
        ))
        .await;

        match rx.recv().await {
            Recv::Event(received) => assert_eq!(received.kind(), &Payload(7)),
            other => panic!("subscriber should receive an event, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn lag_tolerant_receivers_report_lagged_events() {
        let bus: Bus<Payload> = Bus::new();
        let (_subscriber, mut rx) = bus
            .subscribe(SubscriberRegistration::lag_tolerant(CorrId::new(), 1))
            .expect("lag-tolerant subscription cannot fail");

        bus.emit(DispatchEvent::new(CorrId::new().with_run("X"), Payload(1)));
        bus.emit(DispatchEvent::new(CorrId::new().with_run("X"), Payload(2)));
        bus.emit(DispatchEvent::new(CorrId::new().with_run("X"), Payload(3)));

        // The first poll reports how many events were skipped, so the
        // subscriber knows to resync; the next poll yields the newest value.
        match rx.recv().await {
            Recv::Lagged(skipped) => assert!(skipped > 0),
            other => panic!("expected a lagged report, got {other:?}"),
        }
        match rx.recv().await {
            Recv::Event(received) => assert_eq!(received.kind().0, 3),
            other => panic!("expected the latest event, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn sync_emit_drops_when_backpressured_full() {
        let bus: Bus<Payload> = Bus::new();
        let (_subscriber, mut rx) = bus
            .subscribe(SubscriberRegistration::backpressured(
                CorrId::new().with_run("X"),
                1,
            ))
            .expect("backpressured subscription cannot fail");

        bus.emit(DispatchEvent::new(CorrId::new().with_run("X"), Payload(1)));
        bus.emit(DispatchEvent::new(CorrId::new().with_run("X"), Payload(2)));

        match rx.recv().await {
            Recv::Event(received) => assert_eq!(received.kind().0, 1),
            other => panic!("expected the first event, got {other:?}"),
        }
        assert!(
            matches!(rx.try_recv(), Err(TryRecvError::Empty)),
            "the full channel must have dropped the second sync emit"
        );
    }

    #[tokio::test]
    async fn emit_async_awaits_backpressure_capacity() {
        let bus: Bus<Payload> = Bus::new();
        let (_subscriber, mut rx) = bus
            .subscribe(SubscriberRegistration::backpressured(
                CorrId::new().with_run("X"),
                1,
            ))
            .expect("backpressured subscription cannot fail");

        bus.emit(DispatchEvent::new(CorrId::new().with_run("X"), Payload(1)));

        let bus = std::sync::Arc::new(bus);
        let delivery = {
            let bus = std::sync::Arc::clone(&bus);
            tokio::spawn(async move {
                bus.emit_async(DispatchEvent::new(CorrId::new().with_run("X"), Payload(2)))
                    .await;
            })
        };

        // Give the spawned emit_async a chance to attempt delivery. With the
        // bounded channel full, it must wait for capacity rather than drop.
        tokio::task::yield_now().await;
        assert_eq!(rx.try_recv().expect("first event is buffered").kind().0, 1);
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));

        // Consuming the first event frees capacity, so emit_async completes.
        let second = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .expect("emit_async should deliver once capacity is freed");
        match second {
            Recv::Event(received) => assert_eq!(received.kind().0, 2),
            other => panic!("expected the second event, got {other:?}"),
        }

        delivery.await.expect("spawned emit_async should complete");
    }
}
