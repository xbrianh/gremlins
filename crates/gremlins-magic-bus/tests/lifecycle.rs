use std::time::Duration;

use gremlins_magic_bus::{
    Bus, CorrId, DeliveryPolicy, DispatchEvent, ReceiverHalf, Recv, SubscriberRegistration,
    TryRecvError,
};

fn policies() -> [DeliveryPolicy; 3] {
    [
        DeliveryPolicy::Lossless,
        DeliveryPolicy::Backpressured { bound: 4 },
        DeliveryPolicy::LagTolerant { capacity: 4 },
    ]
}

fn event(payload: u8) -> DispatchEvent<u8> {
    DispatchEvent::new(CorrId::new(), payload)
}

async fn receive(rx: &mut ReceiverHalf<u8>) -> Recv<u8> {
    tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("receiver must not hang")
}

#[tokio::test]
async fn dropping_subscriber_drains_buffer_then_closes_for_all_policies() {
    for policy in policies() {
        // Exercise both receive APIs independently against a closed mailbox.
        for nonblocking in [false, true] {
            let bus = Bus::new();
            let (subscriber, mut rx) = bus
                .subscribe(SubscriberRegistration::new(CorrId::new(), policy))
                .unwrap();
            bus.emit(event(1));
            bus.emit(event(2));
            drop(subscriber);
            bus.emit(event(3));

            for expected in [1, 2] {
                let actual = if nonblocking {
                    rx.try_recv().expect("buffered event survives handle drop")
                } else {
                    let Recv::Event(actual) = receive(&mut rx).await else {
                        panic!("expected buffered event for {policy:?}")
                    };
                    actual
                };
                assert_eq!(*actual.kind(), expected, "{policy:?}");
            }
            assert!(matches!(rx.try_recv(), Err(TryRecvError::Closed)));
            assert!(matches!(receive(&mut rx).await, Recv::Closed));
        }
    }
}

#[tokio::test]
async fn dropping_bus_before_subscriber_is_safe_for_all_policies() {
    for policy in policies() {
        let bus = Bus::new();
        let (subscriber, mut rx) = bus
            .subscribe(SubscriberRegistration::new(CorrId::new(), policy))
            .unwrap();
        bus.emit(event(1));
        drop(bus);

        assert_eq!(*rx.try_recv().expect("buffered event").kind(), 1);
        // The handle retains its own mailbox even after the registry is gone.
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
        drop(subscriber);
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Closed)));
        assert!(matches!(receive(&mut rx).await, Recv::Closed));
    }
}

#[tokio::test]
async fn unsubscribe_then_drop_is_idempotent_for_all_policies() {
    for policy in policies() {
        let bus = Bus::new();
        let (subscriber, mut rx) = bus
            .subscribe(SubscriberRegistration::new(CorrId::new(), policy))
            .unwrap();
        bus.emit(event(1));
        bus.unsubscribe(&subscriber);
        bus.unsubscribe(&subscriber);
        bus.emit(event(2));

        assert_eq!(*rx.try_recv().expect("buffered event").kind(), 1);
        // Unsubscription removes routing, not the handle's mailbox ownership.
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
        drop(subscriber);
        bus.emit(event(3));
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Closed)));
        assert!(matches!(receive(&mut rx).await, Recv::Closed));
    }
}

#[tokio::test]
async fn pending_bounded_delivery_can_finish_after_subscriber_drop() {
    let bus = Bus::new();
    let (subscriber, mut rx) = bus
        .subscribe(SubscriberRegistration::backpressured(CorrId::new(), 1))
        .unwrap();
    bus.emit(event(1));
    let pending = bus.emit_async(event(2));
    tokio::pin!(pending);
    assert!(futures::poll!(pending.as_mut()).is_pending());

    drop(subscriber);
    bus.emit(event(3));
    assert_eq!(*rx.try_recv().expect("first buffered event").kind(), 1);
    // The already-started reservation retains a sender until it completes.
    tokio::time::timeout(Duration::from_secs(1), pending)
        .await
        .expect("pending delivery must finish once capacity is available");
    let Recv::Event(actual) = receive(&mut rx).await else {
        panic!("expected in-flight event")
    };
    assert_eq!(*actual.kind(), 2);
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Closed)));
    assert!(matches!(receive(&mut rx).await, Recv::Closed));
}
