use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;
use std::time::Duration;

use gremlins_magic_bus::{Bus, CorrId, DispatchEvent, SubscriberRegistration, TryRecvError};

#[test]
fn removing_filter_can_drop_another_subscriber() {
    for explicit in [false, true] {
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let bus = Bus::<u8>::new();
            let (nested, mut nested_rx) = bus
                .subscribe(SubscriberRegistration::lossless(CorrId::new()))
                .unwrap();
            let (outer, _rx) = bus
                .subscribe_filtered(SubscriberRegistration::lossless(CorrId::new()), move |_| {
                    let _ = nested.id();
                    true
                })
                .unwrap();
            if explicit {
                bus.unsubscribe(&outer);
            }
            drop(outer);
            assert!(matches!(nested_rx.try_recv(), Err(TryRecvError::Closed)));
            done_tx.send(()).unwrap();
        });
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("filter cleanup must not deadlock while dropping a nested subscriber");
    }
}

#[test]
fn subscriber_does_not_keep_registry_or_filter_alive_after_bus_drop() {
    let bus = Bus::<u8>::new();
    let lifetime = Arc::new(());
    let weak = Arc::downgrade(&lifetime);
    let (subscriber, mut rx) = bus
        .subscribe_filtered(SubscriberRegistration::lossless(CorrId::new()), move |_| {
            let _ = &lifetime;
            true
        })
        .unwrap();
    assert!(weak.upgrade().is_some());

    drop(bus);
    assert!(
        weak.upgrade().is_none(),
        "subscriber must not retain registry"
    );
    drop(subscriber);
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Closed)));
}

#[test]
fn unregister_releases_filter_before_handle_drop() {
    for explicit in [false, true] {
        let bus = Bus::<u8>::new();
        let lifetime = Arc::new(());
        let weak = Arc::downgrade(&lifetime);
        let (subscriber, mut rx) = bus
            .subscribe_filtered(SubscriberRegistration::lossless(CorrId::new()), move |_| {
                let _ = &lifetime;
                true
            })
            .unwrap();
        assert!(weak.upgrade().is_some());

        if explicit {
            bus.unsubscribe(&subscriber);
            assert!(weak.upgrade().is_none());
            bus.unsubscribe(&subscriber);
        }
        drop(subscriber);
        assert!(weak.upgrade().is_none(), "unregister must release filter");
        bus.emit(DispatchEvent::new(CorrId::new(), 2));
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Closed)));
    }
}

#[test]
fn subscriber_drop_recovers_poisoned_state_during_unwinding() {
    let bus = Arc::new(Bus::<u8>::new());
    let emitting_bus = Arc::clone(&bus);
    let result = std::thread::spawn(move || {
        let (_subscriber, _rx) = emitting_bus
            .subscribe_filtered(SubscriberRegistration::lossless(CorrId::new()), |_| {
                panic!("filter panic poisons the registry")
            })
            .unwrap();
        emitting_bus.emit(DispatchEvent::new(CorrId::new(), 1));
    })
    .join();
    assert!(result.is_err(), "the original filter panic must propagate");
    assert!(catch_unwind(AssertUnwindSafe(|| drop(bus))).is_ok());
}
