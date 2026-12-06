use std::sync::Arc;

use gremlins_magic_bus::{
    Bus, CorrId, DispatchEvent, EventContext, ReceiverHalf, SubscriberRegistration, Timestamp,
    TryRecvError,
};

fn event(value: usize) -> DispatchEvent<usize> {
    DispatchEvent::new(CorrId::new().with_run("run"), value).with_context(EventContext {
        model: Some("model".into()),
        task_kind: Some("task".into()),
    })
}

fn take(rx: &mut ReceiverHalf<usize>) -> DispatchEvent<usize> {
    rx.try_recv().unwrap()
}

#[test]
fn constructors_default_context_and_sequence_and_builder_preserves_envelope() {
    let ts = Timestamp::now();
    for original in [
        DispatchEvent::new(CorrId::new().with_run("run"), 7),
        DispatchEvent::with_timestamp(CorrId::new().with_run("run"), 7, ts),
    ] {
        assert_eq!(original.context(), &EventContext::default());
        assert_eq!(original.seq(), 0);
        let context = event(0).context().clone();
        let enriched = original.clone().with_context(context.clone());
        assert_eq!(enriched.context(), &context);
        assert_eq!(enriched.corr_id(), original.corr_id());
        assert_eq!(enriched.kind(), original.kind());
        assert_eq!(enriched.ts().monotonic(), original.ts().monotonic());
        assert_eq!(enriched.ts().wall(), original.ts().wall());
        assert_eq!(enriched.seq(), 0);
    }
}

async fn fanout(asynchronous: bool) {
    let bus = Bus::new();
    let (_all, mut all) = bus
        .subscribe(SubscriberRegistration::lossless(CorrId::new()))
        .unwrap();
    let (_matching, mut matching) = bus
        .subscribe(SubscriberRegistration::backpressured(
            CorrId::new().with_run("run"),
            4,
        ))
        .unwrap();
    let (_other, mut other) = bus
        .subscribe(SubscriberRegistration::lossless(
            CorrId::new().with_run("other"),
        ))
        .unwrap();
    for value in 0..3 {
        let original = event(value);
        if asynchronous {
            bus.emit_async(original.clone()).await;
        } else {
            bus.emit(original.clone());
        }
        for received in [take(&mut all), take(&mut matching)] {
            assert_eq!(received.seq(), value as u64 + 1);
            assert_eq!(received.context(), original.context());
            assert_eq!(received.corr_id(), original.corr_id());
            assert_eq!(received.kind(), original.kind());
            assert_eq!(received.ts().wall(), original.ts().wall());
        }
    }
    assert!(matches!(other.try_recv(), Err(TryRecvError::Empty)));
}

#[tokio::test]
async fn sync_fanout_preserves_context_and_assigns_shared_increasing_sequence() {
    fanout(false).await;
}

#[tokio::test]
async fn async_fanout_preserves_context_and_assigns_shared_increasing_sequence() {
    fanout(true).await;
}

#[tokio::test]
async fn mixed_emissions_stamp_before_filtering_and_count_unmatched_events() {
    let bus = Bus::new();
    bus.emit(event(0));
    let (_subscriber, mut rx) = bus
        .subscribe_filtered(SubscriberRegistration::lossless(CorrId::new()), |e| {
            e.seq() % 2 == 0 && e.context().model.as_deref() == Some("model")
        })
        .unwrap();
    bus.emit_async(event(1)).await;
    bus.emit(event(2));
    bus.emit_async(event(3)).await;
    assert_eq!(take(&mut rx).seq(), 2);
    assert_eq!(take(&mut rx).seq(), 4);
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
}

#[test]
fn default_context_is_delivered_and_sequences_are_bus_local_and_restamped() {
    let first = Bus::new();
    let (_a, mut a) = first
        .subscribe(SubscriberRegistration::lossless(CorrId::new()))
        .unwrap();
    first.emit(DispatchEvent::new(CorrId::new(), 0));
    let received = take(&mut a);
    assert_eq!(received.context(), &EventContext::default());
    assert_eq!(received.seq(), 1);
    first.emit(received.clone());
    assert_eq!(take(&mut a).seq(), 2);
    let second = Bus::new();
    let (_b, mut b) = second
        .subscribe(SubscriberRegistration::lossless(CorrId::new()))
        .unwrap();
    second.emit(received);
    assert_eq!(take(&mut b).seq(), 1);
}

#[tokio::test]
async fn concurrent_1000_mixed_emissions_have_identical_strictly_ordered_sequences() {
    let bus = Arc::new(Bus::new());
    let (_a, mut a) = bus
        .subscribe(SubscriberRegistration::lossless(CorrId::new()))
        .unwrap();
    let (_b, mut b) = bus
        .subscribe(SubscriberRegistration::lag_tolerant(CorrId::new(), 1024))
        .unwrap();
    // OS threads exercise actual parallel routing without requiring a multithread runtime.
    std::thread::scope(|scope| {
        for worker in 0..10 {
            let bus = bus.clone();
            scope.spawn(move || {
                for index in 0..100 {
                    let value = worker * 100 + index;
                    if value % 2 == 0 {
                        bus.emit(event(value));
                    } else {
                        futures::executor::block_on(bus.emit_async(event(value)));
                    }
                }
            });
        }
    });
    let mut seen = vec![false; 1000];
    for seq in 1..=1000 {
        let left = take(&mut a);
        let right = take(&mut b);
        assert_eq!(left.seq(), seq);
        assert_eq!(right.seq(), seq);
        assert_eq!(left.kind(), right.kind());
        assert_eq!(left.context(), event(0).context());
        assert_eq!(right.context(), left.context());
        assert!(!seen[*left.kind()]);
        seen[*left.kind()] = true;
    }
    assert!(seen.into_iter().all(|seen| seen));
    assert!(matches!(a.try_recv(), Err(TryRecvError::Empty)));
    assert!(matches!(b.try_recv(), Err(TryRecvError::Empty)));
}
