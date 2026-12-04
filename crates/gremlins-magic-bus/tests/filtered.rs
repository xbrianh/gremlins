use gremlins_magic_bus::{Bus, CorrId, DispatchEvent, Recv, SubscriberRegistration, TryRecvError};

#[derive(Clone, Debug, PartialEq)]
enum Payload {
    Started,
    Chunk,
    Done,
    Noise,
}

fn event(run: &str, invocation: Option<&str>, payload: Payload) -> DispatchEvent<Payload> {
    let mut corr = CorrId::new().with_run(run);
    if let Some(invocation) = invocation {
        corr = corr.with_stage("agent").with_stage_run_id(invocation);
    }
    DispatchEvent::new(corr, payload)
}

fn selected(event: &DispatchEvent<Payload>) -> bool {
    matches!(event.kind(), Payload::Started | Payload::Done)
        || (event.kind() == &Payload::Chunk && event.corr_id().stage_run_id() == Some("selected"))
}

async fn publish(bus: &Bus<Payload>, event: DispatchEvent<Payload>, asynchronous: bool) {
    if asynchronous {
        bus.emit_async(event).await;
    } else {
        bus.emit(event);
    }
}

#[tokio::test]
async fn filtered_live_only_keeps_selected_events_and_lifecycle_in_order() {
    for asynchronous in [false, true] {
        let bus = Bus::new();
        let batch = || {
            vec![
                event("run", None, Payload::Started),
                event("run", Some("sibling"), Payload::Chunk),
                event("run", Some("selected"), Payload::Chunk),
                event("other", None, Payload::Done),
                event("run", None, Payload::Noise),
                event("run.child", None, Payload::Done),
                event("run:child", None, Payload::Done),
                event("run:child.grand", None, Payload::Done),
            ]
        };
        for event in batch() {
            publish(&bus, event, asynchronous).await;
        }
        let (_sub, mut rx) = bus
            .subscribe_filtered(
                SubscriberRegistration::lossless(CorrId::new().with_run("run")),
                selected,
            )
            .unwrap();
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
        let (_subscriber, mut all) = bus
            .subscribe(SubscriberRegistration::lossless(CorrId::new()))
            .unwrap();
        let emitted = batch();
        for event in &emitted {
            publish(&bus, event.clone(), asynchronous).await;
        }
        // Observe rejected events too, so selected positions prove interleaving.
        let received: Vec<_> = emitted
            .iter()
            .map(|expected| {
                let actual = all.try_recv().expect("expected unfiltered event");
                assert_eq!(actual.corr_id(), expected.corr_id());
                assert_eq!(actual.kind(), expected.kind());
                actual
            })
            .collect();
        for index in [0, 2, 5] {
            let actual = rx.try_recv().expect("expected selected event");
            let expected = &received[index];
            assert_eq!(actual.corr_id(), expected.corr_id());
            assert_eq!(actual.kind(), expected.kind());
            assert_eq!(actual.ts().monotonic(), expected.ts().monotonic());
            assert_eq!(actual.ts().wall(), expected.ts().wall());
        }
        assert!(matches!(all.try_recv(), Err(TryRecvError::Empty)));
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
    }
}

#[tokio::test]
async fn filtered_sibling_flood_does_not_lag_one_ordered_mailbox() {
    for asynchronous in [false, true] {
        let bus = Bus::new();
        let (sub, mut rx) = bus
            .subscribe_filtered(
                SubscriberRegistration::lag_tolerant(CorrId::new().with_run("run"), 3),
                selected,
            )
            .unwrap();
        publish(&bus, event("run", None, Payload::Started), asynchronous).await;
        for _ in 0..1000 {
            publish(
                &bus,
                event("run", Some("sibling"), Payload::Chunk),
                asynchronous,
            )
            .await;
            publish(&bus, event("other", None, Payload::Done), asynchronous).await;
        }
        publish(
            &bus,
            event("run", Some("selected"), Payload::Chunk),
            asynchronous,
        )
        .await;
        publish(&bus, event("run", None, Payload::Done), asynchronous).await;
        for expected in [Payload::Started, Payload::Chunk, Payload::Done] {
            let Recv::Event(event) = rx.recv().await else {
                panic!("flood caused lag or closure")
            };
            assert_eq!(event.kind(), &expected);
        }
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
        bus.unsubscribe(&sub);
        drop(sub);
        assert!(matches!(rx.recv().await, Recv::Closed));
    }
}

#[tokio::test]
async fn filtered_rejected_events_do_not_wait_for_bounded_capacity() {
    let bus = Bus::new();
    let (_sub, mut rx) = bus
        .subscribe_filtered(
            SubscriberRegistration::backpressured(CorrId::new().with_run("run"), 1),
            selected,
        )
        .unwrap();
    bus.emit(event("run", None, Payload::Started));
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        bus.emit_async(event("run", Some("sibling"), Payload::Chunk))
            .await;
    })
    .await
    .expect("rejected event must not reserve bounded capacity");
    let Recv::Event(event) = rx.recv().await else {
        panic!("expected start")
    };
    assert_eq!(event.kind(), &Payload::Started);
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
}
