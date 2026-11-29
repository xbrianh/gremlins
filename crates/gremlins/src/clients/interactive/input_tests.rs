use super::*;
use crate::clients::execution_input::{Delivery, InputRejected};
use tokio::sync::mpsc::error::TryRecvError;

fn identity(stage: &str, stage_run: &str) -> ExecutionIdentity {
    ExecutionIdentity {
        run_id: "run".into(),
        stage_name: stage.into(),
        stage_run_id: stage_run.into(),
    }
}

fn receive(session: &mut InteractiveSession) -> crate::clients::execution_input::Correction {
    match session.try_recv_input().unwrap() {
        crate::clients::execution_input::InputCommand::Correction(correction) => correction,
        crate::clients::execution_input::InputCommand::Control(_) => {
            panic!("expected correction, received control")
        }
    }
}

#[test]
fn readonly_binding_records_identity_without_accepting_input() {
    let registry = InputRegistry::default();
    let (mut factory, handle) = InteractiveSessionFactory::for_pipeline();
    handle.set_input_registry(registry.clone());
    let id = identity("A", "a-1");
    let mut session = factory.next_session_for_stage("a-1", false, None).unwrap();
    session.bind_input(&registry, id.clone(), false, None);

    assert_eq!(session.input_identity.as_ref(), Some(&id));
    assert!(handle.input_sender(&id).is_none());
    assert!(matches!(
        session.try_recv_input(),
        Err(TryRecvError::Disconnected)
    ));
}

#[test]
fn cross_factory_handles_route_by_exact_identity() {
    let registry = InputRegistry::default();
    let (mut factory_a, handle_a) = InteractiveSessionFactory::for_pipeline();
    let (mut factory_b, handle_b) = InteractiveSessionFactory::for_pipeline();
    handle_a.set_input_registry(registry.clone());
    handle_b.set_input_registry(registry.clone());
    let a = identity("A", "a-1");
    let b = identity("B", "b-1");
    let mut session_a = factory_a.next_session_for_stage("a-1", true, None).unwrap();
    let mut session_b = factory_b.next_session_for_stage("b-1", true, None).unwrap();
    session_a.bind_input(&registry, a.clone(), true, None);
    session_b.bind_input(&registry, b, true, None);

    // Resolve through the other factory without polling either event stream.
    let mut receipt = handle_b
        .input_sender(&a)
        .unwrap()
        .try_send("cross-factory".into(), "only A".into())
        .unwrap();
    assert!(matches!(
        session_b.try_recv_input(),
        Err(TryRecvError::Empty)
    ));
    let correction = receive(&mut session_a);
    assert_eq!(
        (&*correction.request_id, &*correction.text),
        ("cross-factory", "only A")
    );
    correction.incorporate(|_, _| {});
    assert_eq!(receipt.try_recv(), Ok(Delivery::Delivered));
    assert!(matches!(
        session_a.try_recv_input(),
        Err(TryRecvError::Empty)
    ));
}

#[test]
fn cancellation_during_backend_selection_never_publishes_accepting_input() {
    for cancel_before_session in [false, true] {
        let registry = InputRegistry::default();
        let (mut factory, handle) = InteractiveSessionFactory::for_pipeline();
        handle.set_input_registry(registry.clone());
        let cancel = CancelToken::new();
        if cancel_before_session {
            cancel.cancel();
        }
        let id = identity("A", "a-1");
        let mut session = factory
            .next_session_for_stage("a-1", true, Some(&cancel))
            .unwrap();
        if !cancel_before_session {
            cancel.cancel();
        }
        assert!(handle.input_sender(&id).is_none());
        session.bind_input(&registry, id.clone(), true, Some(&cancel));
        assert_eq!(session.input_identity.as_ref(), Some(&id));
        assert!(handle.input_sender(&id).is_none());
        assert!(matches!(
            session.try_recv_input(),
            Err(TryRecvError::Disconnected)
        ));
    }
}

#[test]
fn ended_execution_never_publishes_accepting_input() {
    let registry = InputRegistry::default();
    let (mut factory, handle) = InteractiveSessionFactory::for_pipeline();
    handle.set_input_registry(registry.clone());
    let id = identity("A", "a-1");
    let mut session = factory.next_session_for_stage("a-1", true, None).unwrap();
    session.lifetime.end();
    session.bind_input(&registry, id.clone(), true, None);
    assert!(handle.input_sender(&id).is_none());
    assert!(matches!(
        session.try_recv_input(),
        Err(TryRecvError::Disconnected)
    ));
}

#[test]
fn late_bind_after_factory_drop_never_publishes_accepting_input() {
    for chat in [false, true] {
        let registry = InputRegistry::default();
        let (mut factory, handle) = if chat {
            InteractiveSessionFactory::for_chat()
        } else {
            InteractiveSessionFactory::for_pipeline()
        };
        handle.set_input_registry(registry.clone());
        let id = identity("A", "a-1");
        let mut session = factory.next_session_for_stage("a-1", true, None).unwrap();
        drop(factory);

        assert!(session.lifetime.end.is_ended());
        session.bind_input(&registry, id.clone(), true, None);
        assert!(handle.input_sender(&id).is_none());
        assert!(matches!(
            session.try_recv_input(),
            Err(TryRecvError::Disconnected)
        ));
    }
}

#[test]
fn cancellation_settles_queued_and_polled_input_without_consumer_progress() {
    let registry = InputRegistry::default();
    let (mut factory, handle) = InteractiveSessionFactory::for_pipeline();
    handle.set_input_registry(registry.clone());
    let cancel = CancelToken::new();
    let old_id = identity("A", "a-1");
    let mut old = factory
        .next_session_for_stage("a-1", true, Some(&cancel))
        .unwrap();
    old.bind_input(&registry, old_id.clone(), true, Some(&cancel));
    let sender = handle.input_sender(&old_id).unwrap();
    let mut delivered = sender.try_send("delivered".into(), "done".into()).unwrap();
    receive(&mut old).incorporate(|_, _| {});
    let mut polled_receipt = sender.try_send("polled".into(), "held".into()).unwrap();
    let polled = receive(&mut old);
    let mut queued_receipt = sender.try_send("queued".into(), "waiting".into()).unwrap();

    cancel.cancel();
    // Neither the receiver nor the outstanding correction progresses here.
    assert_eq!(polled_receipt.try_recv(), Ok(Delivery::NotDelivered));
    assert_eq!(queued_receipt.try_recv(), Ok(Delivery::NotDelivered));
    assert_eq!(delivered.try_recv(), Ok(Delivery::Delivered));
    assert!(handle.input_sender(&old_id).is_none());
    assert!(matches!(
        sender.try_send("late".into(), "stale".into()),
        Err(InputRejected::Revoked)
    ));
    polled.incorporate(|_, _| {});

    let new_id = identity("A", "a-2");
    let mut successor = factory.next_session_for_stage("a-2", true, None).unwrap();
    successor.bind_input(&registry, new_id.clone(), true, None);
    assert_eq!(successor.input_identity.as_ref(), Some(&new_id));
    assert!(matches!(
        successor.try_recv_input(),
        Err(TryRecvError::Empty)
    ));
    drop(old);
    let mut fresh = handle
        .input_sender(&new_id)
        .unwrap()
        .try_send("fresh".into(), "new".into())
        .unwrap();
    let correction = receive(&mut successor);
    assert_eq!(correction.request_id, "fresh");
    correction.incorporate(|_, _| {});
    assert_eq!(fresh.try_recv(), Ok(Delivery::Delivered));
}

#[test]
fn execution_drop_and_factory_teardown_revoke_retained_senders() {
    for teardown_factory in [false, true] {
        let registry = InputRegistry::default();
        let (mut factory, handle) = InteractiveSessionFactory::for_pipeline();
        handle.set_input_registry(registry.clone());
        let id = identity("A", "a-1");
        let mut session = factory.next_session_for_stage("a-1", true, None).unwrap();
        session.bind_input(&registry, id.clone(), true, None);
        let sender = handle.input_sender(&id).unwrap();
        let mut polled_receipt = sender.try_send("polled".into(), "held".into()).unwrap();
        let polled = receive(&mut session);
        let mut queued_receipt = sender.try_send("queued".into(), "waiting".into()).unwrap();
        if teardown_factory {
            drop(factory);
            // The execution is still alive; factory teardown alone must revoke.
            assert!(matches!(
                session.try_recv_input(),
                Err(TryRecvError::Disconnected)
            ));
        } else {
            drop(session);
        }
        assert_eq!(polled_receipt.try_recv(), Ok(Delivery::NotDelivered));
        assert_eq!(queued_receipt.try_recv(), Ok(Delivery::NotDelivered));
        assert!(handle.input_sender(&id).is_none());
        assert!(matches!(
            sender.try_send("late".into(), "stale".into()),
            Err(InputRejected::Revoked)
        ));
        polled.incorporate(|_, _| {});
    }
}

#[tokio::test]
async fn factory_drop_wakes_next_input_on_paused_session_without_cancellation() {
    paused_next_input_ends(true).await;
}

#[tokio::test]
async fn replacement_wakes_next_input_on_paused_session_without_cancellation() {
    paused_next_input_ends(false).await;
}

async fn paused_next_input_ends(drop_factory: bool) {
    use std::future::{poll_fn, Future};
    use std::task::Poll;
    use std::time::Duration;

    let registry = InputRegistry::default();
    let (mut factory, _handle) = InteractiveSessionFactory::for_pipeline();
    let mut session = factory.next_session_for_stage("a-1", true, None).unwrap();
    session.bind_input(&registry, identity("A", "a-1"), true, None);
    session.set_inbox_paused(true);
    {
        let next = session.next_input();
        tokio::pin!(next);
        poll_fn(|cx| {
            assert!(next.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;

        let _successor = if drop_factory {
            drop(factory);
            None
        } else {
            Some(factory.next_session_for_stage("a-2", true, None).unwrap())
        };
        assert!(tokio::time::timeout(Duration::from_secs(1), next)
            .await
            .expect("execution end must wake paused input without Resume")
            .is_none());
    }
    assert!(session.inbox_paused());
    tokio::time::timeout(Duration::from_secs(1), session.wait_execution_end())
        .await
        .expect("execution end remains latched");
    assert!(session.next_input().await.is_none());
}

#[tokio::test]
async fn stream_wait_wakes_on_cancel_replacement_and_teardown() {
    use std::time::Duration;

    for ending in 0..3 {
        let registry = InputRegistry::default();
        let (mut factory, _) = InteractiveSessionFactory::for_pipeline();
        let cancel = CancelToken::new();
        let mut session = factory
            .next_session_for_stage("a-1", true, Some(&cancel))
            .unwrap();
        session.bind_input(&registry, identity("A", "a-1"), true, Some(&cancel));
        let wait = session.stream_interrupted();
        tokio::pin!(wait);
        assert!(futures::poll!(wait.as_mut()).is_pending());
        match ending {
            0 => cancel.cancel(),
            1 => {
                let _successor = factory.next_session_for_stage("a-2", true, None).unwrap();
            }
            _ => drop(factory),
        }
        assert!(!tokio::time::timeout(Duration::from_secs(1), wait)
            .await
            .expect("execution retirement must wake stream wait"));
        assert!(session.execution_ended());
    }
}

#[test]
fn replacement_revokes_previous_input_even_while_previous_session_is_alive() {
    let registry = InputRegistry::default();
    let (mut factory, handle) = InteractiveSessionFactory::for_pipeline();
    handle.set_input_registry(registry.clone());
    let old_id = identity("A", "a-1");
    let mut old = factory.next_session_for_stage("a-1", true, None).unwrap();
    old.bind_input(&registry, old_id.clone(), true, None);
    let old_sender = handle.input_sender(&old_id).unwrap();
    let mut receipt = old_sender.try_send("old".into(), "pending".into()).unwrap();

    let new_id = identity("A", "a-2");
    let mut successor = factory.next_session_for_stage("a-2", true, None).unwrap();
    successor.bind_input(&registry, new_id.clone(), true, None);
    assert_eq!(receipt.try_recv(), Ok(Delivery::NotDelivered));
    assert!(handle.input_sender(&old_id).is_none());
    assert!(matches!(
        old_sender.try_send("late".into(), "stale".into()),
        Err(InputRejected::Revoked)
    ));
    assert!(matches!(
        old.try_recv_input(),
        Err(TryRecvError::Disconnected)
    ));
    assert!(matches!(
        successor.try_recv_input(),
        Err(TryRecvError::Empty)
    ));
    drop(old);
    let mut receipt = handle
        .input_sender(&new_id)
        .unwrap()
        .try_send("new".into(), "current".into())
        .unwrap();
    receive(&mut successor).incorporate(|_, _| {});
    assert_eq!(receipt.try_recv(), Ok(Delivery::Delivered));
}
