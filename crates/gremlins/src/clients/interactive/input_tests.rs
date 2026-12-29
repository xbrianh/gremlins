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

fn bound_session(
    factory: &mut InteractiveSessionFactory,
    registry: &InputRegistry,
    id: &ExecutionIdentity,
    cancel: Option<&CancelToken>,
) -> InteractiveSession {
    let mut session = factory.next_session_for_stage(&id.stage_run_id, cancel);
    session.bind_input(registry, id.clone(), cancel);
    session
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
fn cross_factory_handles_route_by_exact_identity() {
    let registry = InputRegistry::default();
    let (mut factory_a, handle_a) = InteractiveSessionFactory::new();
    let (mut factory_b, handle_b) = InteractiveSessionFactory::new();
    handle_a.set_input_registry(registry.clone());
    handle_b.set_input_registry(registry.clone());
    let a = identity("A", "a-1");
    let b = identity("B", "b-1");
    let mut session_a = bound_session(&mut factory_a, &registry, &a, None);
    let mut session_b = bound_session(&mut factory_b, &registry, &b, None);

    // Resolve through the other factory without polling either event stream.
    let mut receipt = handle_b
        .resolve_input(&a.run_id, &a.stage_run_id, Some(&a.stage_name))
        .map(|(_, sender)| sender)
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
fn nonaccepting_binding_cases() {
    for (name, ended, cancelled) in [
        (
            "ended_execution_never_publishes_accepting_input",
            true,
            None,
        ),
        (
            "cancellation_during_backend_selection_before_session",
            false,
            Some(true),
        ),
        (
            "cancellation_during_backend_selection_after_session",
            false,
            Some(false),
        ),
    ] {
        let (registry, mut factory, handle) = pipeline();
        let id = identity("A", "a-1");
        let cancel = CancelToken::new();
        if cancelled == Some(true) {
            cancel.cancel();
        }
        let token = cancelled.map(|_| cancel.as_ref());
        let mut session = factory.next_session_for_stage("a-1", token);
        if ended {
            session.lifetime.end();
        }
        if cancelled == Some(false) {
            cancel.cancel();
        }
        if cancelled.is_some() {
            assert!(
                handle
                    .resolve_input(&id.run_id, &id.stage_run_id, Some(&id.stage_name))
                    .map(|(_, sender)| sender)
                    .is_none(),
                "{name}: before binding"
            );
        }
        session.bind_input(&registry, id.clone(), token);
        if !ended {
            assert_eq!(session.input_identity.as_ref(), Some(&id), "{name}");
        }
        assert!(
            handle
                .resolve_input(&id.run_id, &id.stage_run_id, Some(&id.stage_name))
                .map(|(_, sender)| sender)
                .is_none(),
            "{name}: after binding"
        );
        assert!(
            matches!(session.try_recv_input(), Err(TryRecvError::Disconnected)),
            "{name}"
        );
    }
}

#[test]
fn late_bind_after_factory_drop_never_publishes_accepting_input() {
    let registry = InputRegistry::default();
    let (mut factory, handle) = InteractiveSessionFactory::new();
    handle.set_input_registry(registry.clone());
    let id = identity("A", "a-1");
    let mut session = factory.next_session_for_stage("a-1", None);
    drop(factory);

    assert!(session.lifetime.end.is_ended());
    session.bind_input(&registry, id.clone(), None);
    assert!(handle
        .resolve_input(&id.run_id, &id.stage_run_id, Some(&id.stage_name))
        .map(|(_, sender)| sender)
        .is_none());
    assert!(matches!(
        session.try_recv_input(),
        Err(TryRecvError::Disconnected)
    ));
}

#[test]
fn cancellation_settles_queued_and_polled_input_without_consumer_progress() {
    let (registry, mut factory, handle) = pipeline();
    let cancel = CancelToken::new();
    let old_id = identity("A", "a-1");
    let mut old = bound_session(&mut factory, &registry, &old_id, Some(&cancel));
    let sender = handle
        .resolve_input(
            &old_id.run_id,
            &old_id.stage_run_id,
            Some(&old_id.stage_name),
        )
        .map(|(_, sender)| sender)
        .unwrap();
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
    assert!(handle
        .resolve_input(
            &old_id.run_id,
            &old_id.stage_run_id,
            Some(&old_id.stage_name)
        )
        .map(|(_, sender)| sender)
        .is_none());
    assert_revoked(&sender);
    polled.incorporate(|_, _| {});

    let new_id = identity("A", "a-2");
    let mut successor = bound_session(&mut factory, &registry, &new_id, None);
    assert_eq!(successor.input_identity.as_ref(), Some(&new_id));
    assert!(matches!(
        successor.try_recv_input(),
        Err(TryRecvError::Empty)
    ));
    drop(old);
    let mut fresh = handle
        .resolve_input(
            &new_id.run_id,
            &new_id.stage_run_id,
            Some(&new_id.stage_name),
        )
        .map(|(_, sender)| sender)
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
        let (registry, mut factory, handle) = pipeline();
        let id = identity("A", "a-1");
        let mut session = bound_session(&mut factory, &registry, &id, None);
        let sender = handle
            .resolve_input(&id.run_id, &id.stage_run_id, Some(&id.stage_name))
            .map(|(_, sender)| sender)
            .unwrap();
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
        assert!(handle
            .resolve_input(&id.run_id, &id.stage_run_id, Some(&id.stage_name))
            .map(|(_, sender)| sender)
            .is_none());
        assert_revoked(&sender);
        polled.incorporate(|_, _| {});
    }
}

#[tokio::test]
async fn stream_wait_wakes_on_cancel_replacement_and_teardown() {
    use std::time::Duration;

    for ending in 0..3 {
        let registry = InputRegistry::default();
        let (mut factory, _) = InteractiveSessionFactory::new();
        let cancel = CancelToken::new();
        let session = bound_session(
            &mut factory,
            &registry,
            &identity("A", "a-1"),
            Some(&cancel),
        );
        let wait = session.stream_interrupted();
        tokio::pin!(wait);
        assert!(futures::poll!(wait.as_mut()).is_pending());
        match ending {
            0 => cancel.cancel(),
            1 => {
                let _successor = factory.next_session_for_stage("a-2", None);
            }
            _ => drop(factory),
        }
        assert!(!tokio::time::timeout(Duration::from_secs(1), wait)
            .await
            .expect("execution retirement must wake stream wait"));
        assert!(session.execution_ended());
        tokio::time::timeout(Duration::from_secs(1), session.wait_execution_end())
            .await
            .expect("execution end remains latched");
    }
}

#[test]
fn replacement_revokes_previous_input_even_while_previous_session_is_alive() {
    let (registry, mut factory, handle) = pipeline();
    let old_id = identity("A", "a-1");
    let mut old = bound_session(&mut factory, &registry, &old_id, None);
    let old_sender = handle
        .resolve_input(
            &old_id.run_id,
            &old_id.stage_run_id,
            Some(&old_id.stage_name),
        )
        .map(|(_, sender)| sender)
        .unwrap();
    let mut receipt = old_sender.try_send("old".into(), "pending".into()).unwrap();

    let new_id = identity("A", "a-2");
    let mut successor = bound_session(&mut factory, &registry, &new_id, None);
    assert_eq!(receipt.try_recv(), Ok(Delivery::NotDelivered));
    assert!(handle
        .resolve_input(
            &old_id.run_id,
            &old_id.stage_run_id,
            Some(&old_id.stage_name)
        )
        .map(|(_, sender)| sender)
        .is_none());
    assert_revoked(&old_sender);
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
        .resolve_input(
            &new_id.run_id,
            &new_id.stage_run_id,
            Some(&new_id.stage_name),
        )
        .map(|(_, sender)| sender)
        .unwrap()
        .try_send("new".into(), "current".into())
        .unwrap();
    receive(&mut successor).incorporate(|_, _| {});
    assert_eq!(receipt.try_recv(), Ok(Delivery::Delivered));
}

fn pipeline() -> (InputRegistry, InteractiveSessionFactory, InteractiveHandle) {
    let registry = InputRegistry::default();
    let (factory, handle) = InteractiveSessionFactory::new();
    handle.set_input_registry(registry.clone());
    (registry, factory, handle)
}

fn assert_revoked(sender: &crate::clients::execution_input::InputSender) {
    assert!(matches!(
        sender.try_send("late".into(), "stale".into()),
        Err(InputRejected::Revoked)
    ));
}
