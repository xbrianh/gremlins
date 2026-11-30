use std::time::Duration;

use gremlins_magic_bus::connection::BusSubGuard;
use gremlins_magic_bus::{CorrId, DispatchEvent, SubscriberRegistration, Timestamp};
use tokio::time::timeout;

use super::super::lifecycle::setup_gremlin_channels;
use super::super::run_registry::LogFlushHandle;
use super::*;
use crate::clients::client::ModelURI;
use crate::executor::state::{stamp_from_epoch_millis, token_hex};
use crate::test_support::Sandbox;

const LIMIT: Duration = Duration::from_secs(15);

#[tokio::test]
async fn log_checkpoint_is_opt_in_and_uses_writer_cut() {
    timeout(LIMIT, async {
        let sandbox = Sandbox::new();
        let id = format!("log-wire-cut-{}", token_hex(8));
        let gremlin = super::super::chat::create_chat_gremlin(
            &id,
            &ModelURI::parse("cmd/echo").unwrap(),
            "helpful",
            sandbox.path(),
            &Default::default(),
        )
        .unwrap();
        let registry = Arc::new(RunRegistry::new(tokio::sync::watch::channel(false).0));
        registry
            .register_chat_gremlin(
                id.clone(),
                gremlin,
                crate::clients::cancel::CancelToken::new(),
            )
            .await;
        // An empty writer has no persisted sequence coverage.
        for (line, expected_offset) in [(None, 0), (Some("history\n"), 2)] {
            if let Some(line) = line {
                emit_line(&id, line, Timestamp::now());
            }
            let cut = registry.get_run_log_snapshot(&id).await.unwrap();
            assert_eq!(cut.content.lines().count(), expected_offset);
            // Advance the bus after the cut; checkpoint coverage must not follow it.
            emit_line(&format!("{id}-other"), "after-cut", Timestamp::now());
            assert!(
                log_checkpoint(false, &id, expected_offset as u64, cut.through_sequence).is_none()
            );
            assert_eq!(
                log_checkpoint(true, &id, expected_offset as u64, cut.through_sequence),
                Some(serde_json::json!({
                    "type": "replay_checkpoint",
                    "scope": "log",
                    "id": id,
                    "offset": expected_offset,
                    "through_sequence": (cut.through_sequence != 0).then_some(cut.through_sequence),
                    "complete": cut.through_sequence != 0,
                }))
            );
            if line.is_none() {
                assert_eq!(cut.through_sequence, 0);
            } else {
                assert!(cut.through_sequence > 0);
            }
        }
        registry.stop_run(&id).await;
    })
    .await
    .expect("checkpoint test timed out");
}

fn subscribe(
    id: &str,
) -> (
    Subscriber<EventKind>,
    gremlins_magic_bus::ReceiverHalf<EventKind>,
) {
    init_bus()
        .subscribe(SubscriberRegistration::lossless(CorrId::new().with_run(id)))
        .unwrap()
}

// Reuse one captured timestamp so retries are identical even after stamping.
fn emit_line(id: &str, line: &str, ts: Timestamp) {
    init_bus().emit(DispatchEvent::with_timestamp(
        CorrId::new().with_run(id),
        EventKind::LogLine {
            id: id.into(),
            line: line.into(),
        },
        ts,
    ));
}

fn stamped(line: &str, ts: Timestamp) -> String {
    let stamp = stamp_from_epoch_millis(ts.wall_millis());
    line.split('\n')
        .map(|part| format!("{stamp} {part}\n"))
        .collect()
}

async fn snapshot(flush: &LogFlushHandle) -> LogSnapshot {
    timeout(LIMIT, LogSnapshot::request(flush))
        .await
        .expect("snapshot timed out")
        .expect("writer dropped snapshot")
}

#[tokio::test]
async fn lifecycle_snapshot_preserves_identical_events_and_empty_fragments() {
    timeout(LIMIT, async {
        let sandbox = Sandbox::new();
        let id = format!("log-snapshot-{}", token_hex(8));
        let mut gremlin = super::super::chat::create_chat_gremlin(
            &id,
            &ModelURI::parse("cmd/echo").unwrap(),
            "helpful",
            sandbox.path(),
            &Default::default(),
        )
        .unwrap();
        let (_, flush, writer_sub) = setup_gremlin_channels(&mut gremlin, None);
        let _writer_guard = BusSubGuard::new(writer_sub);
        let (sub, mut rx) = subscribe(&id);
        let _guard = BusSubGuard::new(sub);
        let ts = Timestamp::now();
        let lines = ["retry", "retry", "first\n\nlast\n", "", "retry"];
        // No await between emitting and requesting the snapshot: the lifecycle
        // writer must drain the queued bus events before honoring its barrier.
        for line in lines {
            emit_line(&id, line, ts);
        }
        let cut = snapshot(flush.flush_handle()).await;
        let expected: String = lines.iter().map(|line| stamped(line, ts)).collect();
        assert_eq!(cut.content, expected);
        let mut last_sequence = 0;
        for _ in lines {
            let gremlins_magic_bus::Recv::Event(event) = rx.recv().await else {
                panic!("lossless subscriber lost an event");
            };
            assert!(event.sequence() > last_sequence);
            last_sequence = event.sequence();
        }
        assert_eq!(cut.through_sequence, last_sequence);
        assert!(cut.tail(0).is_empty());
        assert_eq!(cut.tail(usize::MAX), expected.lines().collect::<Vec<_>>());
        assert_eq!(
            cut.tail(1),
            vec![stamped("retry", ts).trim_end().to_owned()]
        );

        emit_line(&id, "retry", ts);
        let next = snapshot(flush.flush_handle()).await;
        assert_eq!(next.content, format!("{expected}{}", stamped("retry", ts)));
        assert!(next.through_sequence > cut.through_sequence);
    })
    .await
    .expect("lifecycle snapshot test timed out");
}

#[tokio::test]
async fn registry_snapshot_uses_persisted_log_events_not_bus_head() {
    timeout(LIMIT, async {
        let sandbox = Sandbox::new();
        let id = format!("log-checkpoint-{}", token_hex(8));
        let gremlin = super::super::chat::create_chat_gremlin(
            &id,
            &ModelURI::parse("cmd/echo").unwrap(),
            "helpful",
            sandbox.path(),
            &Default::default(),
        )
        .unwrap();
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        registry
            .register_chat_gremlin(
                id.clone(),
                gremlin,
                crate::clients::cancel::CancelToken::new(),
            )
            .await;
        let (sub, mut rx) = subscribe(&id);
        let _guard = BusSubGuard::new(sub);
        let empty = registry.get_run_log_snapshot(&id).await.unwrap();
        assert_eq!(empty.through_sequence, 0);
        let ts = Timestamp::now();
        emit_line(&id, "first\n\nlast\n", ts);
        let gremlins_magic_bus::Recv::Event(event) = rx.recv().await else {
            panic!("missing log event");
        };
        let sequence = event.sequence();
        // A descendant's raw event must not advance the parent's checkpoint.
        emit_line(&format!("{id}:child"), "not parent history", ts);
        let cut = registry.get_run_log_snapshot(&id).await.unwrap();
        assert_eq!(cut.through_sequence, sequence);
        assert_eq!(cut.content, stamped("first\n\nlast\n", ts));
        assert_eq!(
            cut.tail(2),
            vec![
                format!("{} last", stamp_from_epoch_millis(ts.wall_millis())),
                format!("{} ", stamp_from_epoch_millis(ts.wall_millis())),
            ]
        );
        let tail = registry.get_run_log_tail_snapshot(&id, 2).await.unwrap();
        assert_eq!(tail.tail(2), cut.tail(2));
        assert_eq!(tail.through_sequence, 0);
        let empty_tail = registry.get_run_log_tail_snapshot(&id, 0).await.unwrap();
        assert!(empty_tail.content.is_empty());
        assert_eq!(empty_tail.through_sequence, 0);
        // A tail request must not alter the full-snapshot cut used by log follow.
        let full = registry.get_run_log_snapshot(&id).await.unwrap();
        assert_eq!(full.content, cut.content);
        assert_eq!(full.through_sequence, sequence);

        let large_event = (0..20_000)
            .map(|n| format!("line {n}"))
            .collect::<Vec<_>>()
            .join("\n");
        emit_line(&id, &large_event, ts);
        let tail = registry.get_run_log_tail_snapshot(&id, 500).await.unwrap();
        let expected = (19_500..20_000)
            .map(|n| format!("{} line {n}", stamp_from_epoch_millis(ts.wall_millis())))
            .collect::<Vec<_>>();
        assert_eq!(tail.tail(usize::MAX), expected);
        assert_eq!(tail.through_sequence, 0);
        registry.stop_run(&id).await;
        assert!(registry.get_run_log_snapshot(&id).await.is_none());
    })
    .await
    .expect("registry snapshot test timed out");
}
