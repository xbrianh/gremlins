use crate::clients::{cancel::CancelToken, error::ClientError};
use crate::events::EventKind;

pub(super) async fn emit_cancellable(
    route: &crate::events::EventRoute,
    cancel: &CancelToken,
    kind: EventKind,
) -> Result<(), ClientError> {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(ClientError::Cancelled),
        _ = route.emit_async(kind) => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::{
        subscribe_run_backpressured, CorrId, EventContext, EventRoute, Recv, TryRecvError,
    };
    use std::time::Duration;

    fn route() -> EventRoute {
        EventRoute::new(
            CorrId::new()
                .with_run(uuid::Uuid::new_v4().to_string())
                .with_stage("implement")
                .with_stage_run_id("invocation")
                .with_attempt(2)
                .with_turn(3),
            EventContext {
                model: Some("provider/model".into()),
                task_kind: Some("implement".into()),
            },
        )
    }

    fn line(text: &str) -> EventKind {
        EventKind::LogLine {
            line: text.into(),
            level: crate::events::LogLevel::Info,
        }
    }

    #[tokio::test]
    async fn success_preserves_route_context_and_order() {
        let route = route();
        let (_subscription, mut events) =
            subscribe_run_backpressured(route.corr_id.run().unwrap(), 2);
        let cancel = CancelToken::new();
        for text in ["first", "second"] {
            emit_cancellable(&route, &cancel, line(text)).await.unwrap();
        }

        let mut previous_seq = 0;
        for expected in ["first", "second"] {
            let received = tokio::time::timeout(Duration::from_secs(5), events.recv())
                .await
                .unwrap();
            let Recv::Event(event) = received else {
                panic!("expected event, got {received:?}");
            };
            assert_eq!(event.corr_id(), &route.corr_id);
            assert_eq!(event.context(), &route.context);
            assert!(matches!(event.kind(), EventKind::LogLine { line, .. } if line == expected));
            assert!(event.seq() > previous_seq);
            previous_seq = event.seq();
        }
        assert!(matches!(events.try_recv(), Err(TryRecvError::Empty)));
    }

    #[tokio::test]
    async fn prefired_cancellation_wins_ready_emission() {
        let route = route();
        let (_subscription, mut events) =
            subscribe_run_backpressured(route.corr_id.run().unwrap(), 1);
        let cancel = CancelToken::new();
        cancel.cancel();

        assert!(matches!(
            emit_cancellable(&route, &cancel, line("cancelled")).await,
            Err(ClientError::Cancelled)
        ));
        assert!(matches!(events.try_recv(), Err(TryRecvError::Empty)));
    }

    #[tokio::test]
    async fn cancellation_unblocks_backpressured_emission() {
        let route = route();
        let (_subscription, mut events) =
            subscribe_run_backpressured(route.corr_id.run().unwrap(), 1);
        let cancel = CancelToken::new();
        emit_cancellable(&route, &cancel, line("buffered"))
            .await
            .unwrap();

        let pending = emit_cancellable(&route, &cancel, line("blocked"));
        tokio::pin!(pending);
        assert!(futures::poll!(&mut pending).is_pending());
        cancel.cancel();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(5), &mut pending)
                .await
                .unwrap(),
            Err(ClientError::Cancelled)
        ));

        let event = events.try_recv().unwrap();
        assert!(matches!(event.kind(), EventKind::LogLine { line, .. } if line == "buffered"));
        assert!(matches!(events.try_recv(), Err(TryRecvError::Empty)));
    }
}
