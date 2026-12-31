//! Bus observation and terminal cleanup for one chat turn.

use std::sync::Arc;

use tokio::sync::{oneshot, watch};
use tokio::task::JoinError;

use crate::clients::cancel::CancelToken;
use crate::clients::tools::{NoticeReceipt, NoticeReceipts};
use crate::definition::ExecutorStage;
use crate::events::{emit_corr_event, subscribe_run, CorrId, EventKind, ReceiverHalf, Recv};
use crate::executor::gremlin::{ChatTurnCleanup, Gremlin, TurnCheckpoint};
use crate::executor::run::run_chat_stage_with_client;
use crate::executor::stage_boundary::StageInvocation;
use crate::executor::RunError;

use super::super::run_registry::RunRegistry;
use super::super::session_task::{CancelMode, SessionTaskHandle, TurnOutcome};

enum TurnEnd {
    Complete,
    PendingInterruption,
    Cancelled {
        reason: &'static str,
        discard_artifact: bool,
    },
    Failed(String),
}

#[cfg(test)]
#[path = "turn_runner_tests.rs"]
mod tests;

type RunTaskOutput = (Result<(), RunError>, Gremlin);

// Field order also protects a spawned future that is dropped before its first poll.
struct StageProducer {
    invocation: Option<StageInvocation>,
    _lifetime: Arc<oneshot::Sender<()>>,
}

#[cfg(test)]
type BeforeAccountingFlush =
    Box<dyn FnOnce() -> futures::future::BoxFuture<'static, ()> + Send + Sync>;

/// Owns re-parking, cancel-token restoration, and completion notification.
pub(super) struct TurnRunner {
    pub(super) id: String,
    pub(super) turn: Option<String>,
    pub(super) turn_cancel: Arc<CancelToken>,
    pub(super) registry: Arc<RunRegistry>,
    session_task: SessionTaskHandle,
    persistent: Arc<CancelToken>,
    corr_id: CorrId,
    done: Arc<watch::Sender<bool>>,
    notice_receipt: Option<NoticeReceipt>,
    notice_receipts: NoticeReceipts,
    producer: Option<Arc<oneshot::Sender<()>>>,
    #[cfg(test)]
    before_accounting_flush: Option<BeforeAccountingFlush>,
}

pub(super) struct TurnRunnerCfg {
    pub id: String,
    pub turn: Option<String>,
    pub turn_cancel: Arc<CancelToken>,
    pub persistent: Arc<CancelToken>,
    pub registry: Arc<RunRegistry>,
    pub session_task: SessionTaskHandle,
    pub corr_id: CorrId,
    pub done: Arc<watch::Sender<bool>>,
    pub notice_receipt: Option<NoticeReceipt>,
    pub producer: Arc<oneshot::Sender<()>>,
}

impl TurnRunner {
    pub(super) fn new(cfg: TurnRunnerCfg) -> Self {
        Self {
            id: cfg.id,
            turn: cfg.turn,
            turn_cancel: cfg.turn_cancel,
            persistent: cfg.persistent,
            registry: cfg.registry,
            session_task: cfg.session_task,
            corr_id: cfg.corr_id,
            done: cfg.done,
            notice_receipt: cfg.notice_receipt,
            notice_receipts: NoticeReceipts::default(),
            producer: Some(cfg.producer),
            #[cfg(test)]
            before_accounting_flush: None,
        }
    }

    pub(super) fn bind_corr(&mut self, corr_id: CorrId) {
        self.corr_id = corr_id;
    }

    pub(super) async fn stop_before_stage(
        &mut self,
        mut gremlin: Gremlin,
        checkpoint: TurnCheckpoint,
    ) {
        self.restore_notices();
        // Restore both the consumed slot and any prior interruption notice.
        gremlin.restore_turn_checkpoint(checkpoint);
        self.reinsert(gremlin).await;
        let hard = self
            .session_task
            .finalize_turn(self.turn_cancel.clone(), TurnOutcome::RestoredCheckpoint)
            .await
            == Some(CancelMode::Hard);
        let reason = if hard || self.persistent.is_cancelled() {
            "cancelled before stage started"
        } else {
            "interrupted"
        };
        self.write_event(EventKind::Ended {
            reason: reason.into(),
        })
        .await;
        self.clear_turn_and_signal().await;
    }

    pub(super) async fn run(
        &mut self,
        stage: ExecutorStage,
        mut gremlin: Gremlin,
        invocation: StageInvocation,
        client: Option<Result<crate::executor::model_resolution::AgentClient, RunError>>,
    ) {
        // Lossless/unbounded bookkeeping, independent of lossy display readers.
        // Subscribe before spawning so neither skills nor Done can be lost.
        let (subscriber, mut rx) = subscribe_run(&self.id);
        let cleanup = gremlin.bind_chat_turn_cleanup(stage.name());
        let production = StageProducer {
            invocation: Some(invocation),
            _lifetime: self.producer.as_ref().expect("admitted turn").clone(),
        };
        gremlin.bind_turn_notice_receipts(self.notice_receipts.clone());
        gremlin.save_compaction_prompt_tokens();
        let mut task = tokio::spawn(async move {
            let mut production = production;
            let invocation = production.invocation.take().expect("stage invocation");
            let result = run_chat_stage_with_client(&stage, &mut gremlin, invocation, client).await;
            drop(production);
            (result, gremlin)
        });
        let mut saw_done = false;
        let result = loop {
            tokio::select! {
                result = &mut task => break result,
                event = rx.recv() => match event {
                    Recv::Event(event) => self.record_producer_event(event.into_kind(), &mut saw_done).await,
                    Recv::Lagged(_) => continue,
                    Recv::Closed => break task.await,
                },
            }
        };
        cleanup.drain_invocations().await;
        // Detach after retirement: late run publishers must not extend terminal cleanup.
        // Lossless sends are synchronous, so the joined producer's events are
        // already queued. Snapshot a finite drain even if a sender is in flight.
        drop(subscriber);
        let pending = match &rx {
            ReceiverHalf::Lossless(rx) => rx.len(),
            _ => unreachable!("turn bookkeeping requires lossless delivery"),
        };
        for _ in 0..pending {
            let Ok(event) = rx.try_recv() else { break };
            self.record_producer_event(event.into_kind(), &mut saw_done)
                .await;
        }

        // Join turn producers before this turn's accounting cut. Run-owned
        // background jobs may publish later; their usage remains registered.
        #[cfg(test)]
        if let Some(before_flush) = self.before_accounting_flush.take() {
            before_flush().await;
        }
        let accounting_error = cleanup.flush_accounting().await.err();
        let (gremlin, mut end) = self.classify_task_result(result, saw_done);
        let lost_worker = gremlin.is_none();
        if lost_worker {
            self.persistent.cancel();
        }
        if let Some(error) = accounting_error {
            let message = format!("accounting flush failed: {error}");
            if matches!(end, TurnEnd::Complete) {
                self.write_event(EventKind::SystemWarning {
                    message,
                    turn: self.turn.clone(),
                })
                .await;
            } else {
                // The owner has already emitted all recording diagnostics.
                end = match cleanup.report_run_error(&message).await {
                    Ok(()) | Err(_) => TurnEnd::Failed(message),
                };
            }
        }
        if matches!(end, TurnEnd::Complete) {
            cleanup.finalize_replacement().await;
        }
        let interrupted_stage = matches!(end, TurnEnd::PendingInterruption);
        end = self.discard_if_needed(&cleanup, end).await;
        if let Some(gremlin) = gremlin {
            if !matches!(end, TurnEnd::Complete) {
                gremlin.restore_compaction_prompt_tokens();
            }
            self.reinsert(gremlin).await;
        }
        let outcome = if interrupted_stage {
            TurnOutcome::InterruptedStage
        } else {
            TurnOutcome::Complete
        };
        let disposition = self
            .session_task
            .finalize_turn(self.turn_cancel.clone(), outcome)
            .await;
        if interrupted_stage {
            let hard = disposition == Some(CancelMode::Hard);
            end = TurnEnd::Cancelled {
                reason: if hard { "cancelled" } else { "interrupted" },
                discard_artifact: hard,
            };
            end = self.discard_if_needed(&cleanup, end).await;
            if !hard {
                self.notice_receipts.restore();
            }
        }
        match end {
            TurnEnd::Complete => {}
            TurnEnd::PendingInterruption => unreachable!("interruption finalized"),
            TurnEnd::Cancelled { reason, .. } => {
                self.write_event(EventKind::Ended {
                    reason: reason.into(),
                })
                .await;
            }
            TurnEnd::Failed(message) => self.publish_failure(&self.corr_id, message),
        }
        // All stage and cleanup writes precede release. Self-stop must not
        // await the receiver while retaining its own sender.
        self.producer.take();
        if lost_worker {
            let _ = self.registry.stop_run(&self.id).await;
        }
        self.clear_turn_and_signal().await;
    }

    async fn discard_if_needed(&mut self, cleanup: &ChatTurnCleanup, end: TurnEnd) -> TurnEnd {
        let reason = match &end {
            TurnEnd::Failed(message) => message.as_str(),
            TurnEnd::Cancelled {
                reason,
                discard_artifact: true,
            } => reason,
            _ => return end,
        };
        self.restore_notices();
        let failure = cleanup
            .discard_artifact()
            .await
            .err()
            .map(|error| format!("{reason}; failed to discard partial turn: {error}"));
        match failure {
            None => end,
            Some(message) => {
                let _ = cleanup.report_run_error(&message).await;
                TurnEnd::Failed(message)
            }
        }
    }

    async fn record_producer_event(&self, event: EventKind, saw_done: &mut bool) {
        if matches!(event, EventKind::Done { .. }) {
            *saw_done = true;
        }
    }

    fn classify_task_result(
        &self,
        result: Result<RunTaskOutput, JoinError>,
        saw_done: bool,
    ) -> (Option<Gremlin>, TurnEnd) {
        match result {
            Ok((Err(RunError::Cancelled), gremlin)) if self.turn_cancel.is_cancelled() => {
                (Some(gremlin), TurnEnd::PendingInterruption)
            }
            Ok((Err(error), gremlin)) => (
                Some(gremlin),
                TurnEnd::Failed(format!("agent error: {error}")),
            ),
            // Once the producer completed, a late stop cannot create a second terminal.
            Ok((Ok(()), gremlin)) if saw_done => (Some(gremlin), TurnEnd::Complete),
            Ok((Ok(()), gremlin)) if self.turn_cancel.is_cancelled() => (
                Some(gremlin),
                TurnEnd::Cancelled {
                    reason: "cancelled",
                    discard_artifact: true,
                },
            ),
            Ok((Ok(()), gremlin)) => (
                Some(gremlin),
                TurnEnd::Failed("agent completed without terminal event".into()),
            ),
            Err(error) if error.is_panic() => (None, TurnEnd::Failed("agent panicked".into())),
            Err(error) => (
                None,
                TurnEnd::Failed(format!("agent task cancelled: {error}")),
            ),
        }
    }

    pub(super) async fn abort(&mut self, gremlin: Gremlin, message: &str) {
        self.restore_notices();
        let message = match gremlin.flush_accounting().await {
            Ok(()) => message.to_string(),
            Err(error) => {
                let detail = format!("{message}; accounting flush failed: {error}");
                // The owner has already emitted all recording diagnostics.
                match gremlin.report_run_error(&detail).await {
                    Ok(()) | Err(_) => detail,
                }
            }
        };
        self.reinsert(gremlin).await;
        self.session_task
            .finalize_turn(self.turn_cancel.clone(), TurnOutcome::Complete)
            .await;
        let mut corr = CorrId::new().with_run(&self.id);
        if let Some(turn) = self.turn.as_deref().filter(|turn| !turn.is_empty()) {
            corr = corr.with_turn_token(turn);
        }
        self.publish_failure(&corr, message);
        self.clear_turn_and_signal().await;
    }

    pub(super) async fn write_event(&self, event: EventKind) {
        emit_corr_event(&self.corr_id, event);
    }

    /// Error is diagnostic, not completion. Ended is the failed-turn terminal;
    /// consumers must wait for Ended rather than completing twice on this pair.
    fn publish_failure(&self, corr: &CorrId, message: String) {
        emit_corr_event(
            corr,
            EventKind::Error {
                message: message.clone(),
                turn: self.turn.clone(),
            },
        );
        emit_corr_event(corr, EventKind::Ended { reason: message });
    }

    async fn clear_turn_and_signal(&mut self) {
        self.producer.take();
        self.session_task
            .clear_current_turn(self.turn_cancel.clone())
            .await;
        let _ = self.done.send(true);
    }

    // Restore only notices delivered by this turn, including mid-turn reports.
    fn restore_notices(&mut self) {
        if let Some(receipt) = self.notice_receipt.take() {
            receipt.restore();
        }
        self.notice_receipts.restore();
    }

    async fn restore_run_cancel(&self) -> bool {
        self.registry
            .restore_chat_turn_cancel(&self.id, &self.turn_cancel, self.persistent.clone())
            .await
    }

    async fn reinsert(&self, mut gremlin: Gremlin) {
        gremlin.detach_cancel_token();
        if !self.restore_run_cancel().await {
            self.persistent.cancel();
            return;
        }
        if !self.session_task.reinsert_gremlin(&self.id, gremlin).await {
            self.persistent.cancel();
        }
    }
}
