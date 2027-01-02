use super::journal::NativeJournal;
use super::{AccountingCollector, AccountingError, Summary, UsageRecord};
use crate::events::EventKind;
use crate::executor::run_log::RunLog;
use gremlins_state::contracts::StateStore;
use std::sync::Arc;

pub(super) fn fixture_block_on<T: Send>(future: impl std::future::Future<Output = T> + Send) -> T {
    std::thread::scope(|scope| {
        scope
            .spawn(|| tokio::runtime::Runtime::new().unwrap().block_on(future))
            .join()
            .unwrap()
    })
}

pub(in crate::executor) trait AccountingEventFixture {
    fn account_event(
        &self,
        entry: &UsageRecord,
        summary: Summary,
    ) -> Result<crate::usage::RunUsage, AccountingError>;
    fn recover_usage(&self, summary: Summary) -> Result<crate::usage::RunUsage, AccountingError>;
}

impl AccountingEventFixture for Arc<dyn StateStore + Send + Sync> {
    fn account_event(
        &self,
        entry: &UsageRecord,
        summary: Summary,
    ) -> Result<crate::usage::RunUsage, AccountingError> {
        fixture_block_on(async {
            let run = entry.corr_id.run().ok_or_else(|| {
                AccountingError::Other("accounting fixture requires a run".into())
            })?;
            let log = RunLog::start(self.clone(), run.into(), None);
            let collector = AccountingCollector::start(run, self.clone(), log.clone(), summary);
            crate::events::emit_corr_event_with_context(
                &entry.corr_id,
                gremlins_magic_bus::EventContext {
                    model: Some("test-model".into()),
                    task_kind: Some("test-task".into()),
                },
                EventKind::ModelCallUsage {
                    usage: entry.usage.clone(),
                },
            );
            let flushed = collector.flush().await;
            collector.close().await;
            let closed = log.close().await;
            flushed?;
            closed?;
            let checkpoint = self.read_checkpoint().await?.decode_object()?;
            Ok(crate::usage::RunUsage::from_tree(&checkpoint))
        })
    }

    fn recover_usage(&self, summary: Summary) -> Result<crate::usage::RunUsage, AccountingError> {
        fixture_block_on(async {
            NativeJournal::load(self.clone())
                .await?
                .project(self.clone(), true, None, summary)
                .await
        })
    }
}

pub(super) fn log_line(entry: &UsageRecord) -> Vec<u8> {
    let event = EventKind::ModelCallUsage {
        usage: entry.usage.clone(),
    };
    let dispatch = gremlins_magic_bus::DispatchEvent::new(entry.corr_id.clone(), event)
        .with_context(gremlins_magic_bus::EventContext {
            model: Some("test-model".into()),
            task_kind: Some("test-task".into()),
        });
    crate::log_record::encode_usage_line(&dispatch)
        .unwrap()
        .into_bytes()
}
