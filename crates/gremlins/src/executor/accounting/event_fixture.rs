use super::journal::NativeJournal;
use super::{AccountingError, UsageRecord};
use crate::events::EventKind;
use crate::executor::run_log::RunLog;
use crate::executor::state::contracts::StateStore;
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
    fn account_event(&self, entry: &UsageRecord)
        -> Result<crate::usage::RunUsage, AccountingError>;
    fn account_line(
        &self,
        entry: &UsageRecord,
        line: &[u8],
    ) -> Result<crate::usage::RunUsage, AccountingError>;
    fn recover_usage(&self) -> Result<crate::usage::RunUsage, AccountingError>;
}

impl AccountingEventFixture for Arc<dyn StateStore + Send + Sync> {
    fn account_event(
        &self,
        entry: &UsageRecord,
    ) -> Result<crate::usage::RunUsage, AccountingError> {
        self.account_line(entry, &log_line(entry))
    }

    fn account_line(
        &self,
        entry: &UsageRecord,
        line: &[u8],
    ) -> Result<crate::usage::RunUsage, AccountingError> {
        fixture_block_on(async {
            let mut journal = NativeJournal::load(self.clone()).await?;
            let accepted = journal.prepare(self.clone(), entry, line).await?;
            if accepted {
                let log = RunLog::start(self.clone(), entry.corr_id.run().unwrap().into(), None);
                let appended = log.durable_append(line.to_vec()).await;
                let closed = log.close().await;
                appended?;
                closed?;
            }
            journal
                .project(
                    self.clone(),
                    true,
                    accepted.then_some(entry.usage.request_id.as_str()),
                )
                .await
        })
    }

    fn recover_usage(&self) -> Result<crate::usage::RunUsage, AccountingError> {
        fixture_block_on(async {
            NativeJournal::load(self.clone())
                .await?
                .project(self.clone(), true, None)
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
