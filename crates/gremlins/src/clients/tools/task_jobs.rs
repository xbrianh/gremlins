use std::sync::{Arc, Mutex};

use crate::clients::error::ClientError;

use super::runtime::{ToolOutcome, ToolResult};
use super::{JobTable, NoticeReceipt};

#[derive(Clone, Default)]
pub(crate) struct NoticeReceipts(Arc<Mutex<Vec<NoticeReceipt>>>);

impl NoticeReceipts {
    pub(crate) fn push(&self, receipt: NoticeReceipt) {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(receipt);
    }

    pub(crate) fn restore(&self) {
        let receipts = std::mem::take(&mut *self.0.lock().unwrap_or_else(|e| e.into_inner()));
        for receipt in receipts {
            receipt.restore();
        }
    }
}

#[derive(Clone)]
pub(crate) enum TaskJobs {
    Owned(JobTable),
    Borrowed {
        table: JobTable,
        receipts: NoticeReceipts,
    },
}

impl TaskJobs {
    pub(crate) fn for_stage(run_id: &str) -> Self {
        Self::Owned(JobTable::for_run(run_id))
    }

    pub(crate) fn request_notice(&self) -> Result<Option<String>, ClientError> {
        let (text, receipt) = self.table().notices();
        let Some(receipt) = receipt else {
            return Ok(None);
        };
        match self {
            Self::Owned(_) => {
                if let Some(error) = receipt.take_error() {
                    return Err(error);
                }
            }
            Self::Borrowed { receipts, .. } => receipts.push(receipt),
        }
        Ok((!text.is_empty()).then_some(text))
    }

    pub(crate) async fn stop_and_report(&self, id: &str) -> ToolResult {
        let (text, receipt) = match self.table().stop_and_report(id).await {
            Ok(result) => result,
            Err(message) => return Ok(ToolOutcome::from(Err(message))),
        };
        if matches!(self, Self::Owned(_)) {
            if let Some(error) = receipt.take_error() {
                return Err(error);
            }
        }
        Ok(ToolOutcome::from(Ok(text)))
    }

    pub(crate) fn borrowed(table: JobTable, receipts: NoticeReceipts) -> Self {
        Self::Borrowed { table, receipts }
    }

    pub(crate) fn table(&self) -> &JobTable {
        match self {
            Self::Owned(table) | Self::Borrowed { table, .. } => table,
        }
    }

    pub(crate) fn owned(&self) -> Option<&JobTable> {
        match self {
            Self::Owned(table) => Some(table),
            Self::Borrowed { .. } => None,
        }
    }

    pub(crate) fn is_borrowed(&self) -> bool {
        matches!(self, Self::Borrowed { .. })
    }
}
