use super::{accounting::AccountingError, RunError};
use std::sync::Arc;

fn conflict(request_id: &str) -> AccountingError {
    AccountingError::RequestConflict {
        request_id: request_id.to_owned(),
    }
}

#[test]
fn accounting_conflict_identity_survives_sticky_and_stage_wrapping() {
    let sticky = AccountingError::Shared(Arc::new(conflict("request-1")));
    let mut stage = RunError::accounting_failed("A", sticky);
    if let RunError::StageFailed { message, .. } = &mut stage {
        *message = "a reworded diagnostic".into();
    }
    let finish = RunError::Accounting(conflict("request-1"));
    let wrapped_finish = RunError::accounting_failed("finish", conflict("request-1"));
    assert_eq!(stage.accounting_conflict_request_id(), Some("request-1"));
    assert_eq!(
        stage.accounting_conflict_request_id(),
        finish.accounting_conflict_request_id()
    );
    assert_eq!(
        stage.accounting_conflict_request_id(),
        wrapped_finish.accounting_conflict_request_id()
    );
    assert_ne!(
        stage.accounting_conflict_request_id(),
        RunError::Accounting(conflict("request-2")).accounting_conflict_request_id()
    );
}
