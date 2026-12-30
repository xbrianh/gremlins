//! Gremlins event payloads, token accounting, and process-wide bus helpers.

mod concrete;
mod event_kind;
#[cfg(test)]
mod filter_tests;
mod run_log_level;
mod stats;
mod subsystem;
mod tool_display;

pub(crate) use concrete::EventRoute;
pub use concrete::{
    emit_corr_event, emit_corr_event_async, init_bus, subscribe_all, subscribe_run,
    subscribe_run_backpressured, subscribe_run_lag_tolerant,
};
pub use concrete::{emit_corr_event_async_with_context, emit_corr_event_with_context};
pub use event_kind::{EventKind, LogLevel, TaskOutcome, ToolStatus};
pub(crate) use gremlins_magic_bus::DispatchEvent;
#[cfg(test)]
pub(crate) use gremlins_magic_bus::{Bus, TryRecvError};
pub use gremlins_magic_bus::{CorrId, EventContext, ReceiverHalf, Subscriber};
pub(crate) use gremlins_magic_bus::{Recv, SubscriberRegistration};
pub(crate) use run_log_level::{remove_run_log_level, run_log_level, set_run_log_level};
pub use run_log_level::{ParseRunLogLevelError, RunLogLevel};
pub use stats::{add_opt, ModelCallUsage, TurnStats, UsageStats};
pub use subsystem::Subsystem;
pub use tool_display::{DisplayEnd, ToolDisplay};

/// Publish after token usage and its associated store writes are committed.
/// The event's `revision` mirrors `usage.revision`.
pub(crate) fn emit_usage_committed(corr: &CorrId, usage: crate::usage::RunUsage) {
    emit_corr_event(
        corr,
        EventKind::UsageCommitted {
            revision: usage.revision,
            usage,
        },
    );
}
