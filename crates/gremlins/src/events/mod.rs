//! Gremlins event payloads, token accounting, and process-wide bus helpers.

mod concrete;
mod event_kind;
mod log_forwarder;
mod stats;

pub(crate) use concrete::EventRoute;
pub use concrete::{
    emit_corr_event, emit_corr_event_async, init_bus, subscribe_all, subscribe_run,
    subscribe_run_backpressured, subscribe_run_lag_tolerant,
};
pub use concrete::{emit_corr_event_async_with_context, emit_corr_event_with_context};
pub use event_kind::EventKind;
pub(crate) use gremlins_magic_bus::DispatchEvent;
#[cfg(test)]
pub(crate) use gremlins_magic_bus::{Bus, TryRecvError};
pub use gremlins_magic_bus::{CorrId, EventContext, ReceiverHalf, Subscriber};
pub(crate) use gremlins_magic_bus::{Recv, SubscriberRegistration};
pub use log_forwarder::start_log_forwarder;
pub use stats::{add_opt, ModelCallUsage, TurnStats, UsageStats};
