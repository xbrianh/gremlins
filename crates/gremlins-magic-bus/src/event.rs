//! The typed dispatch envelope flowing through the bus.

use std::time::{Instant, SystemTime};

use crate::CorrId;

/// A capture of both monotonic and wall-clock time.
///
/// Monotonic time is what subscribers should use for latency/duration; wall
/// time is what persistence subscribers should stamp onto records.
#[derive(Debug, Clone, Copy)]
pub struct Timestamp {
    monotonic: Instant,
    wall: SystemTime,
}

impl Timestamp {
    pub fn now() -> Self {
        Self {
            monotonic: Instant::now(),
            wall: SystemTime::now(),
        }
    }

    pub fn monotonic(&self) -> Instant {
        self.monotonic
    }

    pub fn wall(&self) -> SystemTime {
        self.wall
    }

    /// Epoch milliseconds for persistence and wire payloads.
    pub fn wall_millis(&self) -> u64 {
        self.wall
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }
}

/// Optional descriptive metadata; it does not participate in correlation matching.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EventContext {
    pub model: Option<String>,
    pub task_kind: Option<String>,
}

/// A single event dispatched across the bus.
///
/// `P` is the domain-specific payload; the bus does not interpret it.
#[derive(Debug, Clone)]
pub struct DispatchEvent<P> {
    corr_id: CorrId,
    kind: P,
    ts: Timestamp,
    context: EventContext,
    seq: u64,
}

impl<P> DispatchEvent<P> {
    pub fn new(corr_id: CorrId, kind: P) -> Self {
        Self {
            corr_id,
            kind,
            ts: Timestamp::now(),
            context: EventContext::default(),
            seq: 0,
        }
    }

    /// Build an event with an explicit timestamp (useful for tests and replay).
    pub fn with_timestamp(corr_id: CorrId, kind: P, ts: Timestamp) -> Self {
        Self {
            corr_id,
            kind,
            ts,
            context: EventContext::default(),
            seq: 0,
        }
    }

    pub fn with_context(mut self, context: EventContext) -> Self {
        self.context = context;
        self
    }

    pub fn context(&self) -> &EventContext {
        &self.context
    }

    /// Bus-local emission sequence, starting at one. Zero means not yet emitted.
    /// Direct subscriber sends do not assign a sequence.
    pub fn seq(&self) -> u64 {
        self.seq
    }

    pub(crate) fn set_seq(&mut self, seq: u64) {
        self.seq = seq;
    }

    pub fn corr_id(&self) -> &CorrId {
        &self.corr_id
    }

    pub fn kind(&self) -> &P {
        &self.kind
    }

    /// Consume the event, yielding its payload.
    pub fn into_kind(self) -> P {
        self.kind
    }

    pub fn ts(&self) -> Timestamp {
        self.ts
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn carries_corr_id_and_payload() {
        let corr_id = CorrId::new().with_run("X").with_turn(1);
        let event = DispatchEvent::new(corr_id.clone(), "payload");

        assert_eq!(event.corr_id(), &corr_id);
        assert_eq!(event.kind(), &"payload");
    }
}
