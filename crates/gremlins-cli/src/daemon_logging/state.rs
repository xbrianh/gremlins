//! Ordered startup buffer, direct-file writes, and bus handoff.
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;
use std::sync::Mutex;

use gremlins::events::{CorrId, EventKind, LogLevel, Subsystem};
use gremlins_magic_bus::{Bus, DispatchEvent, ReceiverHalf, Subscriber, SubscriberRegistration};
use log::{LevelFilter, Log, Metadata, Record};
use tokio::sync::mpsc::UnboundedReceiver;

use super::formatting::write_event;

pub(super) type LogReceiver = UnboundedReceiver<DispatchEvent<EventKind>>;

fn unpack_lossless(receiver: ReceiverHalf<EventKind>) -> io::Result<LogReceiver> {
    match receiver {
        ReceiverHalf::Lossless(receiver) => Ok(receiver),
        ReceiverHalf::Backpressured(_) | ReceiverHalf::LagTolerant(_) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "daemon log worker requires a lossless receiver",
        )),
    }
}

pub(super) enum State {
    Buffer(Vec<DispatchEvent<EventKind>>),
    Direct(File),
    Bus,
}

pub(super) struct BusLogger {
    pub(super) state: Mutex<State>,
    pub(super) threshold: LevelFilter,
    pub(super) bus: &'static Bus<EventKind>,
}

impl Log for BusLogger {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.level() <= log::Level::Debug
    }

    fn log(&self, record: &Record<'_>) {
        let Some(level) = LogLevel::from_log(record.level()) else {
            return;
        };
        // Format before locking: Display implementations may themselves log.
        let line = record.args().to_string();
        let mut state = self.state.lock().unwrap();
        let event = DispatchEvent::new(
            CorrId::new().with_daemon(Subsystem::for_target(record.target()).name()),
            EventKind::log_line(level, line),
        );
        match &mut *state {
            State::Buffer(events) => events.push(event),
            State::Direct(file) => write_event(file, self.threshold, &event),
            State::Bus => {
                self.bus.emit(event);
            }
        }
    }

    fn flush(&self) {
        if let State::Direct(file) = &mut *self.state.lock().unwrap() {
            let _ = file.flush();
        }
    }
}

impl BusLogger {
    pub(super) fn open(&self, root: &Path) -> io::Result<()> {
        let mut state = self.state.lock().unwrap();
        let State::Buffer(events) = &mut *state else {
            return Err(io::Error::other(
                "daemon logging can only be opened once, before switching to bus",
            ));
        };
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(root.join("executor.log"))?;
        for event in events.drain(..) {
            write_event(&mut file, self.threshold, &event);
        }
        *state = State::Direct(file);
        Ok(())
    }

    pub(super) fn switch(&self) -> io::Result<(Subscriber<EventKind>, LogReceiver, File)> {
        let mut state = self.state.lock().unwrap();
        if !matches!(*state, State::Direct(_)) {
            return Err(io::Error::other(
                "daemon logging must be opened before switching to bus",
            ));
        }
        // Register while producers are locked out; no record can straddle the handoff.
        let (subscriber, receiver) = self
            .bus
            .subscribe(SubscriberRegistration::lossless(CorrId::new()))
            .expect("lossless subscription cannot fail");
        let receiver = unpack_lossless(receiver)?;
        let State::Direct(file) = std::mem::replace(&mut *state, State::Bus) else {
            panic!("daemon logging must be opened before switching to bus");
        };
        Ok((subscriber, receiver, file))
    }
}

#[cfg(test)]
daemon_logging_tests! {
        mod tests {
        use super::*;
        use tokio::sync::{broadcast, mpsc};

        fn record(line: String) -> DispatchEvent<EventKind> {
            DispatchEvent::new(
                CorrId::new().with_daemon("other"),
                EventKind::log_line(LogLevel::Info, line),
            )
        }

        #[test]
        fn unpack_accepts_lossless_and_preserves_queued_events() {
            let (sender, receiver) = mpsc::unbounded_channel();
            sender.send(record("queued".into())).unwrap();
            drop(sender);
            let mut receiver = unpack_lossless(ReceiverHalf::Lossless(receiver)).unwrap();
            assert!(matches!(
                receiver.blocking_recv().unwrap().kind(),
                EventKind::LogLine { line, .. } if line == "queued"
            ));
            assert!(receiver.blocking_recv().is_none());
        }

        #[test]
        fn unpack_rejects_other_delivery_policies() {
            let (_sender, receiver) = mpsc::channel(1);
            let error = unpack_lossless(ReceiverHalf::Backpressured(receiver)).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);

            let (_sender, receiver) = broadcast::channel(1);
            let error = unpack_lossless(ReceiverHalf::LagTolerant(receiver)).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        }

        #[test]
        fn switch_errors_preserve_state() {
            let bus = Box::leak(Box::new(Bus::new()));
            let logger = BusLogger {
                state: Mutex::new(State::Buffer(vec![record("queued".into())])),
                threshold: LevelFilter::Info,
                bus,
            };

            assert!(logger.switch().is_err());
            {
                let state = logger.state.lock().unwrap();
                let State::Buffer(events) = &*state else {
                    panic!("expected buffer after failed switch");
                };
                assert_eq!(events.len(), 1);
                assert!(matches!(
                    events[0].kind(),
                    EventKind::LogLine { line, .. } if line == "queued"
                ));
            }

            let root = tempfile::tempdir().unwrap();
            logger.open(root.path()).unwrap();
            let _subscription = logger.switch().unwrap();
            assert!(matches!(*logger.state.lock().unwrap(), State::Bus));

            assert!(logger.switch().is_err());
            assert!(matches!(*logger.state.lock().unwrap(), State::Bus));
        }
    }
}
