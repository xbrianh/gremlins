//! Lossless subscriber worker and its draining shutdown guard.

use std::fs::File;
use std::thread::{self, JoinHandle};

use gremlins::events::EventKind;
use gremlins_magic_bus::Subscriber;
use log::LevelFilter;

use super::formatting::write_event;
use super::state::LogReceiver;

/// Drains queued records before the daemon releases its process lock.
pub struct LogWriter {
    subscriber: Option<Subscriber<EventKind>>,
    worker: Option<JoinHandle<()>>,
}

pub(super) fn spawn(
    subscriber: Subscriber<EventKind>,
    mut receiver: LogReceiver,
    mut file: File,
    threshold: LevelFilter,
) -> LogWriter {
    let worker = thread::spawn(move || {
        while let Some(event) = receiver.blocking_recv() {
            write_event(&mut file, threshold, &event);
        }
    });
    LogWriter {
        subscriber: Some(subscriber),
        worker: Some(worker),
    }
}

impl Drop for LogWriter {
    fn drop(&mut self) {
        // Unregister and release the last sender before waiting for the drain.
        drop(self.subscriber.take());
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}
