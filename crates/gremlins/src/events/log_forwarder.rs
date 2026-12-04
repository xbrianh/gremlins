//! Process-wide forwarding of bus log lines to the log crate.

use std::sync::OnceLock;

use super::{subscribe_all, EventKind, ReceiverHalf, Recv, Subscriber};

static LOG_FORWARDER: OnceLock<()> = OnceLock::new();

/// Forward `LogLine` events to the log crate once per process.
///
/// Start inside a Tokio runtime that lives for the process lifetime. Calls
/// outside a runtime warn and leave initialization available for a later retry.
pub fn start_log_forwarder() {
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        log::warn!("log forwarder requires a Tokio runtime; retry inside a runtime");
        return;
    };
    start_once(&LOG_FORWARDER, &handle, subscribe_all);
}

fn start_once(
    initialized: &OnceLock<()>,
    handle: &tokio::runtime::Handle,
    subscribe: impl FnOnce() -> (Subscriber<EventKind>, ReceiverHalf<EventKind>),
) {
    initialized.get_or_init(|| {
        let (subscriber, rx) = subscribe();
        handle.spawn(forward_logs(subscriber, rx, |level, message| {
            log::log!(level, "{message}");
        }));
    });
}

async fn forward_logs(
    subscriber: Subscriber<EventKind>,
    mut rx: ReceiverHalf<EventKind>,
    mut log: impl FnMut(log::Level, &str),
) {
    loop {
        match rx.recv().await {
            Recv::Event(dispatch) => {
                if let EventKind::LogLine { line, .. } = dispatch.kind() {
                    log(log::Level::Info, line);
                }
            }
            Recv::Lagged(n) => {
                log(
                    log::Level::Warn,
                    &format!("log subscriber lagged; {n} log lines dropped"),
                );
            }
            Recv::Closed => break,
        }
    }
    drop(subscriber);
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::time::Duration;

    use crate::events::{Bus, CorrId, DispatchEvent, SubscriberRegistration, TryRecvError};

    use super::*;

    fn log_event(line: &str) -> DispatchEvent<EventKind> {
        DispatchEvent::new(
            CorrId::new(),
            EventKind::LogLine {
                id: String::new(),
                line: line.into(),
            },
        )
    }

    #[test]
    fn initialization_registers_once_even_after_runtime_shutdown() {
        let initialized = OnceLock::new();
        let registrations = Cell::new(0);
        let bus = Bus::new();
        let subscribe = || {
            registrations.set(registrations.get() + 1);
            bus.subscribe(SubscriberRegistration::lossless(CorrId::new()))
                .unwrap()
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        start_once(&initialized, runtime.handle(), subscribe);
        start_once(&initialized, runtime.handle(), subscribe);
        assert_eq!(registrations.get(), 1);
        drop(runtime);

        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        start_once(&initialized, runtime.handle(), subscribe);
        assert_eq!(registrations.get(), 1);
    }

    #[tokio::test]
    async fn loop_warns_on_lag_retains_subscription_and_releases_it_on_exit() {
        let bus = Bus::new();
        let (subscriber, rx) = bus
            .subscribe(SubscriberRegistration::lag_tolerant(CorrId::new(), 2))
            .unwrap();
        for line in ["discarded", "retained-one", "retained-two"] {
            bus.emit(log_event(line));
        }
        let (records, mut logged) = tokio::sync::mpsc::unbounded_channel();
        let sink = move |level, message: &str| {
            records.send((level, message.to_owned())).unwrap();
        };
        let task = tokio::spawn(forward_logs(subscriber, rx, sink));
        // Observe the drain before emitting another event into the small mailbox.
        for expected in [
            (
                log::Level::Warn,
                "log subscriber lagged; 1 log lines dropped",
            ),
            (log::Level::Info, "retained-one"),
            (log::Level::Info, "retained-two"),
        ] {
            let record = tokio::time::timeout(Duration::from_secs(5), logged.recv())
                .await
                .expect("forwarder must drain retained records")
                .unwrap();
            assert_eq!(record, (expected.0, expected.1.to_owned()));
        }
        assert!(!task.is_finished());
        bus.emit(log_event("after-await"));
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), logged.recv())
                .await
                .expect("forwarder must retain its subscription")
                .unwrap(),
            (log::Level::Info, "after-await".into())
        );
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());

        // A separate receiver permits closure while the task owns its subscriber.
        let (subscriber, mut subscription_rx) = bus
            .subscribe(SubscriberRegistration::lossless(CorrId::new()))
            .unwrap();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        tx.send(log_event("before-close")).unwrap();
        drop(tx);
        let mut records = Vec::new();
        tokio::time::timeout(
            Duration::from_secs(5),
            forward_logs(subscriber, ReceiverHalf::Lossless(rx), |level, message| {
                records.push((level, message.to_owned()));
            }),
        )
        .await
        .expect("closed receiver must terminate the loop");
        assert_eq!(records, [(log::Level::Info, "before-close".into())]);
        assert!(matches!(
            subscription_rx.try_recv(),
            Err(TryRecvError::Closed)
        ));
    }
}
