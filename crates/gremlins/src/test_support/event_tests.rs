//! Lossless event capture retained for the entire assertion window.

pub(crate) mod tool_process {
    use std::path::{Path, PathBuf};
    use std::process::{Command, Stdio};
    use std::time::Duration;

    /// A real Bash process for testing cancellation of an in-flight tool.
    pub(crate) struct ToolProcess {
        marker: PathBuf,
        pidfile: PathBuf,
    }

    impl ToolProcess {
        pub(crate) fn new(root: impl AsRef<Path>) -> Self {
            Self {
                marker: root.as_ref().join("started"),
                pidfile: root.as_ref().join("pid"),
            }
        }

        pub(crate) fn command(&self) -> String {
            // Builtins only: subprocesses could leak GNU Make jobserver pipes.
            format!(
                "echo $$ > {} && : > {} && while true; do :; done",
                shell_quote(&self.pidfile),
                shell_quote(&self.marker),
            )
        }

        pub(crate) async fn started(&self) -> u32 {
            tokio::time::timeout(Duration::from_secs(5), async {
                while !self.marker.exists() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("Bash tool should start");
            self.pid()
        }

        pub(crate) async fn assert_reaped(&self, pid: u32) {
            let reaped = tokio::time::timeout(Duration::from_secs(5), async {
                while process_alive(pid) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await;
            if reaped.is_err() {
                // Best-effort cleanup on failure.
                let _ = Command::new("kill").arg(pid.to_string()).status();
                panic!("Bash child pid {pid} was not reaped within 5 seconds of dropping the tool future");
            }
        }

        fn pid(&self) -> u32 {
            std::fs::read_to_string(&self.pidfile)
                .expect("pidfile should exist")
                .trim()
                .parse::<u32>()
                .expect("pidfile should hold a valid pid")
        }
    }

    fn shell_quote(path: &Path) -> String {
        let path = path.to_str().expect("tool process paths must be UTF-8");
        format!("'{}'", path.replace('\'', "'\\''"))
    }

    fn process_alive(pid: u32) -> bool {
        Command::new("kill")
            .arg("-0")
            .arg(pid.to_string())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map(|status| status.success())
            .unwrap_or(false)
    }
}

use crate::events::{
    init_bus, CorrId, DispatchEvent, EventKind, ReceiverHalf, Recv, Subscriber,
    SubscriberRegistration, TryRecvError,
};
use std::time::Duration;

type Event = DispatchEvent<EventKind>;
pub(crate) struct Subscription {
    _subscriber: Subscriber<EventKind>,
    rx: ReceiverHalf<EventKind>,
}

impl Subscription {
    pub(crate) fn new(prefix: CorrId) -> Self {
        let (sub, rx) = init_bus()
            .subscribe(SubscriberRegistration::lossless(prefix))
            .unwrap();
        Self {
            _subscriber: sub,
            rx,
        }
    }

    pub(crate) fn drain(&mut self) -> Vec<Event> {
        drain_events(&mut self.rx)
    }

    pub(crate) async fn until(
        &mut self,
        context: &str,
        entered: impl Fn(&EventKind) -> bool,
    ) -> Vec<Event> {
        within(10, context, async {
            let mut events = Vec::new();
            loop {
                let Recv::Event(event) = self.rx.recv().await else {
                    panic!("{context}: bus closed")
                };
                let done = entered(event.kind());
                events.push(event);
                if done {
                    return events;
                }
            }
        })
        .await
    }
}

pub(crate) async fn within<T>(
    seconds: u64,
    context: &str,
    future: impl std::future::Future<Output = T>,
) -> T {
    tokio::time::timeout(Duration::from_secs(seconds), future)
        .await
        .unwrap_or_else(|error| panic!("{context}: {error}"))
}

fn same_event(left: &Event, right: &Event) -> bool {
    left.corr_id() == right.corr_id()
        && left.ts().monotonic() == right.ts().monotonic()
        && left.ts().wall() == right.ts().wall()
        && serde_json::to_value(left.kind()).unwrap() == serde_json::to_value(right.kind()).unwrap()
}

pub(crate) fn position(case: &str, events: &[Event], event: &Event) -> usize {
    // EventKind has no PartialEq; compare its complete serialized payload instead.
    let positions: Vec<_> = events
        .iter()
        .enumerate()
        .filter_map(|(index, candidate)| same_event(candidate, event).then_some(index))
        .collect();
    let [index] = positions.as_slice() else {
        panic!("{case}: missing or ambiguous event {event:?}");
    };
    *index
}

pub(crate) fn drain_events(rx: &mut ReceiverHalf<EventKind>) -> Vec<Event> {
    std::iter::from_fn(|| match rx.try_recv() {
        Ok(event) => Some(event),
        Err(TryRecvError::Empty) => None,
        Err(error) => panic!("unexpected bus receive failure: {error}"),
    })
    .collect()
}

pub(crate) fn drain_log_lines(rx: &mut ReceiverHalf<EventKind>) -> Vec<String> {
    drain_events(rx)
        .into_iter()
        .filter_map(|event| match event.kind() {
            EventKind::LogLine { line, .. } => Some(line.clone()),
            _ => None,
        })
        .collect()
}

#[test]
fn position_distinguishes_payloads_with_identical_envelopes() {
    let first = DispatchEvent::new(
        CorrId::new().with_run("same-envelope"),
        EventKind::LogLine {
            level: crate::events::LogLevel::Info,
            line: "first".into(),
        },
    );
    let second = DispatchEvent::with_timestamp(
        first.corr_id().clone(),
        EventKind::LogLine {
            level: crate::events::LogLevel::Info,
            line: "second".into(),
        },
        first.ts(),
    );
    let events = [second.clone(), first.clone()];
    assert_eq!(position("first", &events, &first), 1);
    assert_eq!(position("second", &events, &second), 0);
}
