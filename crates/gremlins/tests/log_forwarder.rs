use std::sync::Mutex;
use std::time::Duration;

use gremlins::events::{emit_corr_event, start_log_forwarder, CorrId, EventKind};

const MARKER: &str = "log-forwarder-single-record";
const BARRIER: &str = "log-forwarder-processing-barrier";

static LOGGER: TestLogger = TestLogger(Mutex::new(Vec::new()));

struct TestLogger(Mutex<Vec<(log::Level, String)>>);

impl log::Log for TestLogger {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        self.0
            .lock()
            .unwrap()
            .push((record.level(), record.args().to_string()));
    }

    fn flush(&self) {}
}

#[test]
fn outside_runtime_call_can_retry_and_forward_only_once() {
    log::set_logger(&LOGGER).unwrap();
    log::set_max_level(log::LevelFilter::Info);

    start_log_forwarder();
    assert!(LOGGER.0.lock().unwrap().iter().any(|(level, message)| {
        *level == log::Level::Warn && message.contains("requires a Tokio runtime")
    }));

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        start_log_forwarder();
        start_log_forwarder();
        for line in [MARKER, BARRIER] {
            emit_corr_event(
                &CorrId::new().with_run("log-forwarder-test"),
                EventKind::LogLine {
                    id: String::new(),
                    line: line.into(),
                },
            );
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if LOGGER
                    .0
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|(_, message)| message == BARRIER)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("forwarder must retain its subscription and process the barrier");
        // Let every ready consumer drain both records before counting duplicates.
        tokio::task::yield_now().await;
        let records = LOGGER.0.lock().unwrap();
        for marker in [MARKER, BARRIER] {
            assert_eq!(
                records
                    .iter()
                    .filter(|(level, message)| *level == log::Level::Info && message == marker)
                    .count(),
                1,
                "expected exactly one forwarded {marker}"
            );
        }
    });
    drop(runtime);

    // Cross-runtime registration is checked synchronously in the initializer's
    // unit test, rather than inferred from the absence of a log record.
}
