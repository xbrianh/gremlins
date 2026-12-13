//! Serve-only logging: startup writes directly, then the bus owns persistence.
mod formatting;
mod state;
#[cfg(test)]
mod test_level;
mod worker;

use std::fs::OpenOptions;
use std::io;
use std::path::Path;
use std::sync::{Mutex, OnceLock};

use gremlins::events::init_bus;
use gremlins::executor::daemon_log_level;
use log::LevelFilter;

use state::{BusLogger, State};
pub use worker::LogWriter;

static LOGGER: OnceLock<BusLogger> = OnceLock::new();

fn threshold(value: Option<&str>) -> LevelFilter {
    value
        .and_then(|s| s.parse().ok())
        .unwrap_or(LevelFilter::Info)
}

pub fn install() {
    daemon_log_level::set(threshold(
        std::env::var("GREMLINS_LOG_LEVEL").ok().as_deref(),
    ));
    let logger = LOGGER.get_or_init(|| BusLogger {
        state: Mutex::new(State::Buffer(Vec::new())),
        bus: init_bus(),
    });
    log::set_logger(logger).expect("daemon logger must be installed once");
    log::set_max_level(LevelFilter::Debug);
}

/// Called after config resolves the root, before binding the daemon socket.
pub fn start(root: &Path) -> io::Result<LogWriter> {
    let logger = LOGGER.get().expect("daemon logger installed");
    logger.open(root)?;
    let (subscriber, receiver, file) = logger.switch()?;
    Ok(worker::spawn(subscriber, receiver, file))
}

pub fn redirect_stderr(root: &Path) {
    use std::os::fd::AsRawFd;
    if let Ok(file) = OpenOptions::new()
        .create(true)
        .append(true)
        .open(root.join("executor.stderr.log"))
    {
        unsafe {
            libc::dup2(file.as_raw_fd(), libc::STDERR_FILENO);
        }
    }
}

#[cfg(test)]
daemon_logging_tests! {
        mod tests {
        use super::formatting::write_event;
        use super::*;
        use gremlins::events::{CorrId, EventKind, LogLevel, Subsystem};
        use gremlins_magic_bus::{Bus, DispatchEvent, SubscriberRegistration};
        use log::{Level, Log, Record};

        fn logger(bus: &'static Bus<EventKind>) -> BusLogger {
            BusLogger {
                state: Mutex::new(State::Buffer(Vec::new())),
                bus,
            }
        }

        fn emit(logger: &BusLogger, n: usize) {
            logger.log(
                &Record::builder()
                    .level(Level::Info)
                    .target("gremlins::executor")
                    .args(format_args!("record-{n}"))
                    .build(),
            );
        }

        #[test]
        fn formatting_can_log_reentrantly() {
            struct Message<'a>(&'a BusLogger);
            impl std::fmt::Display for Message<'_> {
                fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    emit(self.0, 0);
                    f.write_str("outer")
                }
            }
            let bus = Box::leak(Box::new(Bus::new()));
            let _level = test_level::set(LevelFilter::Info);
            let logger = logger(bus);
            logger.log(
                &Record::builder()
                    .level(Level::Info)
                    .args(format_args!("{}", Message(&logger)))
                    .build(),
            );
            let state = logger.state.lock().unwrap();
            let State::Buffer(events) = &*state else {
                panic!("expected buffer")
            };
            assert_eq!(events.len(), 2);
            assert!(matches!(events[1].kind(), EventKind::LogLine { line, .. } if line == "outer"));
        }

        #[test]
        fn file_records_escape_line_breaks_without_changing_payload() {
            let event = DispatchEvent::new(
                CorrId::new().with_daemon("other"),
                EventKind::LogLine {
                    level: LogLevel::Info,
                    line: "first\nsecond\r\n\\n".into(),
                },
            );
            let mut output = Vec::new();
            let _level = test_level::set(LevelFilter::Info);
            write_event(&mut output, &event);
            let text = String::from_utf8(output).unwrap();
            assert_eq!(text.lines().count(), 1);
            assert!(text.ends_with(" INFO d:other first\\nsecond\\r\\n\\\\n\n"));
            assert!(
                matches!(event.kind(), EventKind::LogLine { line, .. } if line == "first\nsecond\r\n\\n")
            );
        }

        #[test]
        fn open_rejects_repeated_calls_before_and_after_switch() {
            let bus = Box::leak(Box::new(Bus::new()));
            let _level = test_level::set(LevelFilter::Info);
            let logger = logger(bus);
            let root = tempfile::tempdir().unwrap();
            logger.open(root.path()).unwrap();
            assert!(logger.open(root.path()).is_err());
            let _subscription = logger.switch().unwrap();
            assert!(logger.open(root.path()).is_err());
        }

        #[test]
        fn all_subsystems_and_segment_boundaries() {
            for (target, expected) in [
                (
                    "gremlins::executor::supervisor::chat::turn",
                    Subsystem::Chat,
                ),
                (
                    "gremlins::executor::supervisor::wire",
                    Subsystem::Supervisor,
                ),
                ("gremlins_cli::daemon_logging", Subsystem::Supervisor),
                ("gremlins::executor::run", Subsystem::Executor),
                ("gremlins::clients::agent::loop", Subsystem::Agent),
                ("gremlins::clients::tools::bash", Subsystem::Agent),
                ("gremlins::clients::backends", Subsystem::Client),
                ("gremlins::conversation", Subsystem::Conversation),
                ("gremlins::config", Subsystem::Config),
                ("gremlins::skills::load", Subsystem::Config),
                ("gremlins::artifacts", Subsystem::Artifacts),
                ("gremlins::core::proc", Subsystem::Proc),
                ("gremlins_landscape::parse", Subsystem::Landscape),
                ("reqwest::connect", Subsystem::Other),
                ("unknown", Subsystem::Other),
                ("gremlins_cli_extra", Subsystem::Other),
                ("gremlins::clients::agent_extra", Subsystem::Client),
            ] {
                assert_eq!(Subsystem::for_target(target), expected, "{target}");
            }
        }

        #[test]
        fn handoff_is_ordered_exactly_once_during_concurrent_logging() {
            let bus = Box::leak(Box::new(Bus::new()));
            let _level = test_level::set(LevelFilter::Info);
            let logger = std::sync::Arc::new(logger(bus));
            let root = tempfile::tempdir().unwrap();
            emit(&logger, 0);
            logger.open(root.path()).unwrap();
            emit(&logger, 1);
            let producer = logger.clone();
            let worker = std::thread::spawn(move || {
                for n in 2..1002 {
                    emit(&producer, n);
                }
            });
            let (_subscriber, mut receiver, mut file) = logger.switch().unwrap();
            worker.join().unwrap();
            emit(&logger, 1002);
            while let Ok(event) = receiver.try_recv() {
                write_event(&mut file, &event);
            }
            let text = std::fs::read_to_string(root.path().join("executor.log")).unwrap();
            let records: Vec<_> = text
                .lines()
                .map(|s| s.split_whitespace().last().unwrap())
                .collect();
            assert_eq!(
                records,
                (0..1003).map(|n| format!("record-{n}")).collect::<Vec<_>>()
            );
        }

        #[test]
        fn file_threshold_filters_daemon_and_excludes_runs_without_affecting_bus_delivery() {
            let bus = Box::leak(Box::new(Bus::new()));
            let _level = test_level::set(LevelFilter::Warn);
            let logger = logger(bus);
            let root = tempfile::tempdir().unwrap();
            logger.open(root.path()).unwrap();
            let (_all, mut all, mut file) = logger.switch().unwrap();
            let (_run, mut run) = bus
                .subscribe(SubscriberRegistration::lossless(
                    CorrId::new().with_run("r"),
                ))
                .unwrap();
            for corr in [
                CorrId::new().with_run("r"),
                CorrId::new().with_daemon("client"),
            ] {
                for level in [
                    LogLevel::Error,
                    LogLevel::Warn,
                    LogLevel::Info,
                    LogLevel::Debug,
                ] {
                    bus.emit(DispatchEvent::new(
                        corr.clone(),
                        EventKind::LogLine {
                            level,
                            line: "message".into(),
                        },
                    ));
                }
            }
            let mut count = 0;
            while let Ok(event) = all.try_recv() {
                count += 1;
                write_event(&mut file, &event);
            }
            assert_eq!(count, 8);
            let mut count = 0;
            while let Ok(event) = run.try_recv() {
                assert_eq!(event.corr_id().run(), Some("r"));
                count += 1;
            }
            assert_eq!(count, 4);
            let text = std::fs::read_to_string(root.path().join("executor.log")).unwrap();
            assert_eq!(text.lines().count(), 2);
            assert!(text.lines().all(|line| line.contains(" d:client ")));
            assert!(!text.contains("INFO"));
            assert!(!text.contains("DEBUG"));
            assert_eq!(threshold(None), LevelFilter::Info);
            assert_eq!(threshold(Some("invalid")), LevelFilter::Info);
        }

        #[test]
        fn synthetic_buffer_flush_excludes_runs_at_every_level() {
            let _level = test_level::set(LevelFilter::Debug);
            let bus = Box::leak(Box::new(Bus::new()));
            let logger = logger(bus);
            let mut events = Vec::new();
            for level in [LogLevel::Error, LogLevel::Warn, LogLevel::Info, LogLevel::Debug] {
                for corr in [
                    CorrId::new().with_run("isolated").with_stage("build"),
                    CorrId::new().with_daemon("other"),
                ] {
                    events.push(DispatchEvent::new(
                        corr, EventKind::log_line(level, "buffered"),
                    ));
                }
            }
            *logger.state.lock().unwrap() = State::Buffer(events);
            let root = tempfile::tempdir().unwrap();
            logger.open(root.path()).unwrap();
            let text = std::fs::read_to_string(root.path().join("executor.log")).unwrap();
            assert_eq!(text.lines().count(), 4);
            assert!(text.lines().all(|line| line.contains(" d:other buffered")));
            for level in ["ERROR", "WARN", "INFO", "DEBUG"] {
                assert!(text.contains(&format!(" {level} d:other buffered")), "{text}");
            }
        }

        #[test]
        fn live_level_controls_buffer_direct_queue_and_worker_paths() {
            let _level = test_level::set(LevelFilter::Info);
            let bus = Box::leak(Box::new(Bus::new()));
            let logger = logger(bus);
            let root = tempfile::tempdir().unwrap();
            emit(&logger, 0);
            daemon_log_level::set(LevelFilter::Warn);
            logger.open(root.path()).unwrap(); // Buffered INFO is filtered at flush time.
            emit(&logger, 1);
            daemon_log_level::set(LevelFilter::Info);
            emit(&logger, 2);
            let (subscriber, mut receiver, mut file) = logger.switch().unwrap();
            emit(&logger, 3);
            daemon_log_level::set(LevelFilter::Off);
            write_event(&mut file, &receiver.try_recv().unwrap());
            emit(&logger, 4);
            daemon_log_level::set(LevelFilter::Debug);
            write_event(&mut file, &receiver.try_recv().unwrap());
            let writer = worker::spawn(subscriber, receiver, file);
            emit(&logger, 5);
            drop(writer); // Joining proves the live worker drained, without sleeps.
            let text = std::fs::read_to_string(root.path().join("executor.log")).unwrap();
            let records: Vec<_> = text.lines()
                .map(|line| line.split_whitespace().last().unwrap()).collect();
            assert_eq!(records, ["record-2", "record-4", "record-5"]);
        }

        #[test]
        fn live_level_changes_filter_debug_and_info_records() {
            let _level = test_level::set(LevelFilter::Info);
            let bus = Box::leak(Box::new(Bus::new()));
            let logger = logger(bus);
            let root = tempfile::tempdir().unwrap();
            logger.open(root.path()).unwrap();
            let path = root.path().join("executor.log");

            logger.log(&Record::builder()
                .level(Level::Debug)
                .target("gremlins::executor")
                .args(format_args!("A"))
                .build());
            assert!(std::fs::read_to_string(&path).unwrap().is_empty());

            daemon_log_level::set(LevelFilter::Debug);
            logger.log(&Record::builder()
                .level(Level::Debug)
                .target("gremlins::executor")
                .args(format_args!("B"))
                .build());
            let text = std::fs::read_to_string(&path).unwrap();
            assert_eq!(text.lines().count(), 1);
            assert!(text.ends_with(" DEBUG d:executor B\n"));

            daemon_log_level::set(LevelFilter::Warn);
            logger.log(&Record::builder()
                .level(Level::Info)
                .target("gremlins::executor")
                .args(format_args!("C"))
                .build());
            assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
            logger.log(&Record::builder()
                .level(Level::Warn)
                .target("gremlins::executor")
                .args(format_args!("daemon-warning"))
                .build());
            let text = std::fs::read_to_string(&path).unwrap();
            let records: Vec<_> = text.lines()
                .map(|line| line.split_once(" d:executor ").unwrap().1).collect();
            assert_eq!(records, ["B", "daemon-warning"]);
            assert!(text.ends_with(" WARN d:executor daemon-warning\n"));
        }

        #[test]
        fn installed_logger_and_real_panic_stderr() {
            const CHILD: &str = "GREMLINS_DAEMON_LOG_TEST";
            if let Some(root) = std::env::var_os(CHILD) {
                install();
                let (_sub, mut rx) = init_bus()
                    .subscribe(SubscriberRegistration::lossless(CorrId::new()))
                    .unwrap();
                let root = Path::new(&root);
                let logger = LOGGER.get().unwrap();
                logger.open(root).unwrap();
                let (_writer, _receiver, _file) = logger.switch().unwrap();
                log::warn!(target: "gremlins::executor::parallel", "warning");
                log::debug!(target: "gremlins::artifacts::resolve", "debugging");
                log::trace!(target: "gremlins::clients::exact", "hidden");
                for (daemon, level, line) in [
                    ("executor", LogLevel::Warn, "warning"),
                    ("artifacts", LogLevel::Debug, "debugging"),
                ] {
                    let event = rx.try_recv().unwrap();
                    assert_eq!(event.corr_id().daemon(), Some(daemon));
                    assert!(
                        matches!(event.kind(), EventKind::LogLine { level: actual, line: actual_line } if *actual == level && actual_line == line)
                    );
                }
                assert!(rx.try_recv().is_err());
                redirect_stderr(root);
                panic!("daemon panic marker");
            }
            let root = tempfile::tempdir().unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "daemon_logging::tests::installed_logger_and_real_panic_stderr",
                    "--nocapture",
                ])
                .env(CHILD, root.path())
                .env("GREMLINS_LOG_LEVEL", "off")
                .output()
                .unwrap();
            assert!(!output.status.success());
            let stderr = std::fs::read_to_string(root.path().join("executor.stderr.log")).unwrap();
            assert!(stderr.contains("daemon panic marker"));
            assert!(std::fs::read_to_string(root.path().join("executor.log"))
                .unwrap()
                .is_empty());
        }
    }
}
