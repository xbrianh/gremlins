use std::sync::{Mutex, MutexGuard};

use gremlins::executor::daemon_log_level;
use log::LevelFilter;

static TEST_LEVEL_LOCK: Mutex<()> = Mutex::new(());

pub(super) struct TestLevel {
    _lock: MutexGuard<'static, ()>,
    previous: LevelFilter,
}

pub(super) fn set(level: LevelFilter) -> TestLevel {
    let lock = TEST_LEVEL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    TestLevel {
        _lock: lock,
        previous: daemon_log_level::set(level),
    }
}

impl Drop for TestLevel {
    fn drop(&mut self) {
        daemon_log_level::set(self.previous);
    }
}
