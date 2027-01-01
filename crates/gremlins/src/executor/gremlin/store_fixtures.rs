//! Adapters for feature-enabled storage fixtures.

use serde_json::{Map, Value};

use crate::executor::store_fixtures::{
    cli_fixture, prefetch_fixture, replay_fixture, watch_fixture, write_first_entry_finished_marker,
};

impl super::Gremlin {
    pub(crate) async fn assert_info_active_entries_saved(expected: &Value) {
        let store = super::discovery::required("gr-info-active")
            .await
            .expect("open info fixture store strictly");
        let record = store
            .read_checkpoint()
            .await
            .and_then(|snapshot| snapshot.decode_object())
            .expect("read info fixture record strictly");
        assert_eq!(record.get(super::ACTIVE_INVOCATIONS), Some(expected));
    }
}

impl super::Gremlin {
    pub(crate) fn append_watch_fixture_log(id: &str, bytes: &[u8]) {
        watch_fixture::append_worker_log(id, crate::executor::run_log::RUN_LOG, bytes);
    }

    pub(crate) fn overwrite_watch_fixture_history(id: &str, bytes: &[u8]) {
        watch_fixture::overwrite_worker_history(id, crate::executor::run_log::RUN_LOG, bytes);
    }

    pub(crate) fn corrupt_watch_fixture_companion(id: &str, bytes: &[u8]) {
        watch_fixture::corrupt_worker_companion(
            id,
            crate::executor::accounting::USAGE_CHECKPOINT,
            bytes,
        );
    }

    pub(crate) fn capture_reconnect_fixture() -> replay_fixture::ReplayLog {
        replay_fixture::capture_reconnect(crate::executor::run_log::RUN_LOG, "finished")
    }

    pub(crate) fn seed_deleted_fixture(
        bytes: &[u8],
    ) -> (replay_fixture::ReplayLog, replay_fixture::ReplayCleanup) {
        replay_fixture::seed_deleted(crate::executor::run_log::RUN_LOG, "finished", bytes)
    }

    pub(crate) fn seed_replay_run_fixture(
        bytes: &[u8],
    ) -> (replay_fixture::ReplayLog, replay_fixture::ReplayCleanup) {
        replay_fixture::seed_replay_run(crate::executor::run_log::RUN_LOG, "finished", bytes)
    }

    pub(crate) fn seed_replay_fixture(id: &str, bytes: &[u8]) -> replay_fixture::ReplayLog {
        replay_fixture::seed(id, crate::executor::run_log::RUN_LOG, "finished", bytes)
    }

    pub(crate) fn capture_run_fixture(id: &str) -> replay_fixture::RunReplayLog {
        replay_fixture::capture_run(id, crate::executor::run_log::RUN_LOG)
    }

    pub(crate) fn install_watch_fixture(
        id: &str,
        definition: &[u8],
        log: Option<&[u8]>,
        checkpoint: &Map<String, Value>,
    ) {
        watch_fixture::install_fresh(
            id,
            super::snapshot::DEFINITION,
            definition,
            crate::executor::run_log::RUN_LOG,
            log,
            checkpoint,
        );
    }

    pub(crate) fn corrupt_watch_fixture_tree(bytes: &[u8]) {
        watch_fixture::corrupt_saved_watch_tree(super::snapshot::DEFINITION, bytes);
    }

    pub(crate) fn seed_degraded_prefetch_fixture(
        checkpoint: &[u8],
        diagnostic: &[u8],
        lower: &[u8],
        mismatched: &[u8],
    ) {
        prefetch_fixture::seed_chat_prefetch_degraded_by_bad_entry(
            checkpoint,
            &super::stage_errors::name("0001"),
            diagnostic,
            lower,
            mismatched,
        );
    }

    pub(crate) fn write_listing_fixture_finished(id: &str) {
        write_first_entry_finished_marker(id, "finished");
    }

    pub(crate) fn finish_cli_fixture(seed: cli_fixture::Seeded<'_>) {
        seed.with_label("finished");
    }

    pub(crate) fn close_cli_fixture(seed: cli_fixture::Seeded<'_>) {
        seed.with_label("closed");
    }

    pub(crate) fn project_cli_fixture<'a>(
        seed: cli_fixture::Seeded<'a>,
        project_dir: &std::path::Path,
    ) -> cli_fixture::Seeded<'a> {
        let project = crate::config::read_project_identifier(project_dir)
            .expect("read fixture project identifier");
        let label = super::project_label(&project).expect("valid fixture project label");
        seed.with_label(label.as_str())
    }

    pub(crate) fn install_cli_fixture_definition(seed: cli_fixture::Seeded<'_>, bytes: &[u8]) {
        seed.install_definition(super::snapshot::DEFINITION, bytes);
    }

    pub(crate) fn cli_fixture_log(location: &cli_fixture::Location<'_>) -> std::io::Result<String> {
        location.log(crate::executor::run_log::RUN_LOG)
    }

    pub(crate) fn cli_fixture_finished(location: &cli_fixture::Location<'_>) -> bool {
        location.finished("finished")
    }

    pub(crate) fn poll_cli_fixture_finished_log(
        root: &tempfile::TempDir,
    ) -> Option<cli_fixture::FinishedLog<'_>> {
        cli_fixture::poll_finished_log(root, "finished")
    }

    pub(crate) fn append_cli_fixture_log(
        log: cli_fixture::FinishedLog<'_>,
    ) -> (cli_fixture::Location<'_>, impl std::io::Write + use<>) {
        log.append_log(crate::executor::run_log::RUN_LOG)
    }
}
