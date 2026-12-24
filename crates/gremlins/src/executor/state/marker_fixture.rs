//! Fixed physical interventions for marker and diagnostic fixtures.
use std::fs;
use std::io;
use std::path::Path;

#[cfg(test)]
use super::blob_names::DiagnosticSlot;
#[cfg(test)]
use super::contracts::MarkerSlot;
use super::contracts::FINISHED_MARKER;

fn write_completion(directory: &Path, bytes: &[u8]) -> io::Result<()> {
    fs::write(directory.join(FINISHED_MARKER), bytes)
}

#[cfg(test)]
pub(in crate::executor::ownership::state) fn write_finished_bytes(
    directory: &Path,
    bytes: &[u8],
) -> io::Result<()> {
    write_completion(directory, bytes)
}

#[cfg(feature = "store-test-support")]
pub(in crate::executor::ownership::state) fn write_finished_marker(
    directory: &Path,
) -> io::Result<()> {
    write_completion(directory, b"")
}

#[cfg(test)]
pub(in crate::executor::ownership::state) fn read_finished_bytes(
    directory: &Path,
) -> io::Result<Vec<u8>> {
    fs::read(directory.join(FINISHED_MARKER))
}

#[cfg(test)]
pub(in crate::executor::ownership::state) fn finished_exists(directory: &Path) -> bool {
    directory.join(FINISHED_MARKER).exists()
}

#[cfg(all(test, unix))]
pub(in crate::executor::ownership::state) fn self_referential_finished_symlink(directory: &Path) {
    let marker = directory.join(FINISHED_MARKER);
    std::os::unix::fs::symlink(FINISHED_MARKER, &marker).unwrap();
    assert!(marker.try_exists().is_err());
}

#[cfg(test)]
pub(in crate::executor::ownership::state) fn write_closed(directory: &Path) -> io::Result<()> {
    fs::write(directory.join(MarkerSlot::SLOT_1.blob_name()), b"")
}

#[cfg(test)]
pub(in crate::executor::ownership::state) fn closed_is_file(directory: &Path) -> bool {
    directory.join(MarkerSlot::SLOT_1.blob_name()).is_file()
}

#[cfg(test)]
pub(in crate::executor::ownership::state) fn write_diagnostic_bytes(
    directory: &Path,
    suffix: &str,
    bytes: &[u8],
) -> io::Result<()> {
    fs::write(
        directory.join(DiagnosticSlot::new(suffix).blob_name()),
        bytes,
    )
}

#[cfg(test)]
pub(in crate::executor::ownership::state) fn replace_diagnostic_with_directory(
    directory: &Path,
    suffix: &str,
) -> io::Result<()> {
    let diagnostic = directory.join(DiagnosticSlot::new(suffix).blob_name());
    fs::remove_file(&diagnostic)?;
    fs::create_dir(diagnostic)
}
