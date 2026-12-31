//! Fixed physical interventions for marker and diagnostic fixtures.
use std::fs;
use std::io;
use std::path::Path;

fn write_completion(directory: &Path, name: &str, bytes: &[u8]) -> io::Result<()> {
    fs::write(directory.join(name), bytes)
}

#[cfg(test)]
pub(in crate::executor::ownership::state) fn write_finished_bytes(
    directory: &Path,
    name: &str,
    bytes: &[u8],
) -> io::Result<()> {
    write_completion(directory, name, bytes)
}

#[cfg(feature = "store-test-support")]
pub(in crate::executor::ownership::state) fn write_finished_marker(
    directory: &Path,
    name: &str,
) -> io::Result<()> {
    write_completion(directory, name, b"")
}

#[cfg(test)]
pub(in crate::executor::ownership::state) fn write_closed(
    directory: &Path,
    name: &str,
) -> io::Result<()> {
    fs::write(directory.join(name), b"")
}
