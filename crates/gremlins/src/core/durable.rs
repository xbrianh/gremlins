use std::fs::File;
use std::io;

/// Flush `file` to stable storage. Unit tests skip the flush: they never
/// survive a power loss, and a full drive flush per state write dominates
/// their run time.
pub(crate) fn sync(file: &File) -> io::Result<()> {
    if cfg!(test) {
        return Ok(());
    }
    file.sync_all()
}
