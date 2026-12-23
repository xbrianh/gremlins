use super::contracts::{check_writer, BlockingWriters};
use super::contracts::{StateError, StreamChunk, StreamWriter, STREAM_PART_SIZE};
use std::future::Future;
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::fd::AsRawFd;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;

type Flush = Pin<Box<dyn Future<Output = Result<(), StateError>> + Send>>;

#[cfg(test)]
struct WriteHook {
    entered: tokio::sync::oneshot::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

struct LockedFile(std::fs::File);

impl Drop for LockedFile {
    fn drop(&mut self) {
        // A forked child may still hold a descriptor copy, even with CLOEXEC.
        unsafe { libc::flock(self.0.as_raw_fd(), libc::LOCK_UN) };
    }
}

pub(super) struct AppendWriter {
    file: Arc<LockedFile>,
    writers: BlockingWriters,
    pending: Vec<u8>,
    flushing: Option<Flush>,
    poisoned: bool,
    directory: PathBuf,
    root: PathBuf,
    directory_synced: bool,
    pinned: Option<Arc<super::filesystem::pinned::Pin>>,
    owner: Option<Arc<super::filesystem::pinned::TemporaryRoot>>,
    #[cfg(test)]
    hook: Option<WriteHook>,
    #[cfg(test)]
    close_observation: Option<super::resume_history_fixture::CloseObservation>,
}

impl AppendWriter {
    pub(super) fn new(
        path: PathBuf,
        root: PathBuf,
        writers: BlockingWriters,
    ) -> Result<Self, StateError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)?;
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(Self {
            file: Arc::new(LockedFile(file)),
            writers,
            pending: Vec::new(),
            flushing: None,
            poisoned: false,
            directory: path.parent().unwrap().to_path_buf(),
            #[cfg(test)]
            close_observation: super::resume_history_fixture::command_close(&root, &path),
            root,
            directory_synced: false,
            pinned: None,
            owner: None,
            #[cfg(test)]
            hook: None,
        })
    }

    pub(super) fn new_owned(
        path: PathBuf,
        root: PathBuf,
        writers: BlockingWriters,
        owner: Option<Arc<super::filesystem::pinned::TemporaryRoot>>,
    ) -> Result<Self, StateError> {
        let mut writer = Self::new(path, root, writers)?;
        writer.owner = owner;
        Ok(writer)
    }

    pub(super) fn pinned(
        pin: Arc<super::filesystem::pinned::Pin>,
        name: &str,
        writers: BlockingWriters,
        root: PathBuf,
        owner: Option<Arc<super::filesystem::pinned::TemporaryRoot>>,
    ) -> Result<Self, StateError> {
        use rustix::fs::OFlags;
        let file = pin.file(name, OFlags::WRONLY | OFlags::CREATE | OFlags::APPEND)?;
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(Self {
            file: Arc::new(LockedFile(file)),
            writers,
            pending: Vec::new(),
            flushing: None,
            poisoned: false,
            directory: root.clone(),
            root,
            directory_synced: false,
            pinned: Some(pin),
            owner,
            #[cfg(test)]
            hook: None,
            #[cfg(test)]
            close_observation: None,
        })
    }

    fn check(&self) -> Result<(), StateError> {
        if self.poisoned {
            return Err(StateError::Other("stream writer is poisoned".into()));
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl StreamWriter for AppendWriter {
    async fn write(&mut self, bytes: &[u8]) -> Result<(), StateError> {
        self.check()?;
        if self.flushing.is_some() {
            self.flush().await?;
        }
        let room = STREAM_PART_SIZE - self.pending.len();
        if bytes.len() < room {
            self.pending.extend_from_slice(bytes);
            return Ok(());
        }
        let (prefix, remainder) = bytes.split_at(room);
        self.pending.extend_from_slice(prefix);
        self.flush().await?;
        for chunk in remainder.chunks(STREAM_PART_SIZE) {
            self.pending.extend_from_slice(chunk);
            self.flush().await?;
        }
        Ok(())
    }

    async fn flush(&mut self) -> Result<(), StateError> {
        self.check()?;
        if self.flushing.is_none() && !self.pending.is_empty() {
            let bytes = std::mem::take(&mut self.pending);
            let file = self.file.clone();
            let writers = self.writers.clone();
            let owner = self.owner.clone();
            #[cfg(test)]
            let hook = self.hook.take();
            self.flushing = Some(Box::pin(async move {
                writers
                    .run(move |lease| {
                        let _owner = owner;
                        let result = (|| {
                            check_writer(lease)?;
                            let mut file = &file.0;
                            #[cfg(test)]
                            if let Some(hook) = hook {
                                file.write_all(&bytes[..1])?;
                                let _ = hook.entered.send(());
                                hook.release.recv().unwrap();
                                file.write_all(&bytes[1..])?;
                            } else {
                                file.write_all(&bytes)?;
                            }
                            #[cfg(not(test))]
                            file.write_all(&bytes)?;
                            file.flush()?;
                            Ok(())
                        })();
                        drop(file);
                        result
                    })
                    .await
            }));
        }
        let Some(flushing) = self.flushing.as_mut() else {
            return Ok(());
        };
        let result = flushing.await;
        self.flushing = None;
        self.poisoned = result.is_err();
        result
    }

    async fn sync(&mut self) -> Result<(), StateError> {
        self.flush().await?;
        let file = self.file.clone();
        let directories =
            (!self.directory_synced).then(|| (self.directory.clone(), self.root.clone()));
        let writers = self.writers.clone();
        let pin = self.pinned.clone();
        let owner = self.owner.clone();
        self.flushing = Some(Box::pin(async move {
            writers
                .run(move |lease| {
                    let _owner = owner;
                    check_writer(lease)?;
                    crate::core::durable::sync(&file.0)?;
                    if let Some(pin) = pin {
                        pin.sync_directory()?;
                        return Ok(());
                    }
                    if let Some((directory, root)) = directories {
                        // Persist each directory entry that makes the stream reachable,
                        // including shared directories created by another writer.
                        for directory in directory.ancestors() {
                            crate::core::durable::sync(&std::fs::File::open(directory)?)?;
                            if directory == root {
                                break;
                            }
                        }
                    }
                    Ok(())
                })
                .await
        }));
        self.flush().await?;
        self.directory_synced = true;
        Ok(())
    }

    async fn close(mut self: Box<Self>) -> Result<(), StateError> {
        #[cfg(not(test))]
        {
            self.flush().await
        }
        #[cfg(test)]
        {
            let observation = self.close_observation.take();
            if let Some(observation) = &observation {
                observation.entering().await;
            }
            self.flush().await?;
            drop(self);
            if let Some(observation) = observation {
                observation.succeeded();
            }
            Ok(())
        }
    }
}

pub(super) fn read(path: PathBuf, range: std::ops::Range<u64>) -> Result<StreamChunk, StateError> {
    read_file(std::fs::File::open(path)?, range)
}

pub(super) fn read_file(
    mut file: std::fs::File,
    range: std::ops::Range<u64>,
) -> Result<StreamChunk, StateError> {
    let max_bytes = range.end.saturating_sub(range.start);
    let len = file.metadata()?.len();
    let mut bytes = Vec::new();
    if range.start < len && max_bytes != 0 {
        file.seek(SeekFrom::Start(range.start))?;
        file.take(max_bytes.min(len - range.start))
            .read_to_end(&mut bytes)?;
    }
    Ok(StreamChunk { bytes, len })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::state::{contracts::StateStore, FileSystemStateStore};

    #[tokio::test]
    async fn dropped_writer_unlocks_while_fork_child_holds_descriptor() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        let writer = store.append_stream("output").await.unwrap();
        let (parent, child) = std::os::unix::net::UnixStream::pair().unwrap();
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0);
        if pid == 0 {
            // Only async-signal-safe calls are allowed after fork in this runtime.
            let mut byte = 0u8;
            unsafe {
                libc::read(child.as_raw_fd(), (&mut byte as *mut u8).cast(), 1);
                libc::_exit(0);
            }
        }
        drop(child);
        drop(writer);
        store.drain_writers().await;
        let reopened = store.append_stream("output").await;
        let mut parent = parent;
        parent.write_all(b"x").unwrap();
        let mut status = 0;
        assert_eq!(unsafe { libc::waitpid(pid, &mut status, 0) }, pid);
        assert_eq!(status, 0);
        reopened.unwrap().close().await.unwrap();
    }

    #[tokio::test]
    async fn dropped_in_progress_flush_retains_actual_file_lock_and_drains() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        let other = FileSystemStateStore::from_path(dir.path().to_path_buf());
        let path = dir.path().join("output");
        let mut writer = AppendWriter::new(
            path.clone(),
            dir.path().to_path_buf(),
            store.writers.clone(),
        )
        .unwrap();
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        writer.hook = Some(WriteHook {
            entered,
            release: wait,
        });
        writer.write(b"complete").await.unwrap();
        let mut flush = Box::pin(writer.flush());
        assert!(futures::poll!(flush.as_mut()).is_pending());
        started.await.unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"c");
        drop(flush);
        drop(writer);
        assert!(other.append_stream("output").await.is_err());
        let mut drain = Box::pin(store.drain_writers());
        assert!(futures::poll!(drain.as_mut()).is_pending());
        release.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), drain)
            .await
            .unwrap();
        assert_eq!(std::fs::read(path).unwrap(), b"complete");
        other
            .append_stream("output")
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
    }
}
