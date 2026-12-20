//! Descriptor-relative access to run-owned disposable storage.

use super::WorkDir;
use rustix::fs::{self, AtFlags, Dir, FileType, Mode, OFlags};
use std::{ffi::OsStr, io, os::fd::OwnedFd};

const DIRECTORY: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);

type OpenComponent = fn(&OwnedFd, &OsStr) -> io::Result<OwnedFd>;

pub(super) fn ensure(storage: &WorkDir) -> io::Result<()> {
    open_root(storage, ensure_component)?;
    Ok(())
}

pub(super) fn clear(storage: &WorkDir) -> io::Result<()> {
    clear_directory(&open_root(storage, open_component)?)
}

fn open_root(storage: &WorkDir, component: OpenComponent) -> io::Result<OwnedFd> {
    let path = storage.path();
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::other("scratchpad has no parent"))?;
    let name = path
        .file_name()
        .ok_or_else(|| io::Error::other("scratchpad has no basename"))?;
    match storage {
        WorkDir::Persistent(_) => {
            let work_root = parent
                .parent()
                .ok_or_else(|| io::Error::other("scratchpad has no work root"))?;
            let root = fs::open(work_root, DIRECTORY - OFlags::NOFOLLOW, Mode::empty())?;
            let managed_parent = component(
                &root,
                parent
                    .file_name()
                    .ok_or_else(|| io::Error::other("scratchpad parent has no basename"))?,
            )?;
            component(&managed_parent, name)
        }
        WorkDir::Temp(_) => {
            let parent = fs::open(parent, DIRECTORY - OFlags::NOFOLLOW, Mode::empty())?;
            component(&parent, name)
        }
    }
}

fn open_component(parent: &OwnedFd, name: &OsStr) -> io::Result<OwnedFd> {
    Ok(fs::openat(parent, name, DIRECTORY, Mode::empty())?)
}

fn ensure_component(parent: &OwnedFd, name: &OsStr) -> io::Result<OwnedFd> {
    match open_component(parent, name) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            match fs::mkdirat(parent, name, Mode::RWXU | Mode::RWXG | Mode::RWXO) {
                Ok(()) | Err(rustix::io::Errno::EXIST) => {}
                Err(error) => return Err(error.into()),
            }
            open_component(parent, name)
        }
        result => result,
    }
}

fn clear_directory(root: &OwnedFd) -> io::Result<()> {
    for entry in Dir::read_from(root)? {
        let entry = entry?;
        let name = entry.file_name();
        if name.to_bytes() == b"." || name.to_bytes() == b".." {
            continue;
        }
        let stat = fs::statat(root, name, AtFlags::SYMLINK_NOFOLLOW)?;
        if FileType::from_raw_mode(stat.st_mode) == FileType::Directory {
            let child = fs::openat(root, name, DIRECTORY, Mode::empty())?;
            clear_directory(&child)?;
            fs::unlinkat(root, name, AtFlags::REMOVEDIR)?;
        } else {
            fs::unlinkat(root, name, AtFlags::empty())?;
        }
    }
    Ok(())
}
