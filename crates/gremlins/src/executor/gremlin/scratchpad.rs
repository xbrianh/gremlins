//! Descriptor-relative access to run-owned disposable storage.

use super::WorkDir;
use rustix::fs::{self, AtFlags, Dir, FileType, Mode, OFlags};
use std::{ffi::OsStr, io, os::fd::OwnedFd, os::unix::fs::DirBuilderExt, path::Path};

const DIRECTORY: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);

type OpenComponent = fn(&OwnedFd, &OsStr) -> io::Result<OwnedFd>;

pub(super) fn ensure(storage: &WorkDir) -> io::Result<()> {
    if let WorkDir::Persistent(_) = storage {
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(work_root(storage)?)?;
    }
    open_root(storage, ensure_component)?;
    Ok(())
}

pub(super) fn clear(storage: &WorkDir) -> io::Result<()> {
    clear_directory(&open_root(storage, open_component)?)
}

pub(super) fn remove(storage: &WorkDir) -> io::Result<()> {
    let (_, name) = split_path(storage.path())?;
    let parent = open_persistent_parent(storage, open_component)?;
    let root = open_component(&parent, name)?;
    clear_directory(&root)?;
    Ok(fs::unlinkat(&parent, name, AtFlags::REMOVEDIR)?)
}

fn split_path(path: &Path) -> io::Result<(&Path, &OsStr)> {
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::other("scratchpad has no parent"))?;
    let name = path
        .file_name()
        .ok_or_else(|| io::Error::other("scratchpad has no basename"))?;
    Ok((parent, name))
}

fn work_root(storage: &WorkDir) -> io::Result<&Path> {
    let (parent, _) = split_path(storage.path())?;
    parent
        .parent()
        .ok_or_else(|| io::Error::other("scratchpad has no work root"))
}

fn open_persistent_parent(storage: &WorkDir, component: OpenComponent) -> io::Result<OwnedFd> {
    let (parent, _) = split_path(storage.path())?;
    let (_, name) = split_path(parent)?;
    let root = fs::open(
        work_root(storage)?,
        DIRECTORY - OFlags::NOFOLLOW,
        Mode::empty(),
    )?;
    component(&root, name)
}

fn open_root(storage: &WorkDir, component: OpenComponent) -> io::Result<OwnedFd> {
    let (parent, name) = split_path(storage.path())?;
    let parent = match storage {
        WorkDir::Persistent(_) => open_persistent_parent(storage, component)?,
        WorkDir::Temp(_) => fs::open(parent, DIRECTORY - OFlags::NOFOLLOW, Mode::empty())?,
    };
    component(&parent, name)
}

fn open_component(parent: &OwnedFd, name: &OsStr) -> io::Result<OwnedFd> {
    Ok(fs::openat(parent, name, DIRECTORY, Mode::empty())?)
}

fn ensure_component(parent: &OwnedFd, name: &OsStr) -> io::Result<OwnedFd> {
    match open_component(parent, name) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            match fs::mkdirat(parent, name, Mode::RWXU) {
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
