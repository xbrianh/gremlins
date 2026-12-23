//! Identity-bound, descriptor-relative state namespace access.
use rustix::fs::{self, AtFlags, Dir, FileType, Mode, OFlags};
use std::ffi::OsString;
use std::io::{self, Read, Write};
use std::os::fd::OwnedFd;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

const DIRECTORY: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);

#[derive(Debug)]
pub(in crate::executor::ownership::state) struct FileEvidence {
    file: std::fs::File,
}

#[derive(Debug)]
pub(in crate::executor::ownership::state) struct Pin {
    parent: Arc<OwnedFd>,
    directory: Arc<OwnedFd>,
    parent_path: PathBuf,
    pub(in crate::executor::ownership::state) name: OsString,
    binding_roots: Option<Arc<BindingRoots>>,
}

#[derive(Debug)]
struct BindingRoots {
    evidence: Vec<RootEvidence>,
    aliases: Vec<(PathBuf, PathBuf)>,
    attempt_depth: usize,
}

#[derive(Clone, Copy, Debug)]
enum RootIdentity {
    Local,
    Distinct,
    Unresolved,
    MismatchedParent,
}

#[derive(Debug)]
struct RootEvidence {
    prefix: PathBuf,
    identity: RootIdentity,
}
fn same(a: &fs::Stat, b: &fs::Stat) -> bool {
    a.st_dev == b.st_dev && a.st_ino == b.st_ino
}
fn stale() -> io::Error {
    io::Error::other("state namespace identity changed or is unsafe")
}
pub(super) fn absolute_path(path: &Path) -> io::Result<PathBuf> {
    if path.is_absolute() {
        Ok(path.to_owned())
    } else {
        Ok(std::env::current_dir()?.join(path))
    }
}
#[cfg(target_os = "macos")]
const TRUSTED_ALIASES: [(&str, &str); 2] = [("/tmp", "/private/tmp"), ("/var", "/private/var")];

fn expand_alias(path: &Path, alias: &Path, target: &Path) -> Option<PathBuf> {
    let tail = path.strip_prefix(alias).ok()?;
    (!tail.as_os_str().is_empty()).then(|| target.join(tail))
}

fn trusted_alias(path: &Path) -> PathBuf {
    #[cfg(target_os = "macos")]
    for (alias, target) in TRUSTED_ALIASES {
        if let Some(expanded) = expand_alias(path, Path::new(alias), Path::new(target)) {
            return expanded;
        }
    }
    path.to_owned()
}

fn capture_alias(path: &Path) -> io::Result<Option<(PathBuf, PathBuf)>> {
    #[cfg(target_os = "macos")]
    {
        let Some(Component::Normal(first)) = path.components().nth(1) else {
            return Ok(None);
        };
        let alias = Path::new("/").join(first);
        if path.parent() == Some(Path::new("/"))
            || TRUSTED_ALIASES
                .iter()
                .any(|(known, _)| alias == Path::new(known))
        {
            return Ok(None);
        }
        let root = fs::open("/", DIRECTORY, Mode::empty())?;
        let entry = match fs::statat(&root, first, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(entry) => entry,
            Err(rustix::io::Errno::NOENT) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        if FileType::from_raw_mode(entry.st_mode) == FileType::Symlink {
            for (known, target) in TRUSTED_ALIASES {
                let known = Path::new(known).file_name().ok_or_else(stale)?;
                let trusted = fs::statat(&root, known, AtFlags::SYMLINK_NOFOLLOW)?;
                if FileType::from_raw_mode(trusted.st_mode) == FileType::Symlink
                    && same(&entry, &trusted)
                {
                    return Ok(Some((alias, PathBuf::from(target))));
                }
            }
        }
    }
    #[cfg(not(target_os = "macos"))]
    let _ = path;
    Ok(None)
}
pub(in crate::executor::ownership::state) fn open_directory(path: &Path) -> io::Result<OwnedFd> {
    let path = trusted_alias(&absolute_path(path)?);
    let mut directory = fs::open("/", DIRECTORY, Mode::empty())?;
    for component in path.components() {
        match component {
            Component::RootDir | Component::CurDir => (),
            Component::Normal(name) => {
                directory = fs::openat(&directory, name, DIRECTORY, Mode::empty())?
            }
            Component::ParentDir => {
                // Traverse the directory we actually opened; do not erase the
                // preceding component (which must itself have been safe).
                directory = fs::openat(&directory, "..", DIRECTORY, Mode::empty())?
            }
            _ => return Err(stale()),
        }
    }
    Ok(directory)
}
fn component_path(path: &Path) -> PathBuf {
    path.components()
        .filter(|part| *part != Component::CurDir)
        .collect()
}

fn root_spellings(root: &Path) -> [PathBuf; 2] {
    let root = trusted_alias(&component_path(root));
    let normalized = lexical_path(&root);
    [root, normalized]
}

fn matched_suffix(path: &Path, roots: &[PathBuf]) -> io::Result<Option<PathBuf>> {
    let mut unsafe_suffix = false;
    for root in roots {
        if let Ok(suffix) = path.strip_prefix(root) {
            if suffix.components().any(|part| part == Component::ParentDir) {
                unsafe_suffix = true;
            } else {
                return Ok(Some(component_path(suffix)));
            }
        }
    }
    if unsafe_suffix {
        Err(stale())
    } else {
        Ok(None)
    }
}

fn lexical_path(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for part in path.components() {
        match part {
            Component::ParentDir if normalized.file_name().is_some_and(|name| name != "..") => {
                normalized.pop();
            }
            Component::ParentDir if normalized.has_root() => (),
            Component::CurDir => (),
            part => normalized.push(part.as_os_str()),
        }
    }
    normalized
}

fn binding_spellings(path: &Path) -> io::Result<[PathBuf; 2]> {
    Ok([
        trusted_alias(&component_path(&absolute_path(path)?)),
        binding_absolute(path)?,
    ])
}

fn binding_absolute(path: &Path) -> io::Result<PathBuf> {
    let leading_parents = path
        .components()
        .take_while(|part| matches!(part, Component::CurDir | Component::ParentDir))
        .collect::<PathBuf>();
    if !path.is_absolute() && !leading_parents.as_os_str().is_empty() {
        let anchor = absolute_path(&leading_parents)?;
        let suffix = path.strip_prefix(&leading_parents).map_err(|_| stale())?;
        return Ok(trusted_alias(&component_path(
            &lexical_path(&anchor).join(suffix),
        )));
    }
    Ok(trusted_alias(&component_path(&absolute_path(path)?)))
}

struct DirectoryChain {
    root: PathBuf,
    identities: Vec<fs::Stat>,
}

impl DirectoryChain {
    fn matches_shape(&self, path: &Path) -> bool {
        let mut candidate = path
            .parent()
            .unwrap_or(Path::new("/"))
            .components()
            .filter(|part| *part != Component::RootDir);
        self.root
            .components()
            .filter(|part| *part != Component::RootDir)
            .all(|part| {
                candidate.next().is_some_and(|other| {
                    (part == Component::ParentDir) == (other == Component::ParentDir)
                })
            })
    }
}

fn capture_root(path: &Path, trusted: &DirectoryChain) -> io::Result<Option<RootEvidence>> {
    let mut directory = fs::open("/", DIRECTORY, Mode::empty())?;
    let mut prefix = PathBuf::from("/");
    // The final binding component is a payload, never capture evidence from it.
    let directories = path.parent().unwrap_or(Path::new("/"));
    for (index, (component, (trusted_component, expected))) in directories
        .components()
        .filter(|part| *part != Component::RootDir)
        .zip(
            trusted
                .root
                .components()
                .filter(|part| *part != Component::RootDir)
                .zip(&trusted.identities),
        )
        .enumerate()
    {
        prefix.push(component.as_os_str());
        if component == Component::ParentDir && trusted_component != Component::ParentDir {
            return Ok(Some(RootEvidence {
                prefix,
                identity: RootIdentity::MismatchedParent,
            }));
        }
        let identity =
            match fs::statat(&directory, component.as_os_str(), AtFlags::SYMLINK_NOFOLLOW) {
                Err(rustix::io::Errno::NOENT) => Some(RootIdentity::Distinct),
                Err(_) => Some(RootIdentity::Unresolved),
                Ok(entry) if !same(&entry, expected) => Some(RootIdentity::Distinct),
                Ok(entry) => {
                    match fs::openat(&directory, component.as_os_str(), DIRECTORY, Mode::empty()) {
                        Ok(next) if same(&fs::fstat(&next)?, &entry) => {
                            directory = next;
                            (index + 1 == trusted.identities.len()).then_some(RootIdentity::Local)
                        }
                        _ => Some(RootIdentity::Unresolved),
                    }
                }
            };
        if let Some(identity) = identity {
            return Ok(Some(RootEvidence { prefix, identity }));
        }
    }
    Ok(None)
}

impl BindingRoots {
    fn select(&self, spellings: &[PathBuf; 2], trusted_root: &Path) -> io::Result<Option<PathBuf>> {
        let [_, anchored] = spellings;
        let mut local = None;
        let mut distinct = false;
        let mut unresolved = false;
        for path in spellings {
            let applicable: Vec<_> = self
                .evidence
                .iter()
                .filter_map(|root| {
                    if matches!(root.identity, RootIdentity::MismatchedParent) && path != anchored {
                        return None;
                    }
                    path.strip_prefix(&root.prefix)
                        .ok()
                        .map(|suffix| (root, suffix))
                })
                .collect();
            let most_specific = applicable
                .iter()
                .map(|(root, _)| root.prefix.components().count())
                .max();
            for (root, suffix) in applicable {
                match root.identity {
                    RootIdentity::Local => {
                        if suffix.components().any(|part| part == Component::ParentDir) {
                            return Err(stale());
                        }
                        let suffix = component_path(suffix);
                        if local.as_ref().is_some_and(|previous| previous != &suffix) {
                            return Err(stale());
                        }
                        local = Some(suffix);
                    }
                    RootIdentity::Unresolved | RootIdentity::MismatchedParent => unresolved = true,
                    RootIdentity::Distinct
                        if Some(root.prefix.components().count()) == most_specific =>
                    {
                        let mut depth = 0usize;
                        for part in suffix.components() {
                            match part {
                                Component::Normal(_) => depth += 1,
                                Component::ParentDir => {
                                    depth = depth.checked_sub(1).ok_or_else(stale)?
                                }
                                _ => (),
                            }
                        }
                        distinct = true;
                    }
                    RootIdentity::Distinct => (),
                }
            }
        }
        if unresolved || (local.is_some() && distinct) {
            return Err(stale());
        }
        if local.is_some() || distinct {
            return Ok(local);
        }
        if spellings
            .iter()
            .all(|path| self.is_short(path, trusted_root))
        {
            return Ok(None);
        }
        Err(stale())
    }

    fn is_short(&self, path: &Path, trusted_root: &Path) -> bool {
        if path.components().any(|part| part == Component::ParentDir) {
            return false;
        }
        let depth = self.attempt_depth;
        #[cfg(target_os = "macos")]
        let depth = if (trusted_root.starts_with("/private/tmp")
            || trusted_root.starts_with("/private/var"))
            && !path.starts_with("/private")
        {
            depth.saturating_sub(1)
        } else {
            depth
        };
        #[cfg(not(target_os = "macos"))]
        let _ = trusted_root;
        path.parent()
            .unwrap_or(Path::new("/"))
            .components()
            .filter(|part| *part != Component::RootDir)
            .count()
            < depth
    }
}

impl Pin {
    pub(in crate::executor::ownership::state) fn capture(path: &Path) -> io::Result<Self> {
        let path = absolute_path(path)?;
        let parent_path = path.parent().ok_or_else(stale)?.to_owned();
        let parent = Arc::new(open_directory(&parent_path)?);
        Self::at(
            parent,
            parent_path,
            path.file_name().ok_or_else(stale)?.to_owned(),
        )
    }
    pub(in crate::executor::ownership::state) fn at(
        parent: Arc<OwnedFd>,
        parent_path: PathBuf,
        name: OsString,
    ) -> io::Result<Self> {
        let directory = Arc::new(fs::openat(&*parent, &name, DIRECTORY, Mode::empty())?);
        let pin = Self {
            parent,
            directory,
            parent_path,
            name,
            binding_roots: None,
        };
        pin.validate()?;
        Ok(pin)
    }
    pub(in crate::executor::ownership::state) fn sibling(
        &self,
        name: OsString,
    ) -> io::Result<Self> {
        Self::at(self.parent.clone(), self.parent_path.clone(), name)
    }
    pub(in crate::executor::ownership::state) fn promoted(&self, name: OsString) -> Self {
        Self {
            parent: self.parent.clone(),
            directory: self.directory.clone(),
            parent_path: self.parent_path.clone(),
            name,
            binding_roots: None,
        }
    }
    pub(in crate::executor::ownership::state) fn validate(&self) -> io::Result<()> {
        let current_parent = open_directory(&self.parent_path)?;
        if !same(&fs::fstat(&current_parent)?, &fs::fstat(&*self.parent)?) {
            return Err(stale());
        }
        let entry = fs::statat(&*self.parent, &self.name, AtFlags::SYMLINK_NOFOLLOW)?;
        if !same(&entry, &fs::fstat(&*self.directory)?)
            || FileType::from_raw_mode(entry.st_mode) != FileType::Directory
        {
            return Err(stale());
        }
        Ok(())
    }
    pub(in crate::executor::ownership::state) fn staging_authority(
        &self,
        original_parent: &Path,
    ) -> io::Result<Self> {
        let pin = Self {
            parent: self.parent.clone(),
            directory: self.directory.clone(),
            parent_path: absolute_path(original_parent)?,
            name: self.name.clone(),
            binding_roots: None,
        };
        pin.validate()?;
        Ok(pin)
    }
    pub(in crate::executor::ownership::state) fn capture_binding_roots(
        &self,
        bindings: &[PathBuf],
    ) -> io::Result<Self> {
        self.validate()?;
        let root = self.parent_path.join(&self.name);
        let trusted = [
            self.directory_chain(binding_spellings(&root)?[0].clone())?,
            self.directory_chain(trusted_alias(&lexical_path(&root)))?,
        ];
        let mut evidence = Vec::new();
        let mut aliases = Vec::new();
        for binding in bindings {
            if matches!(
                self.binding_suffix(binding, &self.parent_path.join(&self.name)),
                Ok(Some(_))
            ) {
                continue;
            }
            let mut spellings = binding_spellings(binding)?;
            for spelling in &mut spellings {
                match capture_alias(spelling) {
                    Ok(Some((alias, target))) => {
                        *spelling = expand_alias(spelling, &alias, &target).ok_or_else(stale)?;
                        if !aliases.contains(&(alias.clone(), target.clone())) {
                            aliases.push((alias, target));
                        }
                    }
                    Ok(None) => (),
                    Err(_) => evidence.push(RootEvidence {
                        prefix: spelling.components().take(2).collect(),
                        identity: RootIdentity::Unresolved,
                    }),
                }
            }
            let (absolute, chain) = if trusted[0].matches_shape(&spellings[0]) {
                (&spellings[0], &trusted[0])
            } else {
                let absolute = &spellings[1];
                let chain = trusted
                    .iter()
                    .find(|chain| chain.matches_shape(absolute))
                    .unwrap_or(&trusted[1]);
                (absolute, chain)
            };
            if let Some(root) = capture_root(absolute, chain)? {
                evidence.push(root);
            }
        }
        self.validate()?;
        Ok(Self {
            parent: self.parent.clone(),
            directory: self.directory.clone(),
            parent_path: self.parent_path.clone(),
            name: self.name.clone(),
            binding_roots: Some(Arc::new(BindingRoots {
                evidence,
                aliases,
                attempt_depth: trusted[1].identities.len(),
            })),
        })
    }

    fn directory_chain(&self, root: PathBuf) -> io::Result<DirectoryChain> {
        let mut directory = fs::open("/", DIRECTORY, Mode::empty())?;
        let root_stat = fs::fstat(&directory)?;
        let mut chain = Vec::new();
        for component in root.components() {
            if matches!(component, Component::Normal(_) | Component::ParentDir) {
                directory =
                    fs::openat(&directory, component.as_os_str(), DIRECTORY, Mode::empty())?;
                chain.push(fs::fstat(&directory)?);
            }
        }
        let (attempt, preceding) = chain.split_last().ok_or_else(stale)?;
        let parent = preceding.last().unwrap_or(&root_stat);
        if !same(parent, &fs::fstat(&*self.parent)?)
            || !same(attempt, &fs::fstat(&*self.directory)?)
        {
            return Err(stale());
        }
        Ok(DirectoryChain {
            root,
            identities: chain,
        })
    }

    pub(in crate::executor::ownership::state) fn sync_directory(&self) -> io::Result<()> {
        fs::fsync(&*self.directory)?;
        Ok(())
    }
    pub(in crate::executor::ownership::state) fn binding_suffix(
        &self,
        path: &Path,
        logical_root: &Path,
    ) -> io::Result<Option<PathBuf>> {
        let path = trusted_alias(&component_path(path));
        let pinned_root = self.parent_path.join(&self.name);
        let mut roots = Vec::new();
        roots.extend(root_spellings(logical_root));
        roots.extend(root_spellings(&pinned_root));

        // Match every trusted spelling before rejecting ambiguous parent steps.
        // Only configured roots may be lexically simplified: simplifying a
        // caller's path could erase a symlink traversal and grant local access.
        let direct = matched_suffix(&path, &roots);
        if let Ok(Some(suffix)) = direct.as_ref() {
            return Ok(Some(suffix.clone()));
        }
        let leading_parents = path
            .components()
            .take_while(|part| *part == Component::ParentDir)
            .count();
        let [original_absolute, anchored] = binding_spellings(&path)?;
        if !logical_root.is_absolute() {
            roots.extend(root_spellings(&absolute_path(logical_root)?));
        }
        if let Some(suffix) = matched_suffix(&original_absolute, &roots)? {
            return Ok(Some(suffix));
        }
        let absolute = if self.binding_roots.is_some() {
            anchored.clone()
        } else {
            trusted_alias(&component_path(&absolute_path(&path)?))
        };
        if let Some(suffix) = matched_suffix(&absolute, &roots)? {
            return Ok(Some(suffix));
        }
        direct?;

        if let Some(captured) = &self.binding_roots {
            let spellings = [original_absolute, anchored].map(|mut spelling| {
                for (alias, target) in &captured.aliases {
                    if let Some(expanded) = expand_alias(&spelling, alias, target) {
                        spelling = expanded;
                        break;
                    }
                }
                spelling
            });
            return captured.select(&spellings, &trusted_alias(&lexical_path(&pinned_root)));
        }
        if absolute
            .components()
            .any(|part| part == Component::ParentDir)
        {
            let normalized = trusted_alias(&lexical_path(&absolute));
            for root in roots.iter().filter(|root| root.is_absolute()) {
                let root = trusted_alias(&lexical_path(root));
                if normalized.starts_with(&root) {
                    return Err(stale());
                }
                let mut remaining_parents = leading_parents;
                let mut prefix = PathBuf::new();
                for part in absolute.components() {
                    if part == Component::ParentDir {
                        let before = trusted_alias(&lexical_path(&prefix));
                        let leading_parent = remaining_parents > 0;
                        remaining_parents = remaining_parents.saturating_sub(1);
                        if before.starts_with(&root)
                            || (!leading_parent && root.starts_with(&before))
                        {
                            return Err(stale());
                        }
                    }
                    prefix.push(part.as_os_str());
                }
            }
        }
        Ok(None)
    }

    /// Follow links for metadata only, relative to the selected directory.
    /// Unlike blob/script opens, this permits intermediate and final symlinks.
    /// Missing entries remain errors for the caller to handle.
    pub(in crate::executor::ownership::state) fn is_regular_file(
        &self,
        child: &Path,
    ) -> io::Result<bool> {
        if child
            .components()
            .any(|part| !matches!(part, Component::Normal(_)))
        {
            return Err(stale());
        }
        let child = if child.as_os_str().is_empty() {
            Path::new(".")
        } else {
            child
        };
        let stat = fs::statat(&*self.directory, child, AtFlags::empty())?;
        Ok(FileType::from_raw_mode(stat.st_mode) == FileType::RegularFile)
    }

    pub(in crate::executor::ownership::state) fn entries(
        &self,
    ) -> io::Result<Vec<io::Result<OsString>>> {
        self.validate()?;
        entries(&self.parent)
    }
    fn containing(&self, name: &str, create: bool) -> io::Result<(OwnedFd, OsString)> {
        let path = Path::new(name);
        let leaf = path.file_name().ok_or_else(stale)?.to_owned();
        let mut directory = fs::openat(&*self.directory, ".", DIRECTORY, Mode::empty())?;
        for component in path.parent().unwrap_or(Path::new("")).components() {
            let Component::Normal(component) = component else {
                return Err(stale());
            };
            if create {
                match fs::mkdirat(&directory, component, Mode::RWXU) {
                    Ok(()) | Err(rustix::io::Errno::EXIST) => (),
                    Err(error) => return Err(error.into()),
                }
            }
            if create {
                fs::fsync(&directory)?;
            }
            directory = fs::openat(&directory, component, DIRECTORY, Mode::empty())?;
        }
        Ok((directory, leaf))
    }
    pub(in crate::executor::ownership::state) fn file(
        &self,
        name: &str,
        flags: OFlags,
    ) -> io::Result<std::fs::File> {
        let (parent, leaf) = self.containing(name, flags.contains(OFlags::CREATE))?;
        match fs::statat(&parent, &leaf, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile => {
                return Err(stale())
            }
            Ok(_) | Err(rustix::io::Errno::NOENT) => (),
            Err(error) => return Err(error.into()),
        }
        let fd = fs::openat(
            &parent,
            &leaf,
            flags | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::RUSR | Mode::WUSR,
        )?;
        if FileType::from_raw_mode(fs::fstat(&fd)?.st_mode) != FileType::RegularFile {
            return Err(stale());
        }
        if flags.contains(OFlags::CREATE) {
            fs::fsync(&parent)?;
        }
        Ok(fd.into())
    }
    pub(in crate::executor::ownership::state) fn observe(
        &self,
        name: &str,
    ) -> io::Result<(Vec<u8>, FileEvidence)> {
        let mut file = self.file(name, OFlags::RDONLY)?;
        let (bytes, metadata) = stable_read(&mut file)?;
        self.validate()?;
        self.validate_file_name(name, &file, &metadata)?;
        Ok((bytes, FileEvidence { file }))
    }
    pub(in crate::executor::ownership::state) fn revalidate(
        &self,
        evidence: &FileEvidence,
        bytes: &[u8],
    ) -> io::Result<()> {
        let mut file = self.file("state.json", OFlags::RDONLY)?;
        let (current, metadata) = stable_read(&mut file)?;
        if current != bytes || !same(&fs::fstat(&file)?, &fs::fstat(&evidence.file)?) {
            return Err(stale());
        }
        self.validate()?;
        self.validate_file_name("state.json", &file, &metadata)
    }
    fn validate_file_name(
        &self,
        name: &str,
        file: &std::fs::File,
        metadata: &std::fs::Metadata,
    ) -> io::Result<()> {
        let entry = fs::statat(&*self.directory, name, AtFlags::SYMLINK_NOFOLLOW)?;
        let held = fs::fstat(file)?;
        if FileType::from_raw_mode(entry.st_mode) != FileType::RegularFile
            || !same(&entry, &held)
            || entry.st_size as u64 != metadata.len()
            || entry.st_mtime as i64 != metadata.mtime()
            || entry.st_mtime_nsec as i64 != metadata.mtime_nsec()
            || entry.st_ctime as i64 != metadata.ctime()
            || entry.st_ctime_nsec as i64 != metadata.ctime_nsec()
        {
            return Err(stale());
        }
        Ok(())
    }
    pub(in crate::executor::ownership::state) fn read(&self, name: &str) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        self.file(name, OFlags::RDONLY)?.read_to_end(&mut bytes)?;
        Ok(bytes)
    }
    pub(in crate::executor::ownership::state) fn try_exists(&self, name: &str) -> io::Result<bool> {
        let (parent, leaf) = match self.containing(name, false) {
            Ok(containing) => containing,
            Err(error) if error.raw_os_error() == Some(rustix::io::Errno::NOENT.raw_os_error()) => {
                return Ok(false);
            }
            Err(error) => return Err(error),
        };
        match fs::statat(&parent, &leaf, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) if FileType::from_raw_mode(stat.st_mode) == FileType::Symlink => Err(stale()),
            Ok(_) => Ok(true),
            Err(rustix::io::Errno::NOENT) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }
    pub(in crate::executor::ownership::state) fn optional(
        &self,
        name: &str,
    ) -> io::Result<Option<Vec<u8>>> {
        match self.read(name) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let (parent, leaf) = self.containing(name, false)?;
                match fs::statat(&parent, &leaf, AtFlags::SYMLINK_NOFOLLOW) {
                    Err(rustix::io::Errno::NOENT) => Ok(None),
                    _ => Err(error),
                }
            }
            Err(error) => Err(error),
        }
    }
    pub(in crate::executor::ownership::state) fn publish(
        &self,
        name: &str,
        bytes: &[u8],
    ) -> io::Result<bool> {
        let (parent, leaf) = self.containing(name, true)?;
        let (mut file, mut temporary) = loop {
            let name = OsString::from(format!(
                ".blob_..{}.tmp",
                super::super::durable::rand_hex(16)
            ));
            match fs::openat(
                &parent,
                &name,
                OFlags::WRONLY
                    | OFlags::CREATE
                    | OFlags::EXCL
                    | OFlags::NOFOLLOW
                    | OFlags::NONBLOCK
                    | OFlags::CLOEXEC,
                Mode::RUSR | Mode::WUSR,
            ) {
                Ok(fd) => {
                    break (
                        std::fs::File::from(fd),
                        PublishTemporary {
                            parent,
                            name,
                            present: true,
                        },
                    );
                }
                Err(rustix::io::Errno::EXIST) => continue,
                Err(error) => return Err(error.into()),
            }
        };
        file.write_all(bytes)?;
        file.sync_all()?;
        #[cfg(test)]
        super::super::durable::blob_fault(super::super::durable::BlobFault::BeforeLink)?;
        match fs::linkat(
            &temporary.parent,
            &temporary.name,
            &temporary.parent,
            &leaf,
            AtFlags::empty(),
        ) {
            Ok(()) => {
                let _ = temporary.unlink();
                // Publication is committed already; a sync failure must not
                // remove the destination or replace it on a retry.
                fs::fsync(&temporary.parent)?;
                Ok(true)
            }
            Err(rustix::io::Errno::EXIST) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }
    pub(in crate::executor::ownership::state) fn list(
        &self,
        prefix: &str,
    ) -> io::Result<Vec<String>> {
        let (complete, partial) = prefix
            .rsplit_once('/')
            .map_or(("", prefix), |(base, tail)| (base, tail));
        let mut directory = fs::openat(&*self.directory, ".", DIRECTORY, Mode::empty())?;
        for component in Path::new(complete).components() {
            let Component::Normal(name) = component else {
                return Err(stale());
            };
            directory = match fs::openat(&directory, name, DIRECTORY, Mode::empty()) {
                Ok(directory) => directory,
                Err(rustix::io::Errno::NOENT) => return Ok(Vec::new()),
                Err(error) => return Err(error.into()),
            };
        }
        let mut names = Vec::new();
        let base = if complete.is_empty() {
            String::new()
        } else {
            format!("{complete}/")
        };
        list(&directory, &base, partial, &mut names)?;
        names.sort();
        Ok(names)
    }
    pub(in crate::executor::ownership::state) fn remove(&self) -> io::Result<()> {
        self.validate()?;
        self.remove_validated()
    }
    pub(in crate::executor::ownership::state) fn remove_validated(&self) -> io::Result<()> {
        clear(&self.directory)?;
        self.validate()?;
        fs::unlinkat(&*self.parent, &self.name, AtFlags::REMOVEDIR)?;
        Ok(())
    }
}
// Own both the directory descriptor and the staging name so cleanup never
// resolves a pathname through the ambient filesystem namespace.
struct PublishTemporary {
    parent: OwnedFd,
    name: OsString,
    present: bool,
}
impl PublishTemporary {
    fn unlink(&mut self) -> io::Result<()> {
        fs::unlinkat(&self.parent, &self.name, AtFlags::empty())?;
        self.present = false;
        Ok(())
    }
}
impl Drop for PublishTemporary {
    fn drop(&mut self) {
        if self.present {
            let _ = self.unlink();
        }
    }
}

fn directory_names(directory: &OwnedFd) -> io::Result<Vec<OsString>> {
    let mut names = Vec::new();
    let fresh = fs::openat(directory, ".", DIRECTORY, Mode::empty())?;
    for entry in Dir::read_from(&fresh)? {
        let entry = entry?;
        let name = entry.file_name();
        if name.to_bytes() != b"." && name.to_bytes() != b".." {
            names.push(OsString::from_vec(name.to_bytes().to_vec()));
        }
    }
    Ok(names)
}
fn list(
    directory: &OwnedFd,
    base: &str,
    partial: &str,
    output: &mut Vec<String>,
) -> io::Result<()> {
    for name in directory_names(directory)? {
        if !name.as_bytes().starts_with(partial.as_bytes()) {
            continue;
        }
        let text = name.to_str().ok_or_else(stale)?;
        if super::is_publish_temp_blob(text) {
            continue;
        }
        let relative = format!("{base}{text}");
        let stat = fs::statat(directory, &name, AtFlags::SYMLINK_NOFOLLOW)?;
        match FileType::from_raw_mode(stat.st_mode) {
            FileType::Directory => {
                let child = fs::openat(directory, &name, DIRECTORY, Mode::empty())?;
                if !same(&stat, &fs::fstat(&child)?) {
                    return Err(stale());
                }
                list(&child, &format!("{relative}/"), "", output)?;
            }
            FileType::RegularFile => output.push(relative),
            _ => return Err(stale()),
        }
    }
    Ok(())
}
fn clear(directory: &OwnedFd) -> io::Result<()> {
    for name in directory_names(directory)? {
        let stat = fs::statat(directory, &name, AtFlags::SYMLINK_NOFOLLOW)?;
        if FileType::from_raw_mode(stat.st_mode) == FileType::Directory {
            let child = fs::openat(directory, &name, DIRECTORY, Mode::empty())?;
            if !same(&stat, &fs::fstat(&child)?) {
                return Err(stale());
            }
            clear(&child)?;
            if !same(
                &stat,
                &fs::statat(directory, &name, AtFlags::SYMLINK_NOFOLLOW)?,
            ) {
                return Err(stale());
            }
            fs::unlinkat(directory, &name, AtFlags::REMOVEDIR)?;
        } else {
            fs::unlinkat(directory, &name, AtFlags::empty())?;
        }
    }
    Ok(())
}

pub(in crate::executor::ownership::state) fn entries(
    directory: &OwnedFd,
) -> io::Result<Vec<io::Result<OsString>>> {
    let fresh = fs::openat(directory, ".", DIRECTORY, Mode::empty())?;
    let mut names = Vec::new();
    for entry in Dir::read_from(&fresh)? {
        match entry {
            Ok(entry) => {
                let name = entry.file_name();
                if name.to_bytes() != b"." && name.to_bytes() != b".." {
                    names.push(Ok(OsString::from_vec(name.to_bytes().to_vec())));
                }
            }
            Err(error) => names.push(Err(error.into())),
        }
    }
    Ok(names)
}

fn stable_read(file: &mut std::fs::File) -> io::Result<(Vec<u8>, std::fs::Metadata)> {
    let before = file.metadata()?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    let after = file.metadata()?;
    if before.len() != bytes.len() as u64
        || before.len() != after.len()
        || before.mtime() != after.mtime()
        || before.mtime_nsec() != after.mtime_nsec()
        || before.ctime() != after.ctime()
        || before.ctime_nsec() != after.ctime_nsec()
    {
        return Err(stale());
    }
    Ok((bytes, after))
}

pub(in crate::executor::ownership::state) struct TemporaryRoot {
    path: PathBuf,
    pin: Arc<Pin>,
}
impl TemporaryRoot {
    pub(super) fn new(temporary: tempfile::TempDir) -> Result<Self, super::StateError> {
        let path = temporary.keep();
        let pin = match Pin::capture(&path) {
            Ok(pin) => Arc::new(pin),
            Err(error) => {
                log::warn!(
                    "temporary state {} could not be safely bound: {error}",
                    path.display()
                );
                return Err(super::physical_error(
                    "temporary state ownership unavailable",
                    error,
                ));
            }
        };
        Ok(Self { path, pin })
    }
    pub(super) fn path(&self) -> &Path {
        &self.path
    }
    pub(super) fn pin(&self) -> &Arc<Pin> {
        &self.pin
    }
}
impl Drop for TemporaryRoot {
    fn drop(&mut self) {
        if let Err(error) = self.pin.remove() {
            if error.kind() != io::ErrorKind::NotFound {
                log::warn!("temporary state {} retained: {error}", self.path.display());
            }
        }
    }
}
