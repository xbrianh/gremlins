use std::fs::File;
use std::io::Read;
use std::path::{Component, Path};

use rustix::fs::{self, Mode, OFlags};

#[derive(Debug)]
pub(super) struct ProjectGuidance {
    pub(super) file_name: &'static str,
    pub(super) text: String,
}

pub(super) fn load(root: &Path, limit: u64) -> Option<ProjectGuidance> {
    let directory_flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let root_directory = File::from(
        fs::open(
            root,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .ok()?,
    );
    let root = root.canonicalize().ok()?;
    for file_name in ["AGENTS.md", "CLAUDE.md"] {
        let candidate = (|| {
            // Canonicalization selects a target; only descriptor-relative opens
            // authorize access, even if the selected path changes underneath us.
            let path = root.join(file_name).canonicalize().ok()?;
            let target = path.strip_prefix(&root).ok()?;
            let mut components = target.components().peekable();
            components.peek()?;
            let mut file = root_directory.try_clone().ok()?;
            while let Some(component) = components.next() {
                let Component::Normal(name) = component else {
                    return None;
                };
                let flags = if components.peek().is_some() {
                    directory_flags
                } else {
                    OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOFOLLOW | OFlags::CLOEXEC
                };
                file = File::from(fs::openat(&file, name, flags, Mode::empty()).ok()?);
            }
            if !file.metadata().ok()?.is_file() {
                return None;
            }
            if limit == 0 {
                let mut text = String::new();
                file.read_to_string(&mut text).ok()?;
                return (!text.is_empty()).then_some(text);
            }

            let mut bytes = Vec::new();
            file.take(limit.saturating_add(1))
                .read_to_end(&mut bytes)
                .ok()?;
            if bytes.is_empty() {
                return None;
            }
            let truncated = bytes.len() as u64 > limit;
            if truncated {
                bytes.truncate(usize::try_from(limit).ok()?);
                if let Err(error) = std::str::from_utf8(&bytes) {
                    if error.error_len().is_some() {
                        return None;
                    }
                    bytes.truncate(error.valid_up_to());
                }
            }
            let mut text = String::from_utf8(bytes).ok()?;
            if truncated {
                text.push_str(&format!(
                    "\n[{file_name} continues; remaining content omitted.]"
                ));
            }
            Some(text)
        })();
        let Some(text) = candidate else {
            continue;
        };
        return Some(ProjectGuidance { file_name, text });
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn in_root_links_load_guidance() {
        for absolute in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let directory = root.path().join("docs");
            std::fs::create_dir(&directory).unwrap();
            let target = directory.join("guidance.md");
            std::fs::write(&target, "project instructions").unwrap();
            let link_target = if absolute {
                target
            } else {
                std::path::PathBuf::from("docs/guidance.md")
            };
            std::os::unix::fs::symlink(link_target, root.path().join("AGENTS.md")).unwrap();
            assert_eq!(load(root.path(), 0).unwrap().text, "project instructions");
        }
    }

    #[test]
    fn invalid_utf8_falls_back_to_other_guidance() {
        for (bytes, limit) in [
            (&b"invalid\xff text"[..], 100),
            (&b"incomplete\xc3"[..], 100),
            (&b"invalid\xff text"[..], 9),
            (&b"incomplete\xc3"[..], 0),
        ] {
            let root = tempfile::tempdir().unwrap();
            std::fs::write(root.path().join("AGENTS.md"), bytes).unwrap();
            std::fs::write(root.path().join("CLAUDE.md"), "fallback").unwrap();
            assert_eq!(load(root.path(), limit).unwrap().text, "fallback");
        }
    }

    #[test]
    fn project_guidance_loading_table() {
        let cases = [
            ("neither", None, None, false, 100, None),
            (
                "agents",
                Some("agents"),
                None,
                false,
                0,
                Some(("AGENTS.md", "agents")),
            ),
            (
                "claude",
                None,
                Some("claude"),
                false,
                100,
                Some(("CLAUDE.md", "claude")),
            ),
            (
                "both",
                Some("agents"),
                Some("claude"),
                false,
                100,
                Some(("AGENTS.md", "agents")),
            ),
            (
                "empty",
                Some(""),
                Some("claude"),
                false,
                100,
                Some(("CLAUDE.md", "claude")),
            ),
            ("outside link", None, None, true, 100, None),
            (
                "exact fit",
                Some("aé"),
                None,
                false,
                3,
                Some(("AGENTS.md", "aé")),
            ),
            (
                "first character exceeds cap",
                Some("é"),
                Some("claude"),
                false,
                1,
                Some((
                    "AGENTS.md",
                    "\n[AGENTS.md continues; remaining content omitted.]",
                )),
            ),
            (
                "unicode boundary",
                Some("aébc"),
                None,
                false,
                2,
                Some((
                    "AGENTS.md",
                    "a\n[AGENTS.md continues; remaining content omitted.]",
                )),
            ),
        ];
        for (label, agents, claude, external_link, limit, expected) in cases {
            let root = tempfile::tempdir().unwrap();
            let outside = tempfile::NamedTempFile::new().unwrap();
            for (name, text) in [("AGENTS.md", agents), ("CLAUDE.md", claude)] {
                if let Some(text) = text {
                    std::fs::write(root.path().join(name), text).unwrap();
                }
            }
            if external_link {
                std::fs::write(outside.path(), "outside guidance").unwrap();
                std::os::unix::fs::symlink(outside.path(), root.path().join("AGENTS.md")).unwrap();
            }
            let actual = load(root.path(), limit);
            assert_eq!(
                actual
                    .as_ref()
                    .map(|value| (value.file_name, value.text.as_str())),
                expected,
                "{label}"
            );
        }
    }
}
