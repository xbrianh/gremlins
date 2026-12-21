use std::path::Path;

#[derive(Debug)]
pub(super) struct ProjectGuidance {
    pub(super) file_name: &'static str,
    pub(super) text: String,
}

pub(super) fn load(root: &Path, limit: u64) -> Option<ProjectGuidance> {
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    let root = root.canonicalize().ok()?;
    for file_name in ["AGENTS.md", "CLAUDE.md"] {
        let candidate = (|| {
            let path = root.join(file_name).canonicalize().ok()?;
            if !path.starts_with(&root) || !path.is_file() {
                return None;
            }
            let text = std::fs::read_to_string(path).ok()?;
            (!text.is_empty()).then_some(text)
        })();
        let Some(mut text) = candidate else {
            continue;
        };
        if text.len() > limit {
            let mut end = limit;
            while !text.is_char_boundary(end) {
                end -= 1;
            }
            text.truncate(end);
            text.push_str(&format!(
                "\n[{file_name} continues; remaining content omitted.]"
            ));
        }
        return Some(ProjectGuidance { file_name, text });
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn project_guidance_loading_table() {
        let cases = [
            ("neither", None, None, false, 100, None),
            (
                "agents",
                Some("agents"),
                None,
                false,
                100,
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
