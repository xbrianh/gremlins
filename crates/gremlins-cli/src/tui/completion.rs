//! Slash-command, skill-name, and filepath tab-completion for the main input bar.
//!
//! This module owns filesystem access for path completion and pure slash hints.
//! Callers discover skill metadata and retain the inert [`CompletionState`].

use std::path::{Path, PathBuf};

use super::render_context::TooltipRow;

/// Display metadata supplied by the caller; completion never discovers skills.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillEntry {
    pub name: String,
    pub argument_hint: Option<String>,
    pub description: String,
}

fn matching_names<'a>(prefix: &str, skills: impl Iterator<Item = &'a str>) -> Vec<String> {
    let mut names: Vec<String> = super::commands::builtin_names()
        .chain(skills)
        .filter(|name| name.starts_with(prefix) && shlex::try_quote(name).is_ok())
        .map(str::to_owned)
        .collect();
    names.sort();
    names.dedup();
    names
}

/// Pure command-form and skill hints for the first slash word.
/// Active name completion preserves its full candidate set while cycling.
/// Filesystem candidates never become tooltip rows.
pub fn rows(
    input: &str,
    cursor: usize,
    skills: &[SkillEntry],
    controllable: bool,
    completion: Option<&CompletionState>,
) -> Option<Vec<TooltipRow>> {
    if cursor > input.len() || !input.is_char_boundary(cursor) {
        return None;
    }
    use super::commands::{skill_invocation, COMMAND_DESCRIPTIONS};

    let result: Vec<TooltipRow> = if let Some(state) = completion {
        state.name_prefix.as_ref()?;
        state
            .candidates
            .iter()
            .enumerate()
            .filter_map(|(index, candidate)| {
                let name = skill_invocation(candidate.strip_prefix('/')?)?.name;
                let mut row = name_row(&name, skills, controllable);
                row.highlighted = index == state.index;
                Some(row)
            })
            .collect()
    } else if let Some((prefix, _)) = slash_word(input, cursor) {
        matching_names(prefix, skills.iter().map(|skill| skill.name.as_str()))
            .iter()
            .map(|name| name_row(name, skills, controllable))
            .collect()
    } else {
        let invocation = skill_invocation(input.trim_start().strip_prefix('/')?)?;
        if let Some(command) = COMMAND_DESCRIPTIONS
            .iter()
            .find(|command| command.name == invocation.name)
        {
            let applicable = command
                .forms
                .iter()
                .any(|form| form_applies(form, controllable));
            command
                .forms
                .iter()
                .filter(|form| !applicable || form_applies(form, controllable))
                .map(|form| builtin_row(&invocation.name, form, controllable))
                .collect()
        } else if skills.iter().any(|skill| skill.name == invocation.name) {
            vec![name_row(&invocation.name, skills, controllable)]
        } else {
            Vec::new()
        }
    };
    (!result.is_empty()).then_some(result)
}

fn form_applies(form: &super::commands::CommandForm, controllable: bool) -> bool {
    use super::commands::Applicability;
    match form.applicability {
        Applicability::Always => true,
        Applicability::OutsideSelectedExecution => !controllable,
        Applicability::SelectedExecution => controllable,
    }
}

fn collapse_whitespace(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn builtin_row(name: &str, form: &super::commands::CommandForm, controllable: bool) -> TooltipRow {
    TooltipRow {
        invocation: collapse_whitespace(&format!("/{name} {}", form.arguments)),
        summary: collapse_whitespace(form.summary),
        applies: form_applies(form, controllable),
        highlighted: false,
    }
}

fn name_row(name: &str, skills: &[SkillEntry], controllable: bool) -> TooltipRow {
    if let Some(command) = super::commands::COMMAND_DESCRIPTIONS
        .iter()
        .find(|command| command.name == name)
    {
        let form = command
            .forms
            .iter()
            .find(|form| form_applies(form, controllable))
            .unwrap_or(&command.forms[0]);
        return builtin_row(name, form, controllable);
    }
    let quoted = shlex::try_quote(name).expect("parsed names are renderable");
    let skill = skills.iter().find(|skill| skill.name == name);
    let hint = skill.and_then(|skill| skill.argument_hint.as_deref());
    TooltipRow {
        invocation: collapse_whitespace(
            &hint.map_or_else(|| format!("/{quoted}"), |hint| format!("/{quoted} {hint}")),
        ),
        summary: collapse_whitespace(skill.map_or("", |skill| skill.description.as_str())),
        applies: true,
        highlighted: false,
    }
}

/// The result of one completion step.
///
/// The module exposes a pure entry point ([`complete`]) that performs the
/// filesystem listing, and callers store this inert value so subsequent
/// Tab / Shift+Tab presses can cycle through candidates without touching the
/// filesystem again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletionState {
    /// Matching slash commands, quoted skill names, or display-relative paths.
    pub candidates: Vec<String>,
    /// Absolute path word for each entry, parallel to `candidates`:
    /// `absolutes[i]` is the absolute path corresponding to `candidates[i]`.
    /// For commands and skills it is identical to the display candidate.
    pub absolutes: Vec<String>,
    /// Quoted slash-name prefix, computed from logical names; absent for paths.
    name_prefix: Option<String>,
    /// Index of the currently selected candidate.
    pub index: usize,
    /// Byte range in the pre-completion input that the selected candidate
    /// replaces. Names replace the whole slash word; paths replace only the
    /// word prefix through the cursor.
    pub span: std::ops::Range<usize>,
}

impl CompletionState {
    /// Display and substitution prefixes for the current candidate set.
    pub fn common_prefixes(&self) -> (String, String) {
        match &self.name_prefix {
            Some(prefix) => (prefix.clone(), prefix.clone()),
            None => (
                common_prefix(&self.candidates),
                common_prefix(&self.absolutes),
            ),
        }
    }

    /// The candidate currently selected.
    pub fn current(&self) -> &str {
        &self.candidates[self.index]
    }

    /// The absolute path word for the currently selected candidate.
    pub fn current_absolute(&self) -> &str {
        &self.absolutes[self.index]
    }

    /// Advance to the next candidate, wrapping around at the end.
    pub fn advance(&mut self) {
        if !self.candidates.is_empty() {
            self.index = (self.index + 1) % self.candidates.len();
        }
    }

    /// Rewind to the previous candidate, wrapping around at the start.
    pub fn rewind(&mut self) {
        if !self.candidates.is_empty() {
            self.index = (self.index + self.candidates.len() - 1) % self.candidates.len();
        }
    }

    /// Whether `input` currently contains the full [`current`](Self::current)
    /// candidate at [`span`](Self::span).
    ///
    /// This is `false` only for the initial common-prefix state, where the
    /// input holds the shared prefix while `index` previews the first
    /// candidate that will be committed on the next cycle key.
    pub fn contains_current(&self, input: &str) -> bool {
        input
            .get(self.span.clone())
            .is_some_and(|inserted| inserted == self.current())
    }
}

/// Extract the path word being completed.
///
/// The word runs from the byte after the last whitespace boundary before
/// `cursor` through `cursor`. Returns `None` when there is nothing to
/// complete (for example an empty word or a cursor that is not on a
/// `char` boundary).
pub fn path_word(input: &str, cursor: usize) -> Option<&str> {
    if cursor == 0 || cursor > input.len() || !input.is_char_boundary(cursor) {
        return None;
    }
    let before = &input[..cursor];
    let start = before
        .rfind(char::is_whitespace)
        .map(|i| i + before[i..].chars().next().map_or(0, char::len_utf8))
        .unwrap_or(0);
    let word = &input[start..cursor];
    if word.is_empty() {
        return None;
    }
    Some(word)
}

/// Extract the bare name prefix and full range of the first slash word.
///
/// Leading whitespace is allowed. The cursor must follow the initial slash,
/// and another slash anywhere in the whole word makes it a path instead.
pub fn slash_word(input: &str, cursor: usize) -> Option<(&str, std::ops::Range<usize>)> {
    let word = path_word(input, cursor)?;
    let start = cursor - word.len();
    if !input[..start].trim().is_empty() {
        return None;
    }
    let prefix = word.strip_prefix('/')?;
    let end = input[cursor..]
        .find(char::is_whitespace)
        .map_or(input.len(), |offset| cursor + offset);
    if input[start + 1..end].contains('/') {
        return None;
    }
    Some((prefix, start..end))
}

/// Compute the longest common prefix of the candidate set.
///
/// The prefix is computed on `char` boundaries so it never splits a
/// multibyte UTF-8 character.
pub fn common_prefix(candidates: &[String]) -> String {
    let Some(first) = candidates.first() else {
        return String::new();
    };
    let mut end = first.len();
    for candidate in &candidates[1..] {
        let mut n = 0;
        for (a, b) in first.chars().zip(candidate.chars()) {
            if a != b {
                break;
            }
            n += a.len_utf8();
        }
        end = end.min(n);
        if end == 0 {
            break;
        }
    }
    first[..end].to_string()
}

/// Expand a leading `~` in `word` to the operator's home directory.
///
/// Returns the expanded path as owned data when expansion succeeded, and
/// `None` when the word does not start with `~` or the home directory is
/// unavailable.
fn expand_home(word: &str) -> Option<PathBuf> {
    let rest = word.strip_prefix('~')?;
    // Only a bare `~` (or `~/...`) is expanded. `~user` is left to the
    // shell; attempting to list it would produce a noisy candidate path.
    if !rest.is_empty() && !rest.starts_with('/') {
        return None;
    }
    let home = std::env::var_os("HOME").map(PathBuf::from)?;
    Some(if rest.is_empty() {
        home
    } else {
        home.join(rest.trim_start_matches('/'))
    })
}

/// Resolve a listing directory to an absolute path.
///
/// Relative directories are joined onto the process working directory. When
/// the joined path exists, it is resolved through the filesystem so `.` and
/// `..` components follow symlinks exactly as [`std::fs::read_dir`] will.
/// Collapsing `..` lexically would list the wrong directory for
/// `link/../needle` when `link` is a symlink. When the joined path does not
/// exist, the unresolved absolute path is returned unchanged; `complete`
/// then fails to list it and reports the usual silent failure. Returns
/// `None` when the working directory cannot be determined.
fn absolutize(dir: PathBuf) -> Option<PathBuf> {
    if dir.is_absolute() {
        return Some(dir);
    }
    let joined = std::env::current_dir().ok()?.join(dir);
    // `canonicalize` resolves dot components through the filesystem. If the
    // directory does not exist, fall back to the joined path so `complete`
    // keeps its usual silent failure when `read_dir` reports the error.
    match std::fs::canonicalize(&joined) {
        Ok(path) => Some(path),
        Err(_) => Some(joined),
    }
}

/// Normalize a path word for directory listing.
///
/// Returns the directory to list — always absolute — and the partial
/// component that must match entry names. A path with no trailing separator
/// keeps the final component as the partial; a path ending in `/` (or with
/// no component at all) lists inside that directory with an empty partial.
fn split_prefix(word: &str, expanded: PathBuf) -> Option<(PathBuf, String)> {
    let (dir, partial) = if word.ends_with('/') {
        (expanded, String::new())
    } else {
        match (expanded.parent(), expanded.file_name()) {
            (Some(dir), Some(file)) if !dir.as_os_str().is_empty() => {
                (dir.to_path_buf(), file.to_string_lossy().into_owned())
            }
            // The expanded path has no parent (e.g. a bare relative
            // filename); the listing directory is the working directory.
            (_, Some(file)) => (PathBuf::new(), file.to_string_lossy().into_owned()),
            (Some(dir), None) => (dir.to_path_buf(), String::new()),
            (None, None) => (PathBuf::new(), String::new()),
        }
    };
    Some((absolutize(dir)?, partial))
}

/// Build the display-relative path word for a directory entry.
///
/// The directory prefix is everything in `word` up to and including the last
/// `/`, so the result mirrors what the user typed rather than exposing the
/// absolute listing directory. Directory entries receive a trailing `/`.
fn display_path_word(word: &str, name: &str, is_dir: bool) -> String {
    // Bare `~` has no `/` for rfind but we must preserve `~/` so the
    // display candidate mirrors what the operator typed.
    let prefix = if word == "~" {
        "~/"
    } else {
        match word.rfind('/') {
            Some(i) => &word[..=i],
            None => "",
        }
    };
    let mut out = format!("{prefix}{name}");
    if is_dir && !out.ends_with('/') {
        out.push('/');
    }
    out
}

/// Build the full path word for a directory entry.
fn entry_path_word(dir: &Path, name: &str, is_dir: bool) -> String {
    let mut out = dir.join(name).to_string_lossy().into_owned();
    if is_dir && !out.ends_with('/') {
        out.push('/');
    }
    out
}

/// Complete the first slash word using built-ins and supplied skill names.
///
/// Names have no leading slash; names with spaces are shell-quoted. No skill
/// discovery is performed. A second slash, a later word, or no slash matches
/// falls back to filesystem completion.
///
/// The partial component after the final `/` is matched case-sensitively
/// against entry names. Directory entries receive a trailing `/` so a later
/// Tab completes into that directory. Failures are silent and yield an empty
/// candidate list.
pub fn complete(input: &str, cursor: usize, skill_names: &[String]) -> Option<CompletionState> {
    let word = path_word(input, cursor)?;
    if let Some((prefix, span)) = slash_word(input, cursor) {
        let names = matching_names(prefix, skill_names.iter().map(String::as_str));
        if !names.is_empty() {
            let prefix = common_prefix(&names);
            let name_prefix = Some(if prefix.is_empty() {
                "/".to_string()
            } else {
                format!("/{}", shlex::try_quote(&prefix).expect("renderable prefix"))
            });
            let candidates: Vec<String> = names
                .iter()
                .map(|name| format!("/{}", shlex::try_quote(name).expect("renderable name")))
                .collect();
            return Some(CompletionState {
                absolutes: candidates.clone(),
                candidates,
                name_prefix,
                index: 0,
                span,
            });
        }
    }
    // A tilde-prefixed word must expand successfully; otherwise a local
    // directory literally named `~` (or `~user`) could produce candidates.
    let expanded = if word.starts_with('~') {
        expand_home(word)?
    } else {
        PathBuf::from(word)
    };
    // A bare `~` expands to the home directory but has no trailing `/`;
    // treat it like a trailing-slash directory so we list inside home.
    let (dir, partial) = if word == "~" {
        (expanded, String::new())
    } else {
        split_prefix(word, expanded)?
    };

    let entries = match std::fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(_) => return None,
    };

    let mut pairs: Vec<(String, String)> = Vec::new();
    for entry in entries {
        let Ok(entry) = entry else {
            continue;
        };
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if !name.starts_with(&partial) {
            continue;
        }
        // Follow symlinks so a link to a directory still gets a trailing
        // `/` and can be entered on a later Tab.
        let is_dir = std::fs::metadata(entry.path())
            .map(|m| m.is_dir())
            .unwrap_or(false);
        pairs.push((
            display_path_word(word, &name, is_dir),
            entry_path_word(&dir, &name, is_dir),
        ));
    }

    if pairs.is_empty() {
        return None;
    }

    // Sort and dedup by the display form (what Tab cycling previews), keeping
    // the parallel absolute paths aligned with their display candidates.
    pairs.sort_by(|a, b| a.0.cmp(&b.0));
    pairs.dedup_by(|a, b| a.0 == b.0);
    let (candidates, absolutes): (Vec<String>, Vec<String>) = pairs.into_iter().unzip();

    Some(CompletionState {
        candidates,
        absolutes,
        name_prefix: None,
        index: 0,
        span: word_start(input, cursor)..cursor,
    })
}

/// Byte start of the word being completed (kept in sync with [`path_word`]).
fn word_start(input: &str, cursor: usize) -> usize {
    let before = &input[..cursor];
    before
        .rfind(char::is_whitespace)
        .map(|i| i + before[i..].chars().next().map_or(0, char::len_utf8))
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tooltip_rows_table() {
        let skills = vec![
            SkillEntry {
                name: "review".into(),
                argument_hint: Some("  <diff>\n\t [mode]  ".into()),
                description: " Review\n\t changes  ".into(),
            },
            SkillEntry {
                name: "quit".into(),
                argument_hint: None,
                description: "must not shadow builtin".into(),
            },
            SkillEntry {
                name: "review".into(),
                argument_hint: None,
                description: "duplicate".into(),
            },
            SkillEntry {
                name: "bad\0name".into(),
                argument_hint: None,
                description: "unrenderable".into(),
            },
        ];
        let active = CompletionState {
            candidates: vec!["/review".into(), "/mystery".into(), "/quit".into()],
            absolutes: vec![],
            name_prefix: Some("/".into()),
            index: 1,
            span: 0..1,
        };
        let path = CompletionState {
            name_prefix: None,
            ..active.clone()
        };
        let skills = [
            skills,
            vec![SkillEntry {
                name: "query notes".into(),
                argument_hint: Some("<args>".into()),
                description: " Quoted\n skill ".into(),
            }],
        ]
        .concat();
        for (input, cursor, controllable, completion, invocations, applies, highlighted) in [
            (
                "/quit",
                5,
                false,
                None,
                vec!["/quit"],
                vec![true],
                vec![false],
            ),
            (
                "/quit",
                5,
                true,
                None,
                vec!["/quit"],
                vec![true],
                vec![false],
            ),
            (
                "/quit ",
                6,
                false,
                None,
                vec!["/quit"],
                vec![true],
                vec![false],
            ),
            (
                "/quit ",
                6,
                true,
                None,
                vec!["/quit", "/quit <reason>"],
                vec![true, true],
                vec![false, false],
            ),
            (
                "/qu",
                3,
                false,
                None,
                vec!["/'query notes' <args>", "/quit"],
                vec![true, true],
                vec![false, false],
            ),
            (
                "/",
                1,
                false,
                Some(&active),
                vec!["/review <diff> [mode]", "/mystery", "/quit"],
                vec![true, true, true],
                vec![false, true, false],
            ),
            ("/quit", 5, false, Some(&path), vec![], vec![], vec![]),
            (
                "/bg ",
                4,
                false,
                None,
                vec!["/bg", "/bg <id>", "/bg stop <id>"],
                vec![true; 3],
                vec![false; 3],
            ),
            (
                "/review",
                7,
                false,
                None,
                vec!["/review <diff> [mode]"],
                vec![true],
                vec![false],
            ),
            (
                "  /review arg",
                13,
                true,
                None,
                vec!["/review <diff> [mode]"],
                vec![true],
                vec![false],
            ),
            (
                "/'query notes' arg",
                18,
                false,
                None,
                vec!["/'query notes' <args>"],
                vec![true],
                vec![false],
            ),
            (
                "/artifact ",
                10,
                false,
                None,
                vec![
                    "/artifact <id> --list",
                    "/artifact <id> <artifact://uri> [--json-path <path>]",
                ],
                vec![true, true],
                vec![false, false],
            ),
            (
                "/pause ",
                7,
                false,
                None,
                vec!["/pause"],
                vec![false],
                vec![false],
            ),
            ("/unknown", 8, false, None, vec![], vec![], vec![]),
            ("/tmp/x", 6, false, None, vec![], vec![], vec![]),
            ("hello /review", 13, false, None, vec![], vec![], vec![]),
            ("/é", 2, false, None, vec![], vec![], vec![]),
            ("/review", 99, false, None, vec![], vec![], vec![]),
            ("/bad", 4, false, None, vec![], vec![], vec![]),
        ] {
            let actual = rows(input, cursor, &skills, controllable, completion).unwrap_or_default();
            assert_eq!(
                actual
                    .iter()
                    .map(|row| row.invocation.as_str())
                    .collect::<Vec<_>>(),
                invocations,
                "{input}"
            );
            assert_eq!(
                actual.iter().map(|row| row.applies).collect::<Vec<_>>(),
                applies,
                "{input}"
            );
            assert_eq!(
                actual.iter().map(|row| row.highlighted).collect::<Vec<_>>(),
                highlighted,
                "{input}"
            );
            for row in &actual {
                assert_eq!(row.invocation, collapse_whitespace(&row.invocation));
                assert_eq!(row.summary, collapse_whitespace(&row.summary));
                assert_ne!(row.summary, "must not shadow builtin");
                if row.invocation.starts_with("/review") {
                    assert_eq!(row.summary, "Review changes");
                }
            }
        }
        let all = rows("/", 1, &skills, false, None).unwrap();
        assert!(all
            .iter()
            .all(|row| row.summary != "must not shadow builtin"));
        assert_eq!(
            all.iter()
                .filter(|row| row.invocation == "/review <diff> [mode]")
                .count(),
            1
        );
    }

    use std::sync::{Mutex, MutexGuard};

    #[test]
    fn path_word_extracts_after_last_whitespace() {
        let input = "read file na";
        assert_eq!(path_word(input, input.len()), Some("na"));
        assert_eq!(path_word("na", 2), Some("na"));
    }

    #[test]
    fn path_word_at_multibyte_cursor_boundary() {
        let input = "héllo/wörld";
        let cursor = "héllo/wör".len();
        assert_eq!(path_word(input, cursor), Some("héllo/wör"));
        assert!(input.is_char_boundary(cursor));
    }

    #[test]
    fn path_word_rejects_bad_offsets() {
        assert_eq!(path_word("abc", 2), Some("ab"));
        assert_eq!(path_word("aé", 1), Some("a"));
        assert_eq!(path_word("aé", 3), Some("aé"));
        assert_eq!(path_word("aé", 2), None); // inside é
        assert_eq!(path_word("", 0), None);
        assert_eq!(path_word("abc", 4), None);
    }

    #[test]
    fn path_word_honors_cursor_not_input_end() {
        assert_eq!(path_word("hello world x", 13), Some("x"));
        assert_eq!(path_word("hello world x", 12), None); // cursor on the space
    }

    #[test]
    fn path_word_handles_multibyte_whitespace() {
        // U+00A0 (non-breaking space) is two bytes and `char::is_whitespace`.
        let input = "read\u{00a0}file";
        let cursor = input.len();
        assert_eq!(path_word(input, cursor), Some("file"));
        assert_eq!(word_start(input, cursor), "read\u{00a0}".len());
    }

    #[test]
    fn common_prefix_is_longest_byte_prefix() {
        let c = vec![
            "src/app.rs".to_string(),
            "src/auto".to_string(),
            "src/ast.rs".to_string(),
        ];
        assert_eq!(common_prefix(&c), "src/a");
        assert_eq!(common_prefix(&["a".to_string()]), "a");
        assert_eq!(common_prefix(&[]), "");
    }

    #[test]
    fn common_prefix_handles_multibyte() {
        let c = vec!["héllo world".to_string(), "héllo there".to_string()];
        assert_eq!(common_prefix(&c), "héllo ");
    }

    #[test]
    fn common_prefix_never_splits_a_char() {
        // 'é' (U+00E9) and 'ê' (U+00EA) share no common prefix at the char
        // level, but their UTF-8 encodings share the first byte (0xC3).
        let c = vec!["éclair".to_string(), "êclair".to_string()];
        assert_eq!(common_prefix(&c), "");
    }

    #[test]
    fn advance_and_rewind_wrap() {
        let mut state = CompletionState {
            candidates: vec!["a".to_string(), "b".to_string(), "c".to_string()],
            absolutes: vec!["/a".to_string(), "/b".to_string(), "/c".to_string()],
            name_prefix: None,
            index: 2,
            span: 0..1,
        };
        assert_eq!(state.current(), "c");
        assert_eq!(state.current_absolute(), "/c");
        state.advance();
        assert_eq!(state.current(), "a");
        assert_eq!(state.current_absolute(), "/a");
        state.rewind();
        assert_eq!(state.current(), "c");
        state.rewind();
        assert_eq!(state.current(), "b");
    }

    #[test]
    fn tilde_expands_to_home_directory() {
        let home = std::env::var_os("HOME").unwrap();
        let expanded = expand_home("~").unwrap();
        assert_eq!(expanded, PathBuf::from(&home));
        let expanded = expand_home("~/src").unwrap();
        assert_eq!(expanded, PathBuf::from(&home).join("src"));
    }

    #[test]
    fn tilde_user_is_not_expanded() {
        assert!(expand_home("~nobody").is_none());
    }

    /// Process-wide CWD changes affect every test thread, so serialise them
    /// behind a lock and always restore the previous directory on drop —
    /// even on panic.
    static CWD_LOCK: Mutex<()> = Mutex::new(());

    struct CwdGuard {
        prev: PathBuf,
        _lock: MutexGuard<'static, ()>,
    }

    impl CwdGuard {
        fn enter(dir: &Path) -> Self {
            let lock = CWD_LOCK.lock().unwrap_or_else(|e| e.into_inner());
            let prev = std::env::current_dir().expect("current_dir");
            std::env::set_current_dir(dir).expect("set cwd");
            CwdGuard { prev, _lock: lock }
        }
    }

    impl Drop for CwdGuard {
        fn drop(&mut self) {
            let _ = std::env::set_current_dir(&self.prev);
        }
    }

    #[test]
    fn split_prefix_handles_trailing_slash() {
        let (dir, partial) = split_prefix("/src/", PathBuf::from("/src")).unwrap();
        assert_eq!(dir, PathBuf::from("/src"));
        assert_eq!(partial, "");
    }

    #[test]
    fn entry_path_word_terminates_dirs_with_slash() {
        assert_eq!(
            entry_path_word(Path::new("src"), "main.rs", false),
            "src/main.rs"
        );
        assert_eq!(entry_path_word(Path::new("src"), "sub", true), "src/sub/");
    }

    #[test]
    fn slash_completion_cases() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("needle.txt"), "x").unwrap();
        let path_prefix = format!("{}/nee", dir.path().display());
        let path_candidate = format!("{}/needle.txt", dir.path().display());
        let cases = [
            (
                "command and skill prefix",
                "/hel".to_string(),
                4,
                vec!["helper", "help", "helper"],
                vec!["/help".to_string(), "/helper".to_string()],
                Some("/help"),
                None,
            ),
            (
                "single skill",
                "  /unique-skipping arguments".to_string(),
                "  /unique-ski".len(),
                vec!["unique-skill"],
                vec!["/unique-skill".to_string()],
                Some("/unique-skill"),
                Some("  /unique-skill arguments"),
            ),
            (
                "skill with spaces",
                "/rev".to_string(),
                "/rev".len(),
                vec!["review changes", "revert", "review\0invalid"],
                vec!["/revert".to_string(), "/'review changes'".to_string()],
                Some("/rev"),
                None,
            ),
            (
                "quoted common skill prefix",
                "/cod".to_string(),
                "/cod".len(),
                vec!["code review", "code review docs"],
                vec![
                    "/'code review'".to_string(),
                    "/'code review docs'".to_string(),
                ],
                Some("/'code review'"),
                Some("/'code review'"),
            ),
            (
                "second slash uses paths even with matching skill",
                path_prefix.clone(),
                path_prefix.len(),
                vec![path_prefix.strip_prefix('/').unwrap()],
                vec![path_candidate],
                None,
                None,
            ),
        ];
        for (label, input, cursor, names, expected, prefix, replacement) in cases {
            let names: Vec<String> = names.into_iter().map(String::from).collect();
            let state = complete(&input, cursor, &names).expect(label);
            assert_eq!(state.candidates, expected, "{label}");
            let expected_prefix = prefix.unwrap_or(&expected[0]);
            assert_eq!(
                state.common_prefixes(),
                (expected_prefix.to_owned(), expected_prefix.to_owned()),
                "{label}"
            );
            if let Some(expected_line) = replacement {
                let mut line = input.clone();
                line.replace_range(state.span.clone(), &state.candidates[0]);
                assert_eq!(line, expected_line, "{label}");
            }
        }
    }

    #[test]
    fn completion_in_temp_dir_returns_matches() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("apple.txt"), "x").unwrap();
        std::fs::write(dir.path().join("apricot.txt"), "x").unwrap();
        std::fs::write(dir.path().join("banana.txt"), "x").unwrap();

        let input = format!("{}/ap", dir.path().display());
        let state = complete(&input, input.len(), &[]).unwrap();
        let names: Vec<String> = state.candidates.clone();
        assert_eq!(names.len(), 2);
        assert!(names
            .iter()
            .all(|c| c.ends_with("apple.txt") || c.ends_with("apricot.txt")));
        assert_eq!(state.span, 0..input.len());
    }

    #[test]
    fn completion_single_candidate_is_exact() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("unique.txt"), "x").unwrap();

        let input = format!("{}/uniq", dir.path().display());
        let state = complete(&input, input.len(), &[]).unwrap();
        assert_eq!(state.candidates.len(), 1);
        assert_eq!(
            state.current(),
            format!("{}/unique.txt", dir.path().display())
        );
    }

    #[test]
    fn completion_failure_is_silent() {
        let input = "/definitely/not/here/pa";
        assert!(complete(input, input.len(), &[]).is_none());
    }

    #[test]
    fn completion_emits_absolute_candidates_for_relative_and_bare_inputs() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir(tmp.path().join("crates")).unwrap();
        std::fs::write(tmp.path().join("crates").join("gremlins-cli"), "x").unwrap();
        std::fs::write(tmp.path().join("Cargo.toml"), "x").unwrap();
        let _cwd = CwdGuard::enter(tmp.path());

        // A relative prefix lists from an absolute directory while keeping
        // display candidates relative to the typed prefix.
        let input = "crates/gr";
        let state = complete(input, input.len(), &[]).unwrap();
        assert!(!state.candidates.is_empty());
        assert_eq!(state.candidates, vec!["crates/gremlins-cli".to_string()]);
        assert!(state.absolutes.iter().all(|c| Path::new(c).is_absolute()));
        assert!(state.absolutes.iter().all(|c| !c.contains("/./")));
        assert_eq!(
            state.common_prefixes(),
            ("crates/gremlins-cli".to_owned(), state.absolutes[0].clone())
        );

        // A bare filename resolves against the working directory; the display
        // candidate stays bare while the absolute path is fully qualified.
        let input = "Cargo";
        let state = complete(input, input.len(), &[]).unwrap();
        assert_eq!(state.candidates, vec!["Cargo.toml".to_string()]);
        assert_eq!(
            state.absolutes,
            vec![format!(
                "{}/Cargo.toml",
                std::fs::canonicalize(tmp.path()).unwrap().display()
            )]
        );
    }

    /// Regression test: `..` must be resolved by the filesystem, not by
    /// lexically popping path components. When `link` is a symlink to
    /// `target/sub`, completing `link/../needle` lists `target`, so the
    /// candidate is `target/needle` — not `work/needle`.
    #[cfg(unix)]
    #[test]
    fn completion_resolves_parent_through_symlinks() {
        use std::os::unix::fs::symlink;

        let tmp = tempfile::tempdir().unwrap();
        let work = tmp.path().join("work");
        let target = tmp.path().join("target");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::create_dir_all(target.join("sub")).unwrap();
        std::fs::write(work.join("needle"), "work").unwrap();
        std::fs::write(target.join("needle"), "target").unwrap();
        symlink(target.join("sub"), work.join("link")).unwrap();

        let _cwd = CwdGuard::enter(&work);
        let input = "link/../needle";
        let state = complete(input, input.len(), &[]).unwrap();

        assert_eq!(state.candidates, vec!["link/../needle".to_string()]);
        assert_eq!(
            state.absolutes,
            vec![format!(
                "{}/needle",
                std::fs::canonicalize(&target).unwrap().display()
            )]
        );
    }
}
