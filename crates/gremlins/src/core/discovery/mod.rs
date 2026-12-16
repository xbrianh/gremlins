use std::collections::HashSet;
use std::path::{Path, PathBuf};

pub mod error;
pub use error::DiscoveryError;

fn project_overlay_dir(project_root: &std::path::Path) -> PathBuf {
    crate::config::project_overlay_dir(project_root)
}

fn project_definition_dirs(project_root: &std::path::Path) -> Vec<PathBuf> {
    project_definition_dirs_in(project_overlay_dir(project_root), project_root)
}

/// Gremlin definitions live in `overlay`, and — for a project that does not use one —
/// directly in `.gremlins/` under `project_root`.
fn project_definition_dirs_in(overlay: PathBuf, project_root: &std::path::Path) -> Vec<PathBuf> {
    let mut dirs: Vec<PathBuf> = Vec::new();
    let mut seen: HashSet<PathBuf> = HashSet::new();
    for d in &[overlay, project_root.join(crate::config::OVERLAY_DIRNAME)] {
        let resolved = d.canonicalize().unwrap_or_else(|_| d.clone());
        if seen.insert(resolved) {
            dirs.push(d.clone());
        }
    }
    dirs
}

/// The name shown for a definition, including directory-based Markdown definitions.
pub(crate) fn definition_display_name(path: &Path) -> Option<String> {
    let name = if path.file_name().is_some_and(|name| name == "GREMLIN.md") {
        path.parent()?.file_name()?
    } else {
        path.file_stem()?
    };
    name.to_str().map(String::from)
}

fn definition_candidates(dir: &Path) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut paths: Vec<_> = entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "json5"))
        .collect();
    paths.sort();
    paths
}

fn named_definition(dir: &Path, name: &str) -> Option<PathBuf> {
    let path = dir.join(format!("{name}.json5"));
    path.exists().then_some(path)
}

pub fn list_definitions(project_root: PathBuf) -> Vec<(String, PathBuf)> {
    let mut results: Vec<(String, PathBuf)> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    for local_dir in project_definition_dirs(&project_root) {
        for path in definition_candidates(&local_dir) {
            if let Some(name) = definition_display_name(&path) {
                if seen.insert(name.clone()) {
                    let resolved = path.canonicalize().unwrap_or(path);
                    results.push((name, resolved));
                }
            }
        }
    }

    results
}

pub fn resolve_definition_name(
    name: &str,
    project_root: PathBuf,
) -> Result<PathBuf, DiscoveryError> {
    resolve_definition_name_in(name, None, project_root)
}

/// [`resolve_definition_name`], with `overlay` chosen by an `explicit` override
/// rather than read from the process environment.
pub fn resolve_definition_name_in(
    name: &str,
    explicit_overlay: Option<&std::path::Path>,
    project_root: PathBuf,
) -> Result<PathBuf, DiscoveryError> {
    let overlay = crate::config::overlay_dir_preferring(explicit_overlay, &project_root);
    for d in project_definition_dirs_in(overlay.clone(), &project_root) {
        if let Some(candidate) = named_definition(&d, name) {
            return Ok(candidate.canonicalize().unwrap_or(candidate));
        }
    }

    // Stage-definition JSON5s live under .gremlins/stages/ and are resolved
    // by load_stage_def_from_dirs, not by gremlin-definition resolution.
    let stages_dir = overlay.join("stages");

    let mut names: Vec<String> = Vec::new();
    for d in project_definition_dirs_in(overlay, &project_root) {
        let mut local_names: Vec<String> = definition_candidates(&d)
            .iter()
            .filter_map(|path| definition_display_name(path))
            .collect();
        local_names.sort();
        names.extend(local_names);
    }
    // Include stages/ names in error listing.
    if let Ok(entries) = std::fs::read_dir(&stages_dir) {
        let mut stems: Vec<String> = entries
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .filter(|p| p.extension().is_some_and(|ext| ext == "json5"))
            .filter_map(|p| p.file_stem().and_then(|s| s.to_str()).map(String::from))
            .collect();
        stems.sort();
        names.extend(stems);
    }
    let mut seen = HashSet::new();
    names.retain(|n| seen.insert(n.clone()));
    let available = names.join(", ");
    Err(DiscoveryError::Name {
        name: name.to_string(),
        available,
    })
}

pub fn resolve_definition_path(
    name_or_path: &str,
    base_dir: PathBuf,
) -> Result<PathBuf, DiscoveryError> {
    resolve_definition_path_in(name_or_path, None, base_dir)
}

/// [`resolve_definition_path`], with `overlay` chosen by an `explicit` override
/// rather than read from the process environment.
pub fn resolve_definition_path_in(
    name_or_path: &str,
    explicit_overlay: Option<&std::path::Path>,
    base_dir: PathBuf,
) -> Result<PathBuf, DiscoveryError> {
    let candidate = PathBuf::from(name_or_path);
    if candidate
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("yaml") || ext.eq_ignore_ascii_case("yml"))
    {
        return Err(DiscoveryError::LegacyYaml { path: candidate });
    }
    let is_markdown = candidate
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("md"));
    if is_markdown
        && candidate
            .file_name()
            .is_none_or(|name| name != "GREMLIN.md")
    {
        return Err(DiscoveryError::File { path: candidate });
    }
    if candidate.extension().is_some_and(|ext| ext == "json5")
        || is_markdown
        || candidate.components().count() > 1
    {
        let candidate = if candidate.is_dir() {
            let markdown = candidate.join("GREMLIN.md");
            if !markdown.is_file() {
                return Err(DiscoveryError::MarkdownDirectory { path: candidate });
            }
            markdown
        } else {
            candidate
        };
        let resolved = candidate.canonicalize().unwrap_or(candidate);
        if !resolved.exists() {
            return Err(DiscoveryError::File { path: resolved });
        }
        return Ok(resolved);
    }

    let overlay = crate::config::overlay_dir_preferring(explicit_overlay, &base_dir);
    let definition_dirs = project_definition_dirs_in(overlay.clone(), &base_dir);
    for d in &definition_dirs {
        if let Some(project_scoped) = named_definition(d, name_or_path) {
            return Ok(project_scoped.canonicalize().unwrap_or(project_scoped));
        }
    }

    // Also search .gremlins/stages/ for stage-definition JSON5s.
    let stages_dir = overlay.join("stages");
    let candidate = stages_dir.join(format!("{}.json5", name_or_path));
    if candidate.exists() {
        return Ok(candidate.canonicalize().unwrap_or(candidate));
    }

    let dirs: Vec<String> = definition_dirs
        .iter()
        .chain(std::iter::once(&stages_dir))
        .map(|d| d.display().to_string())
        .collect();
    Err(DiscoveryError::Path {
        name: name_or_path.to_string(),
        dirs: dirs.join(" or "),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    use crate::test_support::EnvGuard;

    /// A throwaway project with an empty `.gremlins/` overlay. The guard
    /// clears the override variables for the duration, so these tests see the
    /// project's own overlay rather than whatever `GREMLINS_OVERLAY_DIR` a
    /// sibling test left behind.
    fn setup_dirs() -> (EnvGuard, TempDir) {
        let env = EnvGuard::lock();
        let project = TempDir::new().unwrap();
        let overlay = project.path().join(".gremlins");
        fs::create_dir_all(&overlay).unwrap();
        (env, project)
    }

    fn write_markdown(overlay: &Path, name: &str) -> PathBuf {
        let dir = overlay.join(name);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("GREMLIN.md");
        fs::write(&path, "# Definition").unwrap();
        path.canonicalize().unwrap()
    }

    #[test]
    fn display_names_use_markdown_parent_or_file_stem() {
        assert_eq!(
            definition_display_name(Path::new("overlay/demo/GREMLIN.md")),
            Some("demo".into())
        );
    }

    #[test]
    fn explicit_markdown_paths_and_directories() {
        let (_env, project) = setup_dirs();
        let markdown = write_markdown(project.path(), "demo");
        for path in [&markdown, markdown.parent().unwrap()] {
            assert_eq!(
                resolve_definition_path(path.to_str().unwrap(), project.path().to_path_buf())
                    .unwrap(),
                markdown
            );
        }
    }

    #[test]
    fn test_list_definitions_empty() {
        let (_env, project) = setup_dirs();
        let result = list_definitions(project.path().to_path_buf());
        assert!(result.is_empty());
    }

    #[test]
    fn test_list_definitions_project_only() {
        let (_env, project) = setup_dirs();
        let overlay = project.path().join(".gremlins");
        fs::write(overlay.join("foo.json5"), "stages: []").unwrap();
        fs::write(overlay.join("bar.json5"), "stages: []").unwrap();

        let result = list_definitions(project.path().to_path_buf());
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].0, "bar");
        assert_eq!(result[1].0, "foo");
    }

    #[test]
    fn test_list_definitions_project_wins_over_bundled() {
        let (_env, project) = setup_dirs();
        let overlay = project.path().join(".gremlins");
        fs::create_dir_all(&overlay).unwrap();
        fs::write(overlay.join("boss.json5"), "stages: [a]").unwrap();

        let result = list_definitions(project.path().to_path_buf());
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].0, "boss");
        assert!(result[0]
            .1
            .starts_with(overlay.canonicalize().unwrap_or(overlay).as_path()));
    }

    #[test]
    fn test_resolve_definition_name_found_overlay() {
        let (_env, project) = setup_dirs();
        let overlay = project.path().join(".gremlins");
        fs::create_dir_all(&overlay).unwrap();
        fs::write(overlay.join("test.json5"), "stages: []").unwrap();

        let result = resolve_definition_name("test", project.path().to_path_buf()).unwrap();
        assert!(result.ends_with("test.json5"));
    }

    #[test]
    fn test_resolve_definition_name_not_found() {
        let (_env, project) = setup_dirs();
        let err = resolve_definition_name("nope", project.path().to_path_buf()).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("nope"));
        assert!(msg.contains("not found"));
    }

    #[test]
    fn test_resolve_definition_path_bare_name() {
        let (_env, project) = setup_dirs();
        let overlay = project.path().join(".gremlins");
        fs::create_dir_all(&overlay).unwrap();
        fs::write(overlay.join("bare.json5"), "stages: []").unwrap();

        let result = resolve_definition_path("bare", project.path().to_path_buf()).unwrap();
        assert!(result.ends_with("bare.json5"));
    }

    #[test]
    fn test_resolve_definition_path_missing() {
        let (_env, project) = setup_dirs();
        let err = resolve_definition_path("nope.json5", project.path().to_path_buf()).unwrap_err();
        assert!(err.to_string().contains("not found"));
    }

    #[test]
    fn test_resolve_definition_path_rejects_absolute_yaml_path() {
        let (_env, project) = setup_dirs();
        let overlay = project.path().join(".gremlins");
        fs::create_dir_all(&overlay).unwrap();
        let yaml = overlay.join("demo.yaml");
        fs::write(&yaml, "stages: []").unwrap();
        let err = resolve_definition_path(yaml.to_str().unwrap(), project.path().to_path_buf())
            .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("legacy YAML") && msg.contains(".json5"),
            "{msg}"
        );
    }

    #[test]
    fn test_resolve_definition_path_accepts_generated_json_bundle() {
        let (_env, project) = setup_dirs();
        let overlay = project.path().join(".gremlins");
        fs::create_dir_all(&overlay).unwrap();
        let bundle = overlay.join("bundle.json");
        fs::write(&bundle, r#"{"__gremlins_expanded__": true}"#).unwrap();

        let result =
            resolve_definition_path(bundle.to_str().unwrap(), project.path().to_path_buf())
                .unwrap();
        assert!(result.ends_with("bundle.json"));
    }

    #[test]
    fn test_resolve_definition_name_skips_stages_dir() {
        let (_env, project) = setup_dirs();
        let stages = project.path().join(".gremlins").join("stages");
        fs::create_dir_all(&stages).unwrap();
        fs::write(stages.join("foo.json5"), "stages: []").unwrap();

        // Stage JSON5s under .gremlins/stages/ are resolved by
        // load_stage_def_from_dirs, not by gremlin-definition resolution.
        let err = resolve_definition_name("foo", project.path().to_path_buf()).unwrap_err();
        assert!(err.to_string().contains("foo"), "{err}");
    }

    #[test]
    fn explicit_overlay_wins_over_the_env_override() {
        let mut env = EnvGuard::lock();
        let project = TempDir::new().unwrap();
        let project_overlay = project.path().join(".gremlins");
        fs::create_dir_all(&project_overlay).unwrap();
        fs::write(project_overlay.join("demo.json5"), "stages: []").unwrap();

        let explicit = project.path().join("elsewhere");
        fs::create_dir_all(&explicit).unwrap();
        fs::write(explicit.join("demo.json5"), "stages: []").unwrap();

        // A running gremlin's export points at its own overlay; the caller
        // that names one explicitly must still be believed.
        env.set("GREMLINS_OVERLAY_DIR", project_overlay.as_path());
        let found =
            resolve_definition_path_in("demo", Some(&explicit), project.path().to_path_buf())
                .unwrap();
        assert!(
            found.starts_with(explicit.canonicalize().unwrap()),
            "{found:?}"
        );
    }

    #[test]
    fn test_list_definitions_excludes_stages() {
        let (_env, project) = setup_dirs();
        let overlay = project.path().join(".gremlins");
        fs::write(overlay.join("definition.json5"), "stages: []").unwrap();
        let stages = overlay.join("stages");
        fs::create_dir_all(&stages).unwrap();
        fs::write(stages.join("foo.json5"), "stages: []").unwrap();

        let result = list_definitions(project.path().to_path_buf());
        let names: Vec<&str> = result.iter().map(|(n, _)| n.as_str()).collect();
        assert!(names.contains(&"definition"));
        assert!(!names.contains(&"foo"));
    }
}
