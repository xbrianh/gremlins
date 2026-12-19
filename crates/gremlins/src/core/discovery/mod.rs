use std::collections::HashSet;
use std::path::{Component, Path, PathBuf};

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

pub(crate) fn markdown_definition_name(path: &Path) -> Option<&str> {
    path.file_name()?
        .to_str()?
        .strip_suffix(".gremlin.md")
        .filter(|name| !name.is_empty())
}

/// The name shown for a definition.
pub(crate) fn definition_display_name(path: &Path) -> Option<String> {
    markdown_definition_name(path)
        .or_else(|| path.file_stem()?.to_str())
        .map(String::from)
}

fn definition_candidates(dir: &Path) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut paths: Vec<_> = entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.is_file() && markdown_definition_name(path).is_some())
        .collect();
    paths.sort();
    paths
}

fn named_definition(dir: &Path, name: &str) -> Option<PathBuf> {
    let mut components = Path::new(name).components();
    let Component::Normal(name) = components.next()? else {
        return None;
    };
    if name.is_empty() || components.next().is_some() {
        return None;
    }
    let path = dir.join(format!("{}.gremlin.md", name.to_str()?));
    path.is_file().then_some(path)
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
    let overlay = project_overlay_dir(&project_root);
    for d in project_definition_dirs_in(overlay.clone(), &project_root) {
        if let Some(candidate) = named_definition(&d, name) {
            return Ok(candidate.canonicalize().unwrap_or(candidate));
        }
    }

    let mut names: Vec<String> = Vec::new();
    for d in project_definition_dirs_in(overlay, &project_root) {
        let mut local_names: Vec<String> = definition_candidates(&d)
            .iter()
            .filter_map(|path| definition_display_name(path))
            .collect();
        local_names.sort();
        names.extend(local_names);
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
    let candidate = PathBuf::from(name_or_path);
    let is_markdown = candidate
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("md"));
    if is_markdown && markdown_definition_name(&candidate).is_none() {
        return Err(DiscoveryError::File { path: candidate });
    }
    if candidate.extension().is_some_and(|ext| ext == "json")
        || is_markdown
        || candidate.components().count() > 1
    {
        let candidate = base_dir.join(candidate);
        let resolved = candidate.canonicalize().unwrap_or(candidate);
        if !resolved.is_file() {
            return Err(DiscoveryError::File { path: resolved });
        }
        return Ok(resolved);
    }

    resolve_definition_name(name_or_path, base_dir)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    use crate::test_support::{EnvGuard, Sandbox};

    /// A throwaway project with an empty `.gremlins/` overlay and isolated config.
    fn setup_dirs() -> (EnvGuard, TempDir) {
        let env = EnvGuard::lock();
        let project = TempDir::new().unwrap();
        let overlay = project.path().join(".gremlins");
        fs::create_dir_all(&overlay).unwrap();
        (env, project)
    }

    fn write_markdown(overlay: &Path, name: &str) -> PathBuf {
        fs::create_dir_all(overlay).unwrap();
        let path = overlay.join(format!("{name}.gremlin.md"));
        fs::write(&path, "# Definition").unwrap();
        path.canonicalize().unwrap()
    }

    #[test]
    fn display_names_use_markdown_name_or_file_stem() {
        assert_eq!(
            definition_display_name(Path::new("overlay/demo.gremlin.md")),
            Some("demo".into())
        );
    }

    #[test]
    fn explicit_markdown_paths() {
        let (_env, project) = setup_dirs();
        let markdown = write_markdown(project.path(), "demo");
        assert_eq!(
            resolve_definition_path(markdown.to_str().unwrap(), project.path().to_path_buf())
                .unwrap(),
            markdown
        );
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
        write_markdown(&overlay, "foo");
        write_markdown(&overlay, "bar");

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
        write_markdown(&overlay, "boss");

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
        let markdown = write_markdown(&overlay, "test");

        let result = resolve_definition_name("test", project.path().to_path_buf()).unwrap();
        assert_eq!(result, markdown);
    }

    #[test]
    fn test_resolve_definition_name_not_found() {
        let (_env, project) = setup_dirs();
        let overlay = project.path().join(".gremlins");
        write_markdown(&overlay, "available");
        let err = resolve_definition_name("nope", project.path().to_path_buf()).unwrap_err();
        assert!(matches!(&err, DiscoveryError::Name { available, .. } if available == "available"));
        let msg = err.to_string();
        assert!(msg.contains("nope"));
        assert!(msg.contains("not found"));
    }

    #[test]
    fn test_resolve_definition_path_bare_name() {
        let (_env, project) = setup_dirs();
        let overlay = project.path().join(".gremlins");
        fs::create_dir_all(&overlay).unwrap();
        let markdown = write_markdown(&overlay, "bare");

        let result = resolve_definition_path("bare", project.path().to_path_buf()).unwrap();
        assert_eq!(result, markdown);
    }

    #[test]
    fn relative_path_uses_requesting_project() {
        let (_env, project) = setup_dirs();
        let expected = write_markdown(&project.path().join(".gremlins"), "demo");
        assert_eq!(
            resolve_definition_path(".gremlins/demo.gremlin.md", project.path().into()).unwrap(),
            expected
        );
    }

    #[test]
    fn test_resolve_definition_path_missing() {
        let (_env, project) = setup_dirs();
        let err = resolve_definition_path("nope.json", project.path().to_path_buf()).unwrap_err();
        assert!(err.to_string().contains("not found"));
    }

    #[test]
    fn test_resolve_definition_path_accepts_generated_json_bundle() {
        let (_env, project) = setup_dirs();
        let overlay = project.path().join(".gremlins");
        fs::create_dir_all(&overlay).unwrap();
        let bundle = overlay.join("bundle.json");
        fs::write(&bundle, r#"{"default_model": "openai/true", "stages": []}"#).unwrap();

        let result =
            resolve_definition_path(bundle.to_str().unwrap(), project.path().to_path_buf())
                .unwrap();
        assert!(result.ends_with("bundle.json"));
    }

    #[test]
    fn listing_filters_sorts_and_prefers_overlay_markdown() {
        let sandbox = Sandbox::new();
        let project = TempDir::new().unwrap();
        let fallback = project.path().join(".gremlins");
        let overlay = project.path().join("custom");
        let preferred = write_markdown(&overlay, "demo");
        let alpha = write_markdown(&overlay, "alpha");
        write_markdown(&fallback, "demo");
        let extra = write_markdown(&fallback, "extra");
        write_markdown(&overlay.join("stages"), "foo");
        fs::create_dir_all(sandbox.join("config")).unwrap();
        fs::write(
            sandbox.join("config/settings.yaml"),
            format!("paths:\n  overlay-dir: {}\n", overlay.display()),
        )
        .unwrap();
        crate::config::init_global().unwrap();

        let owner = crate::definition::StaticDefinition::overlay_for;
        assert_eq!(owner(&preferred), overlay.canonicalize().unwrap());
        let found = resolve_definition_name("extra", project.path().into()).unwrap();
        assert_eq!(owner(&found), fallback.canonicalize().unwrap());
        let other = sandbox.join("other/.gremlins");
        let explicit = write_markdown(&other, "demo");
        fs::write(other.join("settings.yaml"), "paths: {}").unwrap();
        assert!(matches!(
            crate::config::Config::load_for_overlay(&owner(&explicit)),
            Err(crate::config::ConfigError::ProjectDaemonKey { .. })
        ));

        assert_eq!(
            list_definitions(project.path().to_path_buf()),
            vec![
                ("alpha".into(), alpha),
                ("demo".into(), preferred.clone()),
                ("extra".into(), extra),
            ]
        );
        assert_eq!(
            resolve_definition_name("demo", project.path().to_path_buf()).unwrap(),
            preferred
        );
    }
}
