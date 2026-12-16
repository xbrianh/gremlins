use std::collections::HashSet;
use std::path::{Path, PathBuf};

use crate::definition::r#static::expand::DefinitionResolver;
use crate::schemas::error::SchemaError;

/// Resolves static JSON5 references independently of Markdown gremlin discovery.
pub(crate) struct BuiltinResolver;

fn definition_dirs(project_root: &Path) -> Vec<PathBuf> {
    let mut seen = HashSet::new();
    [
        crate::config::project_overlay_dir(project_root),
        project_root.join(crate::config::OVERLAY_DIRNAME),
    ]
    .into_iter()
    .filter(|dir| seen.insert(dir.canonicalize().unwrap_or_else(|_| dir.clone())))
    .collect()
}

fn definition_names(dir: &Path) -> Vec<String> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut names: Vec<_> = entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "json5"))
        .filter_map(|path| path.file_stem()?.to_str().map(String::from))
        .collect();
    names.sort();
    names
}

impl DefinitionResolver for BuiltinResolver {
    fn resolve(&self, name: &str, project_root: &Path) -> Result<PathBuf, SchemaError> {
        let dirs = definition_dirs(project_root);
        for dir in &dirs {
            let candidate = dir.join(format!("{name}.json5"));
            if candidate.exists() {
                return Ok(candidate.canonicalize().unwrap_or(candidate));
            }
        }
        let stages = crate::config::project_overlay_dir(project_root).join("stages");
        let mut names: Vec<_> = dirs.iter().flat_map(|dir| definition_names(dir)).collect();
        names.extend(definition_names(&stages));
        let mut seen = HashSet::new();
        names.retain(|name| seen.insert(name.clone()));
        Err(SchemaError::DefinitionNotFound {
            name: name.to_string(),
            available: format!(
                "gremlin definition {name:?} not found; available: {}",
                names.join(", ")
            ),
        })
    }
}
