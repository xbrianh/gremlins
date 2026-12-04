use std::collections::HashMap;
use std::sync::LazyLock;

use regex::Regex;
use thiserror::Error;

use crate::executor::state::{MissingArtifact, StateStore};
use crate::executor::vars;

/// Check whether a raw interpolation value is a `content("...")` expression.
pub(crate) fn is_content_interpolation(raw: &str) -> bool {
    CONTENT_RE.is_match(raw.trim_end().trim_end_matches('?'))
}

/// Reject `content?("...")` — the `?` must follow the closing paren:
/// `content("...")?`.  This is a common typo that silently breaks resolution.
pub(crate) fn validate_interpolation_map(
    map: &HashMap<String, String>,
    stage_name: &str,
) -> Result<(), String> {
    for (key, raw) in map {
        let trimmed = raw.trim();
        if trimmed.starts_with("content?(") {
            return Err(format!(
                "stage {stage_name:?}: interpolation.{key}: \
                 'content?(...)' is not valid; put the '?' after the closing paren: content(\"...\")?"
            ));
        }
    }
    Ok(())
}

/// Split an interpolation map into content-style and filepath-style entries.
pub(crate) fn split_interpolation_map(
    map: &HashMap<String, String>,
) -> (HashMap<String, String>, HashMap<String, String>) {
    let mut content = HashMap::new();
    let mut filepath = HashMap::new();
    for (k, v) in map {
        if is_content_interpolation(v) {
            content.insert(k.clone(), v.clone());
        } else {
            filepath.insert(k.clone(), v.clone());
        }
    }
    (content, filepath)
}

pub(crate) static CONTENT_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"^content\("([^"]+)"(?:,\s*"([^"]+)"(?:,\s*raw=([Tt]rue))?|,\s*raw=([Tt]rue))?\)\s*$"#,
    )
    .unwrap()
});

#[derive(Error, Debug)]
pub enum ResolveError {
    #[error("artifact not bound: {0:?}")]
    MissingArtifact(String),
    #[error(transparent)]
    Other(Box<dyn std::error::Error>),
}

/// Repeating sequences append `~name~iteration[~attempt]` to the parent scope.
fn previous_loop_iter(scope: &str) -> Option<String> {
    let (prefix, last) = scope.rsplit_once('~')?;
    let (parent, iteration, suffix) = if let Ok(iteration) = last.parse::<u32>() {
        (prefix, iteration, String::new())
    } else {
        let (parent, iteration) = prefix.rsplit_once('~')?;
        (parent, iteration.parse().ok()?, format!("~{last}"))
    };
    (iteration > 1).then(|| format!("{parent}~{}{suffix}", iteration - 1))
}

pub async fn resolve_interpolation_map(
    artifacts: &(impl StateStore + ?Sized),
    interpolation_map: &HashMap<String, String>,
    loop_iter: &str,
) -> Result<HashMap<String, String>, ResolveError> {
    let mut result = HashMap::new();
    for (var, raw) in interpolation_map {
        let trimmed = raw.trim_end();
        let optional = trimmed.ends_with('?');
        let raw_clean = trimmed.trim_end_matches('?');

        if let Some(caps) = CONTENT_RE.captures(raw_clean) {
            let mut uri_str = caps.get(1).unwrap().as_str().to_string();
            if !loop_iter.is_empty() {
                uri_str = uri_str.replace("{loop_iter}", loop_iter);
            }
            if uri_str.contains("{prev_loop_iter}") {
                let Some(previous) = previous_loop_iter(loop_iter) else {
                    if optional {
                        result.insert(var.clone(), String::new());
                        continue;
                    }
                    return Err(ResolveError::MissingArtifact(uri_str));
                };
                uri_str = uri_str.replace("{prev_loop_iter}", &previous);
            }
            let json_path = caps.get(2).map(|m| m.as_str());
            let content_raw = caps.get(3).is_some() || caps.get(4).is_some();

            // For optional content(), skip the lookup if the artifact isn't
            // registered — avoids relying on downcast for MissingArtifact,
            // which breaks across the async_trait vtable boundary.
            if optional && !artifacts.is_registered(&uri_str).await {
                log::debug!(
                    "resolve: {var:?} = content({uri_str:?})? -> (empty, artifact not registered)"
                );
                result.insert(var.clone(), String::new());
                continue;
            }

            match artifacts.content(&uri_str, json_path).await {
                Ok(val) => {
                    let trimmed = if content_raw {
                        val
                    } else {
                        val.trim().to_string()
                    };
                    log::debug!(
                        "resolve: {var:?} = content({uri_str:?}) -> {} bytes",
                        trimmed.len()
                    );
                    result.insert(var.clone(), trimmed);
                }
                Err(_e) if optional => {
                    // Shouldn't happen (we already checked is_registered),
                    // but tolerate it gracefully.
                    log::debug!(
                        "resolve: {var:?} = content({uri_str:?})? -> (empty, content failed)"
                    );
                    result.insert(var.clone(), String::new());
                }
                Err(e) => {
                    if let Some(ma) = e.downcast_ref::<MissingArtifact>() {
                        return Err(ResolveError::MissingArtifact(ma.key.clone()));
                    }
                    return Err(ResolveError::Other(e));
                }
            }
            continue;
        }

        // '?' is the key/default separator
        let (key, default): (&str, Option<&str>) = if let Some(pos) = raw.find('?') {
            (&raw[..pos], Some(&raw[pos + 1..]))
        } else {
            (raw, None)
        };
        let mut key = key.to_string();
        if !loop_iter.is_empty() {
            key = key.replace("{loop_iter}", loop_iter);
        }
        match artifacts.data_uri(&key).await {
            Ok(val) => {
                log::debug!("resolve: {var:?} = {key:?} -> {} bytes", val.len());
                result.insert(var.clone(), val);
            }
            Err(_) if default.is_some() => {
                result.insert(var.clone(), default.unwrap_or("").to_string());
                log::debug!("resolve: {var:?} = {key:?}? -> using default");
            }
            Err(e) => {
                return Err(ResolveError::MissingArtifact(e.key.clone()));
            }
        }
    }
    Ok(result)
}

/// Resolve content interpolation and collect artifact checkout keys from
/// an outputs map and interpolation map. Shared by agent and exec paths.
pub(crate) async fn collect_checkout_keys(
    store: &dyn StateStore,
    interpolation_map: &HashMap<String, String>,
    outputs_map: &HashMap<String, String>,
    options: &HashMap<String, serde_json::Value>,
    loop_iter: &str,
    framework_subs: &HashMap<String, String>,
) -> Result<Vec<String>, ResolveError> {
    let str_opts = vars::string_options(options);
    let (content_map, filepath_map) = split_interpolation_map(interpolation_map);
    let content_interpolated = resolve_interpolation_map(store, &content_map, loop_iter).await?;

    let mut uri_subs = content_interpolated;
    uri_subs.extend(framework_subs.clone());

    let mut keys: Vec<String> = Vec::new();
    for raw in outputs_map.values().chain(filepath_map.values()) {
        let resolved = vars::substitute_vars(raw, &str_opts, &uri_subs, framework_subs);
        let resolved = resolved.split('?').next().unwrap_or("");
        let resolved = if loop_iter.is_empty() {
            resolved.to_string()
        } else {
            resolved.replace("{loop_iter}", loop_iter)
        };
        if resolved.starts_with("artifact://") {
            keys.push(resolved);
        }
    }
    Ok(keys)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::state::FileSystemStateStore;
    use std::fs;
    use tempfile::TempDir;

    fn setup_registry() -> (TempDir, FileSystemStateStore) {
        let tmp = TempDir::new().unwrap();
        let artifact_dir = tmp.path().join("artifacts");
        fs::create_dir_all(&artifact_dir).unwrap();
        let state_file = tmp.path().join("state.json");
        fs::write(&state_file, "{}").unwrap();
        let store = FileSystemStateStore::from_path(state_file.parent().unwrap().to_path_buf());
        (tmp, store)
    }

    async fn register_file(store: &FileSystemStateStore, name: &str, content: &str) -> String {
        let uri = crate::artifacts::uri::Uri::parse(&format!("artifact://{name}")).unwrap();
        store.write_into_registry(&uri, content).await.unwrap()
    }

    fn unwrap_result<T>(r: Result<T, ResolveError>) -> T {
        match r {
            Ok(v) => v,
            Err(e) => panic!("unexpected error: {e}"),
        }
    }

    #[tokio::test]
    async fn checkout_keys_preserve_resolution_errors() {
        let (_tmp, store) = setup_registry();
        let interpolation = HashMap::from([(
            "input".to_string(),
            r#"content("artifact://missing")"#.to_string(),
        )]);
        let result = collect_checkout_keys(
            &store,
            &interpolation,
            &HashMap::new(),
            &HashMap::new(),
            "",
            &HashMap::new(),
        )
        .await;
        assert!(
            matches!(result, Err(ResolveError::MissingArtifact(key)) if key == "artifact://missing")
        );
    }

    #[tokio::test]
    async fn test_resolve_bound_key() {
        let (_tmp, reg) = setup_registry();
        let path = register_file(&reg, "mykey", "myval").await;

        let mut map = HashMap::new();
        map.insert("var".to_string(), "artifact://mykey".to_string());

        let result = unwrap_result(resolve_interpolation_map(&reg, &map, "").await);
        assert_eq!(result.get("var").unwrap(), &path);
    }

    #[tokio::test]
    async fn test_resolve_default_fallback() {
        let (_tmp, reg) = setup_registry();

        let mut map = HashMap::new();
        map.insert("var".to_string(), "missing?default_val".to_string());

        let result = unwrap_result(resolve_interpolation_map(&reg, &map, "").await);
        assert_eq!(result.get("var").unwrap(), "default_val");
    }

    #[tokio::test]
    async fn test_resolve_optional_content() {
        let (_tmp, reg) = setup_registry();

        let mut map = HashMap::new();
        map.insert("var".to_string(), r#"content("missing.txt")?"#.to_string());

        let result = unwrap_result(resolve_interpolation_map(&reg, &map, "").await);
        assert_eq!(result.get("var").unwrap(), "");
    }

    #[tokio::test]
    async fn test_resolve_content_with_json_path() {
        let (_tmp, reg) = setup_registry();
        register_file(&reg, "data.json", r#"{"x":{"y":"z"}}"#).await;
        let mut map = HashMap::new();
        map.insert(
            "var".to_string(),
            r#"content("artifact://data.json", "x.y")"#.to_string(),
        );
        let result = unwrap_result(resolve_interpolation_map(&reg, &map, "").await);
        assert_eq!(result.get("var").unwrap(), "z");
    }

    #[tokio::test]
    async fn test_resolve_loop_iter_substitution() {
        let (_tmp, reg) = setup_registry();
        register_file(&reg, "key_0", "val0").await;
        let path_1 = register_file(&reg, "key_1", "val1").await;

        let mut map = HashMap::new();
        map.insert("var".to_string(), "artifact://key_{loop_iter}".to_string());

        let result = unwrap_result(resolve_interpolation_map(&reg, &map, "1").await);
        assert_eq!(result.get("var").unwrap(), &path_1);
    }

    #[tokio::test]
    async fn retry_reads_previous_iteration_feedback() {
        let (_tmp, reg) = setup_registry();
        let first = "1~outer~4~attempt~implement~1~attempt";
        register_file(&reg, &format!("{first}/verdict"), "RETRY").await;
        let map = HashMap::from([(
            "feedback".to_owned(),
            r#"content("artifact://{prev_loop_iter}/verdict")?"#.to_owned(),
        )]);
        for (scope, expected) in [
            (first, ""),
            ("1~outer~4~attempt~implement~2~attempt", "RETRY"),
        ] {
            let inputs = unwrap_result(resolve_interpolation_map(&reg, &map, scope).await);
            assert_eq!(inputs["feedback"], expected);
        }
    }

    #[test]
    fn test_validate_content_question_before_paren() {
        let mut map = HashMap::new();
        map.insert(
            "failure_output".to_string(),
            r#"content?("artifact://loop~1/ci_failure.txt")"#.to_string(),
        );
        let err = validate_interpolation_map(&map, "fix").unwrap_err();
        assert!(
            err.contains("content?(...)") && err.contains("content(\"...\")?"),
            "{err}"
        );
    }

    #[test]
    fn test_validate_valid_syntax_passes() {
        let mut map = HashMap::new();
        map.insert(
            "failure_output".to_string(),
            r#"content("artifact://loop~1/ci_failure.txt")?"#.to_string(),
        );
        validate_interpolation_map(&map, "fix").unwrap();
    }

    // ── trimming behaviour ──

    #[tokio::test]
    async fn test_content_trims_trailing_newline() {
        let (_tmp, reg) = setup_registry();
        // Simulate `echo "hash" > file` — trailing newline
        register_file(&reg, "hash.txt", "abc123\n").await;

        let mut map = HashMap::new();
        map.insert(
            "sha".to_string(),
            r#"content("artifact://hash.txt")"#.to_string(),
        );
        let result = unwrap_result(resolve_interpolation_map(&reg, &map, "").await);
        assert_eq!(result.get("sha").unwrap(), "abc123");
    }

    #[tokio::test]
    async fn test_content_trims_leading_and_trailing_whitespace() {
        let (_tmp, reg) = setup_registry();
        register_file(&reg, "padded.txt", "  \n  hello world  \n  ").await;

        let mut map = HashMap::new();
        map.insert(
            "msg".to_string(),
            r#"content("artifact://padded.txt")"#.to_string(),
        );
        let result = unwrap_result(resolve_interpolation_map(&reg, &map, "").await);
        assert_eq!(result.get("msg").unwrap(), "hello world");
    }

    #[tokio::test]
    async fn test_content_raw_true_preserves_whitespace() {
        let (_tmp, reg) = setup_registry();
        register_file(&reg, "padded.txt", "  hello\n").await;

        let mut map = HashMap::new();
        map.insert(
            "msg".to_string(),
            r#"content("artifact://padded.txt", raw=True)"#.to_string(),
        );
        let result = unwrap_result(resolve_interpolation_map(&reg, &map, "").await);
        assert_eq!(result.get("msg").unwrap(), "  hello\n");
    }

    #[tokio::test]
    async fn test_content_raw_true_lowercase() {
        let (_tmp, reg) = setup_registry();
        register_file(&reg, "padded.txt", "  hi\n").await;

        let mut map = HashMap::new();
        map.insert(
            "msg".to_string(),
            r#"content("artifact://padded.txt", raw=true)"#.to_string(),
        );
        let result = unwrap_result(resolve_interpolation_map(&reg, &map, "").await);
        assert_eq!(result.get("msg").unwrap(), "  hi\n");
    }

    #[tokio::test]
    async fn test_content_raw_true_with_json_path() {
        let (_tmp, reg) = setup_registry();
        register_file(&reg, "data.json", "{\"x\":\"  yo  \"}").await;

        let mut map = HashMap::new();
        map.insert(
            "val".to_string(),
            r#"content("artifact://data.json", "x", raw=True)"#.to_string(),
        );
        let result = unwrap_result(resolve_interpolation_map(&reg, &map, "").await);
        // JSON path returns the value as-is (no extra newline from file I/O)
        assert_eq!(result.get("val").unwrap(), "  yo  ");
    }

    #[tokio::test]
    async fn test_content_without_raw_trims_json_path_value() {
        let (_tmp, reg) = setup_registry();
        register_file(&reg, "data.json", "{\"x\":\"  yo  \"}").await;

        let mut map = HashMap::new();
        map.insert(
            "val".to_string(),
            r#"content("artifact://data.json", "x")"#.to_string(),
        );
        let result = unwrap_result(resolve_interpolation_map(&reg, &map, "").await);
        assert_eq!(result.get("val").unwrap(), "yo");
    }
}
