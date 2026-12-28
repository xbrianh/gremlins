use std::collections::HashMap;
use std::sync::LazyLock;

use regex::Regex;
use thiserror::Error;

use crate::executor::state::contracts::{ArtifactRead, MissingArtifact};
use crate::executor::vars;

use super::loop_refs::replace_loop_references;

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
fn split_interpolation_map(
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

pub async fn resolve_interpolation_map(
    artifacts: &(impl ArtifactRead + ?Sized),
    interpolation_map: &HashMap<String, String>,
    loop_iter: &str,
    local_paths: &HashMap<String, String>,
) -> Result<HashMap<String, String>, ResolveError> {
    let mut result = HashMap::new();
    for (var, raw) in interpolation_map {
        let trimmed = raw.trim_end();
        let optional = trimmed.ends_with('?');
        let raw_clean = trimmed.trim_end_matches('?');

        if let Some(caps) = CONTENT_RE.captures(raw_clean) {
            let raw_uri = caps.get(1).unwrap().as_str();
            let Some(uri_str) = replace_loop_references(raw_uri, loop_iter) else {
                if optional {
                    result.insert(var.clone(), String::new());
                    continue;
                }
                return Err(ResolveError::MissingArtifact(raw_uri.to_owned()));
            };
            let json_path = caps.get(2).map(|m| m.as_str());
            let content_raw = caps.get(3).is_some() || caps.get(4).is_some();

            if optional && !artifacts.contains(&uri_str).await {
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
        let Some(key) = replace_loop_references(key, loop_iter) else {
            if let Some(default) = default {
                result.insert(var.clone(), default.to_owned());
                continue;
            }
            return Err(ResolveError::MissingArtifact(key.to_owned()));
        };
        match local_paths.get(&key) {
            Some(val) => {
                log::debug!("resolve: {var:?} = {key:?} -> {} bytes", val.len());
                result.insert(var.clone(), val.clone());
            }
            None if default.is_some() => {
                result.insert(var.clone(), default.unwrap_or("").to_string());
                log::debug!("resolve: {var:?} = {key:?}? -> using default");
            }
            None => {
                return Err(ResolveError::MissingArtifact(key));
            }
        }
    }
    Ok(result)
}

/// Resolve content interpolation and collect artifact checkout keys from
/// an outputs map and interpolation map. Shared by agent and exec paths.
pub(crate) async fn collect_checkout_keys(
    store: &(impl ArtifactRead + ?Sized),
    interpolation_map: &HashMap<String, String>,
    outputs_map: &HashMap<String, String>,
    options: &HashMap<String, serde_json::Value>,
    loop_iter: &str,
    framework_subs: &HashMap<String, String>,
) -> Result<Vec<String>, ResolveError> {
    let (mut outputs, inputs) = resolve_checkout_keys(
        store,
        interpolation_map,
        outputs_map,
        options,
        loop_iter,
        framework_subs,
    )
    .await?;
    outputs.extend(inputs);
    Ok(outputs)
}

/// Keep output destinations separate from filepath inputs so callers can choose
/// which absent paths belong in their checkout.
pub(crate) async fn resolve_checkout_keys(
    store: &(impl ArtifactRead + ?Sized),
    interpolation_map: &HashMap<String, String>,
    outputs_map: &HashMap<String, String>,
    options: &HashMap<String, serde_json::Value>,
    loop_iter: &str,
    framework_subs: &HashMap<String, String>,
) -> Result<(Vec<String>, Vec<String>), ResolveError> {
    let str_opts = vars::string_options(options);
    let (content_map, filepath_map) = split_interpolation_map(interpolation_map);
    let content_interpolated =
        resolve_interpolation_map(store, &content_map, loop_iter, &HashMap::new()).await?;

    let mut uri_subs = content_interpolated;
    uri_subs.extend(framework_subs.clone());

    let resolve_key = |raw: &String| {
        let resolved = vars::substitute_vars(raw, &str_opts, &uri_subs, framework_subs);
        let resolved = resolved.split('?').next().unwrap_or("");
        let resolved = replace_loop_references(resolved, loop_iter)?;
        resolved.starts_with("artifact://").then_some(resolved)
    };
    Ok((
        outputs_map.values().filter_map(resolve_key).collect(),
        filepath_map.values().filter_map(resolve_key).collect(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::gremlin::ArtifactReader;
    use crate::executor::state::contracts::StateStore;
    use crate::executor::state::temporary_store;
    use tempfile::TempDir;

    fn setup_registry() -> (TempDir, Box<dyn StateStore + Send + Sync>) {
        (TempDir::new().unwrap(), Box::new(temporary_store()))
    }

    async fn register_file(store: &dyn StateStore, name: &str, content: &str) {
        let uri = crate::artifacts::uri::Uri::parse(&format!("artifact://{name}")).unwrap();
        crate::executor::gremlin::publish_bytes(store, &uri, content.as_bytes())
            .await
            .unwrap();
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
            &ArtifactReader::new(store.as_ref()),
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
    async fn bare_uri_uses_caller_local_path() {
        let (_tmp, reg) = setup_registry();
        let path = "/checkout/mykey".to_owned();
        let paths = HashMap::from([("artifact://mykey".to_owned(), path.clone())]);

        let mut map = HashMap::new();
        map.insert("var".to_string(), "artifact://mykey".to_string());

        let result = unwrap_result(
            resolve_interpolation_map(&ArtifactReader::new(reg.as_ref()), &map, "", &paths).await,
        );
        assert_eq!(result.get("var").unwrap(), &path);
    }

    #[tokio::test]
    async fn test_resolve_default_fallback() {
        let (_tmp, reg) = setup_registry();

        let mut map = HashMap::new();
        map.insert("var".to_string(), "missing?default_val".to_string());

        let result = unwrap_result(
            resolve_interpolation_map(
                &ArtifactReader::new(reg.as_ref()),
                &map,
                "",
                &HashMap::new(),
            )
            .await,
        );
        assert_eq!(result.get("var").unwrap(), "default_val");
    }

    #[tokio::test]
    async fn test_resolve_optional_content() {
        let (_tmp, reg) = setup_registry();

        let mut map = HashMap::new();
        map.insert("var".to_string(), r#"content("missing.txt")?"#.to_string());

        let result = unwrap_result(
            resolve_interpolation_map(
                &ArtifactReader::new(reg.as_ref()),
                &map,
                "",
                &HashMap::new(),
            )
            .await,
        );
        assert_eq!(result.get("var").unwrap(), "");
    }

    #[tokio::test]
    async fn test_resolve_loop_iter_substitution() {
        let (_tmp, reg) = setup_registry();
        let path_1 = "/checkout/key_1".to_owned();
        let paths = HashMap::from([("artifact://key_1".to_owned(), path_1.clone())]);

        let mut map = HashMap::new();
        map.insert("var".to_string(), "artifact://key_{loop_iter}".to_string());

        let result = unwrap_result(
            resolve_interpolation_map(&ArtifactReader::new(reg.as_ref()), &map, "1", &paths).await,
        );
        assert_eq!(result.get("var").unwrap(), &path_1);
    }

    #[tokio::test]
    async fn checkout_keys_resolve_loop_depth() {
        let (_tmp, reg) = setup_registry();
        let inputs = HashMap::from([(
            "outer".to_owned(),
            "artifact://{loop_iter@1-1}/input".to_owned(),
        )]);
        let outputs = HashMap::from([(
            "out".to_owned(),
            "artifact://{loop_iter@0-0}/output".to_owned(),
        )]);
        let mut keys = unwrap_result(
            collect_checkout_keys(
                &ArtifactReader::new(reg.as_ref()),
                &inputs,
                &outputs,
                &HashMap::new(),
                "1~outer~4~inner~3",
                &HashMap::new(),
            )
            .await,
        );
        keys.sort();
        assert_eq!(
            keys,
            [
                "artifact://1~outer~3/input",
                "artifact://1~outer~4~inner~3/output"
            ]
        );
    }

    #[tokio::test]
    async fn empty_scope_uses_optional_fallbacks_for_bare_loop_references() {
        let (_tmp, reg) = setup_registry();
        // A literal unresolved token must not accidentally bind an artifact.
        register_file(reg.as_ref(), "{loop_iter}/note", "unexpected").await;
        let map = HashMap::from([
            (
                "content".to_owned(),
                r#"content("artifact://{loop_iter}/note")?"#.to_owned(),
            ),
            (
                "path".to_owned(),
                "artifact://{loop_iter}/note?fallback".to_owned(),
            ),
        ]);
        let inputs = unwrap_result(
            resolve_interpolation_map(
                &ArtifactReader::new(reg.as_ref()),
                &map,
                "",
                &HashMap::new(),
            )
            .await,
        );
        assert_eq!(inputs["content"], "");
        assert_eq!(inputs["path"], "fallback");
    }

    #[tokio::test]
    async fn retry_reads_previous_iteration_feedback() {
        let (_tmp, reg) = setup_registry();
        let first = "1~outer~4~implement~1";
        register_file(reg.as_ref(), &format!("{first}/verdict"), "RETRY").await;
        let map = HashMap::from([(
            "feedback".to_owned(),
            r#"content("artifact://{loop_iter@0-1}/verdict")?"#.to_owned(),
        )]);
        for (scope, expected) in [(first, ""), ("1~outer~4~implement~2", "RETRY")] {
            let inputs = unwrap_result(
                resolve_interpolation_map(
                    &ArtifactReader::new(reg.as_ref()),
                    &map,
                    scope,
                    &HashMap::new(),
                )
                .await,
            );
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
    async fn test_content_trims_leading_and_trailing_whitespace() {
        let (_tmp, reg) = setup_registry();
        register_file(reg.as_ref(), "padded.txt", "  \n  hello world  \n  ").await;

        let mut map = HashMap::new();
        map.insert(
            "msg".to_string(),
            r#"content("artifact://padded.txt")"#.to_string(),
        );
        let result = unwrap_result(
            resolve_interpolation_map(
                &ArtifactReader::new(reg.as_ref()),
                &map,
                "",
                &HashMap::new(),
            )
            .await,
        );
        assert_eq!(result.get("msg").unwrap(), "hello world");
    }

    #[tokio::test]
    async fn test_content_raw_true_preserves_whitespace() {
        let (_tmp, reg) = setup_registry();
        register_file(reg.as_ref(), "padded.txt", "  hello\n").await;

        let mut map = HashMap::new();
        map.insert(
            "msg".to_string(),
            r#"content("artifact://padded.txt", raw=True)"#.to_string(),
        );
        let result = unwrap_result(
            resolve_interpolation_map(
                &ArtifactReader::new(reg.as_ref()),
                &map,
                "",
                &HashMap::new(),
            )
            .await,
        );
        assert_eq!(result.get("msg").unwrap(), "  hello\n");
    }

    #[tokio::test]
    async fn test_content_raw_true_with_json_path() {
        let (_tmp, reg) = setup_registry();
        register_file(reg.as_ref(), "data.json", "{\"x\":\"  yo  \"}").await;

        let mut map = HashMap::new();
        map.insert(
            "val".to_string(),
            r#"content("artifact://data.json", "x", raw=True)"#.to_string(),
        );
        let result = unwrap_result(
            resolve_interpolation_map(
                &ArtifactReader::new(reg.as_ref()),
                &map,
                "",
                &HashMap::new(),
            )
            .await,
        );
        // JSON path returns the value as-is (no extra newline from file I/O)
        assert_eq!(result.get("val").unwrap(), "  yo  ");
    }

    #[tokio::test]
    async fn test_content_without_raw_trims_json_path_value() {
        let (_tmp, reg) = setup_registry();
        register_file(reg.as_ref(), "data.json", "{\"x\":\"  yo  \"}").await;

        let mut map = HashMap::new();
        map.insert(
            "val".to_string(),
            r#"content("artifact://data.json", "x")"#.to_string(),
        );
        let result = unwrap_result(
            resolve_interpolation_map(
                &ArtifactReader::new(reg.as_ref()),
                &map,
                "",
                &HashMap::new(),
            )
            .await,
        );
        assert_eq!(result.get("val").unwrap(), "yo");
    }
}
