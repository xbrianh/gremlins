use crate::interpolation::{is_shell_reference, resolve_key, VAR_SUB_RE};
use std::collections::HashMap;

/// Convert every JSON value to its natural string form for substitution.
/// Strings pass through, numbers use `to_string()`, booleans become
/// "true"/"false", null becomes "null", and arrays/objects are
/// serialized as compact JSON.
pub fn string_options(options: &HashMap<String, serde_json::Value>) -> HashMap<String, String> {
    options
        .iter()
        .map(|(k, v)| {
            let s = match v {
                serde_json::Value::String(s) => s.clone(),
                serde_json::Value::Number(n) => n.to_string(),
                serde_json::Value::Bool(b) => b.to_string(),
                serde_json::Value::Null => "null".to_string(),
                serde_json::Value::Array(arr) => {
                    serde_json::to_string(arr).unwrap_or_else(|_| "[]".to_string())
                }
                serde_json::Value::Object(obj) => {
                    serde_json::to_string(obj).unwrap_or_else(|_| "{}".to_string())
                }
            };
            (k.clone(), s)
        })
        .collect()
}

/// Substitute `{var}` tokens in `text` using the same resolution order:
/// string options → extra (bind/interpolation) → framework_subs.
/// Framework subs win on exact-key collision. Exact token names take precedence
/// over interchangeable hyphen/underscore aliases.
pub fn substitute_vars(
    text: &str,
    string_options: &HashMap<String, String>,
    extra: &HashMap<String, String>,
    framework_subs: &HashMap<String, String>,
) -> String {
    resolve_vars(text, string_options, extra, framework_subs, |_, value| {
        value.to_string()
    })
}

fn resolve_vars(
    text: &str,
    string_options: &HashMap<String, String>,
    extra: &HashMap<String, String>,
    framework_subs: &HashMap<String, String>,
    mut replacement: impl FnMut(&str, &str) -> String,
) -> String {
    let mut subs: HashMap<String, String> = HashMap::new();
    subs.extend(string_options.iter().map(|(k, v)| (k.clone(), v.clone())));
    subs.extend(extra.iter().map(|(k, v)| (k.clone(), v.clone())));
    subs.extend(framework_subs.iter().map(|(k, v)| (k.clone(), v.clone())));

    VAR_SUB_RE
        .replace_all(text, |caps: &regex::Captures| {
            let start = caps.get(0).unwrap().start();
            if is_shell_reference(text, start) {
                return caps.get(0).unwrap().as_str().to_string();
            }
            let key = caps.get(1).unwrap().as_str();
            if let Some(resolved_key) = resolve_key(key, subs.keys()) {
                return replacement(resolved_key, &subs[resolved_key]);
            }
            caps.get(0).unwrap().as_str().to_string()
        })
        .to_string()
}

/// Sanitize a key into a `GREMLINS_<KEY>` environment variable name:
/// uppercase, every non-ASCII-alphanumeric character mapped to `_`.
fn sanitize_key(key: &str) -> String {
    let sanitized: String = key
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_uppercase()
            } else {
                '_'
            }
        })
        .collect();
    format!("GREMLINS_{}", sanitized)
}

/// Substitute `{var}` tokens in `text` with `${GREMLINS_<KEY>}` environment
/// variable references instead of literal values. Populates `env_map` with
/// `GREMLINS_<KEY> → value` entries and tracks name assignments in
/// `key_to_env` so that repeated calls with the same
/// accumulators produce consistent env var names.
///
/// Uses the same resolution order as [`substitute_vars`]: string options →
/// extra → framework_subs (framework wins for exact keys). Hyphens and
/// underscores are interchangeable after exact lookup. `${key}` is left verbatim,
/// `{{key}}` becomes `{${GREMLINS_KEY}}`, unknown tokens left verbatim.
pub fn substitute_vars_to_env(
    text: &str,
    string_options: &HashMap<String, String>,
    extra: &HashMap<String, String>,
    framework_subs: &HashMap<String, String>,
    env_map: &mut HashMap<String, String>,
    key_to_env: &mut HashMap<String, String>,
) -> String {
    resolve_vars(
        text,
        string_options,
        extra,
        framework_subs,
        |resolved_key, value| {
            if let Some(env_name) = key_to_env.get(resolved_key) {
                return format!("${{{}}}", env_name);
            }
            let base = sanitize_key(resolved_key);
            // Allocate a unique env-var name, checking env_map so that
            // keys whose sanitized names collide with an already-assigned
            // suffixed name (e.g. a_1 vs a-1 vs a_1_1) never overwrite.
            let mut suffix: u32 = 0;
            let env_name = loop {
                let candidate = if suffix == 0 {
                    base.clone()
                } else {
                    format!("{}_{}", base, suffix)
                };
                if !env_map.contains_key(&candidate) {
                    break candidate;
                }
                suffix += 1;
            };
            key_to_env.insert(resolved_key.to_string(), env_name.clone());
            env_map.insert(env_name.clone(), value.to_string());
            format!("${{{}}}", env_name)
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_substitute_vars_hyphen_normalization() {
        let opts = HashMap::new();
        let extra = HashMap::from([("child_plan".to_string(), "value".to_string())]);
        let fw = HashMap::new();
        let result = substitute_vars("{child-plan}", &opts, &extra, &fw);
        assert_eq!(result, "value");
    }

    #[test]
    fn test_substitute_vars_framework_overrides() {
        let opts = HashMap::new();
        let extra = HashMap::from([("name".to_string(), "extra".to_string())]);
        let fw = HashMap::from([("name".to_string(), "fw".to_string())]);
        let result = substitute_vars("{name}", &opts, &extra, &fw);
        assert_eq!(result, "fw");
    }

    #[test]
    fn test_substitute_vars_unknown_token() {
        let opts = HashMap::new();
        let extra = HashMap::new();
        let fw = HashMap::new();
        let result = substitute_vars("hello {unknown}", &opts, &extra, &fw);
        assert_eq!(result, "hello {unknown}");
    }

    #[test]
    fn test_substitute_vars_string_opts() {
        let opts = HashMap::from([("foo".to_string(), "opt".to_string())]);
        let extra = HashMap::from([("foo".to_string(), "extra".to_string())]);
        let fw = HashMap::new();
        let result = substitute_vars("{foo}", &opts, &extra, &fw);
        assert_eq!(result, "extra");
    }

    #[test]
    fn test_substitute_vars_dollar_skip() {
        let opts = HashMap::new();
        let extra = HashMap::from([("x".to_string(), "y".to_string())]);
        let fw = HashMap::new();
        let result = substitute_vars("${x}", &opts, &extra, &fw);
        assert_eq!(result, "${x}");
    }

    #[test]
    fn test_substitute_vars_doubled_braces() {
        let opts = HashMap::new();
        let extra = HashMap::from([("name".to_string(), "value".to_string())]);
        let fw = HashMap::new();
        let result = substitute_vars("{{name}}", &opts, &extra, &fw);
        assert_eq!(result, "{value}");
    }

    #[test]
    fn test_substitute_vars_hyphen_keys_direct() {
        let opts = HashMap::from([("review-one".to_string(), "done".to_string())]);
        let extra = HashMap::new();
        let fw = HashMap::new();
        let result = substitute_vars("{review-one}", &opts, &extra, &fw);
        assert_eq!(result, "done");
    }

    #[test]
    fn test_substitute_vars_non_string_options_converted() {
        let mut opts: HashMap<String, serde_json::Value> = HashMap::new();
        opts.insert("count".to_string(), serde_json::Value::Number(42.into()));
        let str_opts = string_options(&opts);
        let extra = HashMap::new();
        let fw = HashMap::new();
        let result = substitute_vars("{count}", &str_opts, &extra, &fw);
        assert_eq!(result, "42");
    }

    // --- sanitize_key ---

    // --- substitute_vars_to_env ---

    #[test]
    fn test_substitute_vars_to_env_hyphen_alias_shared_env() {
        // {child_plan} and {child-plan} are aliases for the same variable
        // and must share a single env var.
        let opts = HashMap::new();
        let extra = HashMap::from([("child_plan".to_string(), "shared".to_string())]);
        let fw = HashMap::new();
        let mut env_map = HashMap::new();
        let mut key_to_env = HashMap::new();
        let result = substitute_vars_to_env(
            "{child_plan} {child-plan}",
            &opts,
            &extra,
            &fw,
            &mut env_map,
            &mut key_to_env,
        );
        assert_eq!(result, "${GREMLINS_CHILD_PLAN} ${GREMLINS_CHILD_PLAN}");
        assert_eq!(env_map.len(), 1);
        assert_eq!(env_map.get("GREMLINS_CHILD_PLAN").unwrap(), "shared");
    }

    #[test]
    fn test_substitute_vars_to_env_env_map_collision_avoided() {
        let opts = HashMap::new();
        let extra = HashMap::from([
            ("a_1".to_string(), "v1".to_string()),
            ("a-1".to_string(), "v2".to_string()),
            ("a_1_1".to_string(), "v3".to_string()),
        ]);
        let fw = HashMap::new();
        for (text, expected) in [
            ("{a-1} {a_1} {a_1_1}", ["v2", "v1", "v3"]),
            ("{a_1_1} {a_1} {a-1}", ["v3", "v1", "v2"]),
        ] {
            let mut env_map = HashMap::new();
            let mut key_to_env = HashMap::new();
            let result =
                substitute_vars_to_env(text, &opts, &extra, &fw, &mut env_map, &mut key_to_env);
            let names: Vec<_> = result
                .split_whitespace()
                .map(|token| token.strip_prefix("${").unwrap().strip_suffix('}').unwrap())
                .collect();
            assert_eq!(names.len(), 3);
            assert_ne!(names[0], names[1]);
            assert_ne!(names[0], names[2]);
            assert_ne!(names[1], names[2]);
            for (name, value) in names.into_iter().zip(expected) {
                assert_eq!(env_map[name], value);
            }
        }
    }

    #[test]
    fn test_sanitize_key_unicode_rejected() {
        // Unicode alphanumerics (e.g. é) must be mapped to '_', not left
        // as non-ASCII characters in the env var name.
        assert_eq!(sanitize_key("café"), "GREMLINS_CAF_");
        assert_eq!(sanitize_key("niño"), "GREMLINS_NI_O");
    }

    #[test]
    fn test_substitute_vars_to_env_injection_payload_not_escaped() {
        // The value is placed verbatim in the env map — no shell escaping.
        let opts = HashMap::new();
        let extra = HashMap::from([(
            "pr_title".to_string(),
            "`touch /tmp/pwned`; $(rm -rf /)".to_string(),
        )]);
        let fw = HashMap::new();
        let mut env_map = HashMap::new();
        let mut key_to_env = HashMap::new();
        let result = substitute_vars_to_env(
            "printf '%s' \"{pr_title}\"",
            &opts,
            &extra,
            &fw,
            &mut env_map,
            &mut key_to_env,
        );
        assert_eq!(result, "printf '%s' \"${GREMLINS_PR_TITLE}\"");
        assert_eq!(
            env_map.get("GREMLINS_PR_TITLE").unwrap(),
            "`touch /tmp/pwned`; $(rm -rf /)"
        );
    }
}
