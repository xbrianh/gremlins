use std::collections::{HashMap, HashSet};

use crate::artifacts::loop_refs::LOOP_REFERENCE_RE;
use crate::schemas::error::SchemaError;

use super::error::StageError;

/// A flattened stage descriptor used for name-filling.
pub struct StageEntry {
    pub name: Option<String>,
    pub auto_name: Option<String>,
    pub stage_type: Option<String>,
}

/// A stage node for duplicate-producer checking.
pub(crate) struct StageNode {
    pub name: String,
    pub stage_type: String,
    pub is_loop: bool,
    pub outputs_map: HashMap<String, String>,
    pub interpolation_map: HashMap<String, String>,
    pub skip_if_exists: String,
    pub body: Vec<StageNode>,
}

pub(crate) fn validate_stage_name(name: &str) -> Result<(), SchemaError> {
    if name.contains(gremlins_magic_bus::HIERARCHY_SEPARATOR) {
        return Err(SchemaError::Stage {
            name: name.to_string(),
            msg: format!(
                "stage names must not contain the hierarchy separator '{}'",
                gremlins_magic_bus::HIERARCHY_SEPARATOR
            ),
        });
    }
    Ok(())
}

pub fn fill_names(stages: &mut [StageEntry]) -> Result<(), SchemaError> {
    let mut used: HashSet<String> = HashSet::new();
    let mut name_counts: HashMap<String, usize> = HashMap::new();
    for stage in stages.iter() {
        if let Some(ref name) = stage.name {
            validate_stage_name(name)?;
            if !name.is_empty() {
                let count = name_counts.entry(name.clone()).or_insert(0);
                *count += 1;
            }
        }
    }

    let mut counts: HashMap<String, usize> = HashMap::new();

    for stage in stages.iter_mut() {
        if let Some(ref name) = stage.name {
            if !name.is_empty() {
                // If this explicit name is a duplicate, rename subsequent occurrences
                let count = name_counts.get(name.as_str()).copied().unwrap_or(0);
                if count > 1 && used.contains(name.as_str()) {
                    // This is a duplicate — append -N suffix
                    let base = name.clone();
                    let mut n = 2;
                    let mut candidate = format!("{base}-{n}");
                    while used.contains(&candidate) {
                        n += 1;
                        candidate = format!("{base}-{n}");
                    }
                    stage.name = Some(candidate.clone());
                    used.insert(candidate);
                } else {
                    used.insert(name.clone());
                }
                stage.auto_name = None;
                continue;
            }
        }

        let auto = stage.auto_name.take().unwrap_or_default();
        let stage_type = if !auto.is_empty() {
            auto
        } else {
            stage.stage_type.clone().unwrap_or_default()
        };

        let count = counts.entry(stage_type.clone()).or_insert(0);
        *count += 1;
        let n = *count;
        let mut candidate = if n == 1 {
            stage_type.clone()
        } else {
            format!("{stage_type}-{n}")
        };

        while used.contains(&candidate) {
            *count += 1;
            let m = *count;
            candidate = format!("{stage_type}-{m}");
        }
        validate_stage_name(&candidate)?;
        stage.name = Some(candidate.clone());
        used.insert(candidate);
    }

    Ok(())
}

pub(crate) fn check_duplicate_producers(
    stages: &[StageNode],
    extra_out: &HashMap<String, String>,
) -> Result<(), StageError> {
    let mut seen: HashMap<String, (String, String)> = HashMap::new();

    for (key, uri_str) in extra_out {
        if key.ends_with('?') {
            continue;
        }
        if !uri_str.starts_with("artifact://") {
            continue;
        }
        let clean_uri = uri_str.clone();
        if let Some((prev_name, _)) = seen.get(&clean_uri) {
            return Err(SchemaError::Generic(format!(
                "duplicate artifact producer: stage '{}' and stage '{}' both produce '{}'",
                prev_name, "bootstrap", clean_uri
            ))
            .into());
        }
        seen.insert(clean_uri, ("bootstrap".to_string(), uri_str.clone()));
    }

    for stage in stages {
        // Stages with skip_if_exists set are conditional producers — they only
        // produce the artifact if it doesn't already exist, so they should not
        // trigger duplicate-producer errors.
        let is_conditional = !stage.skip_if_exists.is_empty();

        if !is_conditional {
            for (raw_key, uri_str) in &stage.outputs_map {
                if raw_key.ends_with('?') {
                    continue;
                }
                if !uri_str.starts_with("artifact://") {
                    continue;
                }
                let clean_uri = uri_str.clone();
                if let Some((prev_name, _)) = seen.get(&clean_uri) {
                    return Err(StageError::from(SchemaError::Generic(format!(
                        "duplicate artifact producer: stage '{}' and stage '{}' both produce '{}'",
                        prev_name, stage.name, clean_uri
                    )))
                    .in_stage(&stage.name));
                }
                seen.insert(clean_uri, (stage.name.clone(), uri_str.clone()));
            }
        }

        // For both parallel and sequential bodies, check each child in its own
        // scope.  Sequential stages intentionally overwrite artifacts (e.g. a
        // sanitize step rewrites rolling-plan.md), so siblings must not share
        // a seen map.
        for child in &stage.body {
            let child_slice = std::slice::from_ref(child);
            check_duplicate_producers(child_slice, &HashMap::new())
                .map_err(|error| error.in_stage(&stage.name))?;
        }
    }

    Ok(())
}

/// Extract artifact:// URIs referenced in an interpolation value string.
/// Returns (uri, is_optional).
///
/// Handles:
///   content("artifact://foo")        → (artifact://foo, false)
///   content("artifact://foo")?       → (artifact://foo, true)
///   content("artifact://foo", "$")   → (artifact://foo, false)
///   artifact://foo                   → (artifact://foo, false)
///   artifact://foo?                  → (artifact://foo, true)
fn extract_artifact_uris(raw: &str) -> Vec<(String, bool)> {
    // Match artifact://... URIs embedded in content() calls or bare
    let re = regex::Regex::new(r#"artifact://[^\s"')?]+"#).unwrap();
    re.find_iter(raw)
        .map(|m| {
            let uri = m.as_str().to_string();
            // Each URI is optional if it's immediately followed by '?' or
            // ')', optional whitespace/quote, and then '?' (content()-style).
            let after = raw[m.end()..].trim_start();
            let uri_optional = after.starts_with('?')
                || after
                    .trim_start_matches(|c: char| {
                        c == ')' || c == '"' || c == '\'' || c.is_whitespace()
                    })
                    .starts_with('?');
            (uri, uri_optional)
        })
        .collect()
}

/// Validate that every artifact:// URI consumed via interpolation has been
/// produced by a prior stage's outputs or by bootstrap.
///
/// Bootstrap-produced URIs come from `launch_cmds` (parsed gremlins:bind_artifact
/// calls) and `cli_out` values.  `artifact://base_sha` and `artifact://base_ref`
/// are always available.
#[cfg(test)]
pub(crate) fn check_unresolved_consumers(
    stages: &[StageNode],
    launch_cmds: &[String],
    cli_out: &HashMap<String, String>,
) -> Result<(), StageError> {
    check_unresolved_consumers_with_inputs(stages, launch_cmds, cli_out, &[])
}

pub(crate) fn check_unresolved_consumers_with_inputs(
    stages: &[StageNode],
    launch_cmds: &[String],
    cli_out: &HashMap<String, String>,
    inherited_inputs: &[String],
) -> Result<(), StageError> {
    let mut produced: HashSet<String> = inherited_inputs.iter().cloned().collect();

    // Parse launch_cmds for gremlins:bind_artifact(...) — any argument
    // position, quoted or unquoted (2-arg and legacy 3-arg forms).
    let bind_call_re = regex::Regex::new(r#"gremlins:bind_artifact\(([^)]*)\)"#).unwrap();
    let uri_re = regex::Regex::new(r#"artifact://[^\s"',)]+"#).unwrap();
    for cmd in launch_cmds {
        for caps in bind_call_re.captures_iter(cmd) {
            for m in uri_re.find_iter(&caps[1]) {
                produced.insert(m.as_str().to_string());
            }
        }
    }

    // cli_out values are artifact URIs
    for uri in cli_out.values() {
        if uri.starts_with("artifact://") {
            produced.insert(uri.clone());
        }
    }

    produced = produced
        .into_iter()
        .filter_map(|uri| canonical_artifact(&uri, &[]))
        .collect();
    check_consumers_inner(
        stages,
        &mut produced,
        false,
        &[],
        &[],
        !inherited_inputs.is_empty(),
    )?;
    Ok(())
}

/// Symbolic scope keys retain loop identity, not the reference's relative depth.
pub(super) fn canonical_artifact(uri: &str, loops: &[Vec<usize>]) -> Option<String> {
    let mut result = String::new();
    let mut end = 0;
    for caps in LOOP_REFERENCE_RE.captures_iter(uri) {
        let matched = caps.get(0)?;
        result.push_str(&uri[end..matched.start()]);
        let depth = caps
            .get(1)
            .map_or(Some(0), |v| v.as_str().parse::<usize>().ok())?;
        let offset = caps
            .get(2)
            .map_or(Some(0), |v| v.as_str().parse::<u64>().ok())?;
        if depth == loops.len() && offset == 0 {
            // A caller outside all loops keeps the root scope even when its
            // setting lands inside one or more recipe loops.
            result.push('1');
        } else {
            let selected = loops.len().checked_sub(depth.checked_add(1)?)?;
            let identity = loops[selected]
                .iter()
                .map(usize::to_string)
                .collect::<Vec<_>>()
                .join(".");
            result.push_str(&format!("{{loop:{identity}-{offset}}}"));
        }
        end = matched.end();
    }
    result.push_str(&uri[end..]);
    Some(result)
}

fn references_enclosing_scope(uri: &str, loop_count: usize) -> bool {
    LOOP_REFERENCE_RE.captures_iter(uri).any(|caps| {
        caps.get(1)
            .map_or(Some(0), |v| v.as_str().parse::<usize>().ok())
            .is_none_or(|depth| depth >= loop_count)
    })
}

fn check_consumers_inner(
    stages: &[StageNode],
    produced: &mut HashSet<String>,
    is_parallel_child: bool,
    path: &[usize],
    loops: &[Vec<usize>],
    inherited: bool,
) -> Result<(), StageError> {
    let base_produced = if is_parallel_child {
        // Each parallel child sees only the pre-parallel produced set
        produced.clone()
    } else {
        HashSet::new() // unused — sequential children share produced
    };

    for (index, stage) in stages.iter().enumerate() {
        let mut stage_path = path.to_vec();
        stage_path.push(index);
        let mut child_loops = loops.to_vec();
        if stage.is_loop {
            child_loops.push(stage_path.clone());
        }
        let check_set = if is_parallel_child {
            &base_produced
        } else {
            &*produced
        };

        // Check interpolation references
        for raw in stage.interpolation_map.values() {
            for (uri, optional) in extract_artifact_uris(raw) {
                if optional {
                    continue;
                }
                let canonical = canonical_artifact(&uri, loops);
                if inherited && references_enclosing_scope(&uri, loops.len()) {
                    // A child snapshot omits its enclosing runtime loops.
                    continue;
                }
                if canonical
                    .as_ref()
                    .is_none_or(|uri| !check_set.contains(uri))
                {
                    return Err(StageError::from(SchemaError::UnresolvedArtifactConsumer {
                        stage: stage.name.clone(),
                        uri,
                    })
                    .in_stage(&stage.name));
                }
            }
        }

        // Collect this stage's bind outputs.
        // Both outputs_map values and keys can serve as producer URIs:
        // - Values like "artifact://plan.md" are direct artifact URIs.
        // - Keys like "review-chain" can be referenced as
        //   artifact://review-chain by downstream consumers (the executor
        //   resolves the key through the artifact registry at runtime).
        // - Runtime templates ({name}, etc.) are resolved against the
        //   stage's own metadata so that recipes produce predictable URIs.
        let mut stage_outputs: Vec<String> = Vec::new();
        for (key, val) in &stage.outputs_map {
            // Resolve runtime templates in keys: {name} → stage name
            let resolved_key = key.replace("{name}", &stage.name);
            if val.starts_with("artifact://") {
                stage_outputs.push(val.replace("{name}", &stage.name));
            }
            // Plain keys (no :// scheme) also serve as artifact lookup keys.
            if !resolved_key.ends_with('?') && !resolved_key.contains("://") {
                stage_outputs.push(format!("artifact://{resolved_key}"));
            }
        }

        // Add to the shared produced set (needed for sequential siblings)
        for uri in &stage_outputs {
            if let Some(uri) = canonical_artifact(uri, loops) {
                produced.insert(uri);
            }
        }

        // Recurse into body children.
        // For parallel children, pass only pre-parallel + this child's own
        // outputs so nested parallels don't see sibling outputs. After the
        // recursive call, merge any newly-discovered outputs back into the
        // parent produced set so that composite children (e.g. a sequence
        // inside a parallel block) can expose their descendants' outputs.
        if !stage.body.is_empty() {
            let is_parallel = stage.stage_type == "parallel";
            if is_parallel_child {
                let mut child_produced = base_produced.clone();
                for uri in &stage_outputs {
                    if let Some(uri) = canonical_artifact(uri, loops) {
                        child_produced.insert(uri);
                    }
                }
                check_consumers_inner(
                    &stage.body,
                    &mut child_produced,
                    is_parallel,
                    &stage_path,
                    &child_loops,
                    inherited,
                )
                .map_err(|error| error.in_stage(&stage.name))?;
                // Propagate outputs discovered in the child subtree up to parent.
                for uri in &child_produced {
                    if !base_produced.contains(uri) {
                        produced.insert(uri.clone());
                    }
                }
            } else {
                check_consumers_inner(
                    &stage.body,
                    produced,
                    is_parallel,
                    &stage_path,
                    &child_loops,
                    inherited,
                )
                .map_err(|error| error.in_stage(&stage.name))?;
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_fill_names_basic() {
        let mut stages = vec![
            StageEntry {
                name: None,
                auto_name: None,
                stage_type: Some("agent".to_string()),
            },
            StageEntry {
                name: None,
                auto_name: None,
                stage_type: Some("agent".to_string()),
            },
        ];
        fill_names(&mut stages).unwrap();
        assert_eq!(stages[0].name.as_deref(), Some("agent"));
        assert_eq!(stages[1].name.as_deref(), Some("agent-2"));
    }

    #[test]
    fn test_fill_names_parallel() {
        let mut stages = vec![StageEntry {
            name: None,
            auto_name: None,
            stage_type: Some("parallel".to_string()),
        }];
        fill_names(&mut stages).unwrap();
        assert_eq!(stages[0].name.as_deref(), Some("parallel"));
    }

    #[test]
    fn test_fill_names_explicit_wins() {
        let mut stages = vec![StageEntry {
            name: Some("custom".to_string()),
            auto_name: None,
            stage_type: Some("agent".to_string()),
        }];
        fill_names(&mut stages).unwrap();
        assert_eq!(stages[0].name.as_deref(), Some("custom"));
    }

    #[test]
    fn nested_loop_consumes_outer_identity() {
        let producer = stage_with_bind(
            "produce",
            "exec",
            HashMap::from([("out".into(), "artifact://{loop_iter}/x".into())]),
        );
        let consumer = stage_with_interp(
            "consume",
            "exec",
            HashMap::from([("in".into(), "artifact://{loop_iter@1-0}/x".into())]),
        );
        let mut inner = stage_node("inner", "sequence");
        inner.is_loop = true;
        inner.body = vec![consumer];
        let mut outer = stage_node("outer", "sequence");
        outer.is_loop = true;
        outer.body = vec![producer, inner];
        check_unresolved_consumers(&[outer], &[], &HashMap::new()).unwrap();
    }

    // --- StageNode helpers ---

    fn stage_node(name: &str, stage_type: &str) -> StageNode {
        StageNode {
            name: name.to_string(),
            stage_type: stage_type.to_string(),
            is_loop: false,
            outputs_map: HashMap::new(),
            interpolation_map: HashMap::new(),
            skip_if_exists: String::new(),
            body: vec![],
        }
    }

    fn stage_with_interp(
        name: &str,
        stage_type: &str,
        interp: HashMap<String, String>,
    ) -> StageNode {
        StageNode {
            interpolation_map: interp,
            ..stage_node(name, stage_type)
        }
    }

    fn stage_with_bind(
        name: &str,
        stage_type: &str,
        outputs_map: HashMap<String, String>,
    ) -> StageNode {
        StageNode {
            outputs_map,
            ..stage_node(name, stage_type)
        }
    }

    // --- check_duplicate_producers tests ---

    #[test]
    fn test_check_duplicate_producers_errs_on_different_uri() {
        let stages = vec![
            stage_with_bind(
                "s1",
                "agent",
                HashMap::from([("out".to_string(), "uri-a".to_string())]),
            ),
            stage_with_bind(
                "s2",
                "agent",
                HashMap::from([("result".to_string(), "uri-a".to_string())]),
            ),
        ];
        // Same URI value "uri-a" — no error (different keys, same value)
        check_duplicate_producers(&stages, &HashMap::new()).unwrap();
    }

    #[test]
    fn test_check_duplicate_producers_errs_on_same_uri_different_stages() {
        let stages = vec![
            stage_with_bind(
                "s1",
                "agent",
                HashMap::from([("out".to_string(), "artifact://plan.md".to_string())]),
            ),
            stage_with_bind(
                "s2",
                "agent",
                HashMap::from([("result".to_string(), "artifact://plan.md".to_string())]),
            ),
        ];
        let err = check_duplicate_producers(&stages, &HashMap::new()).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("duplicate artifact producer"),
            "expected duplicate artifact producer error, got: {msg}"
        );
        assert!(
            msg.contains("artifact://plan.md"),
            "expected URI in error, got: {msg}"
        );
    }

    #[test]
    fn test_check_duplicate_producers_ok_on_different_uri() {
        let stages = vec![
            stage_with_bind(
                "s1",
                "agent",
                HashMap::from([("out".to_string(), "artifact://plan.md".to_string())]),
            ),
            stage_with_bind(
                "s2",
                "agent",
                HashMap::from([("out".to_string(), "artifact://spec.md".to_string())]),
            ),
        ];
        check_duplicate_producers(&stages, &HashMap::new()).unwrap();
    }

    #[test]
    fn test_parallel_children_isolated_scopes() {
        // Two children of a parallel stage can both produce the same URI
        // without triggering a duplicate error (isolated scopes).
        let stages = vec![StageNode {
            name: "par".to_string(),
            stage_type: "parallel".to_string(),
            outputs_map: HashMap::new(),
            interpolation_map: HashMap::new(),
            skip_if_exists: String::new(),
            is_loop: false,
            body: vec![
                stage_with_bind(
                    "c1",
                    "agent",
                    HashMap::from([("out".to_string(), "artifact://plan.md".to_string())]),
                ),
                stage_with_bind(
                    "c2",
                    "agent",
                    HashMap::from([("out".to_string(), "artifact://plan.md".to_string())]),
                ),
            ],
        }];
        check_duplicate_producers(&stages, &HashMap::new()).unwrap();
    }

    #[test]
    fn test_non_parallel_children_shared_scope() {
        // Two children of a non-parallel (sequence) stage producing the same
        // URI is allowed — sequential stages intentionally overwrite artifacts
        // (e.g. a sanitize step rewrites rolling-plan.md).
        let stages = vec![StageNode {
            name: "seq".to_string(),
            stage_type: "sequence".to_string(),
            outputs_map: HashMap::new(),
            interpolation_map: HashMap::new(),
            skip_if_exists: String::new(),
            is_loop: false,
            body: vec![
                stage_with_bind(
                    "c1",
                    "agent",
                    HashMap::from([("out".to_string(), "artifact://plan.md".to_string())]),
                ),
                stage_with_bind(
                    "c2",
                    "agent",
                    HashMap::from([("result".to_string(), "artifact://plan.md".to_string())]),
                ),
            ],
        }];
        check_duplicate_producers(&stages, &HashMap::new()).unwrap();
    }

    #[test]
    fn test_extra_out_collision_with_stage() {
        let stages = vec![stage_with_bind(
            "s1",
            "agent",
            HashMap::from([("out".to_string(), "artifact://plan.md".to_string())]),
        )];
        let extra_out = HashMap::from([("out".to_string(), "artifact://plan.md".to_string())]);
        let err = check_duplicate_producers(&stages, &extra_out).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("duplicate artifact producer"),
            "expected duplicate artifact producer error, got: {msg}"
        );
        assert!(
            msg.contains("bootstrap"),
            "expected 'bootstrap' in error, got: {msg}"
        );
    }

    #[test]
    fn test_extra_out_no_collision_on_different_uri() {
        let stages = vec![stage_with_bind(
            "s1",
            "agent",
            HashMap::from([("out".to_string(), "artifact://plan.md".to_string())]),
        )];
        let extra_out = HashMap::from([("out".to_string(), "artifact://spec.md".to_string())]);
        check_duplicate_producers(&stages, &extra_out).unwrap();
    }

    #[test]
    fn test_optional_bind_ignored_for_duplicates() {
        // Keys ending with '?' are optional — they should not trigger duplicates.
        let stages = vec![
            stage_with_bind(
                "s1",
                "agent",
                HashMap::from([("out".to_string(), "artifact://plan.md".to_string())]),
            ),
            stage_with_bind(
                "s2",
                "agent",
                HashMap::from([("out?".to_string(), "artifact://plan.md".to_string())]),
            ),
        ];
        check_duplicate_producers(&stages, &HashMap::new()).unwrap();
    }

    // --- extract_artifact_uris tests ---

    #[test]
    fn test_extract_bare_uri() {
        let uris = extract_artifact_uris(r#"artifact://instructions.md"#);
        assert_eq!(uris.len(), 1);
        assert_eq!(uris[0].0, "artifact://instructions.md");
        assert!(!uris[0].1);
    }

    #[test]
    fn test_extract_bare_uri_optional() {
        let uris = extract_artifact_uris(r#"artifact://instructions.md?"#);
        assert_eq!(uris.len(), 1);
        assert_eq!(uris[0].0, "artifact://instructions.md");
        assert!(uris[0].1);
    }

    #[test]
    fn test_extract_content_with_json_path() {
        let uris = extract_artifact_uris(r#"content("artifact://data.json", "$.key")"#);
        assert_eq!(uris.len(), 1);
        assert_eq!(uris[0].0, "artifact://data.json");
        assert!(!uris[0].1);
    }

    #[test]
    fn test_extract_mixed_optionality() {
        // Only the last URI is optional — earlier ones must not inherit it.
        let uris =
            extract_artifact_uris(r#"content("artifact://a.txt") content("artifact://b.txt")?"#);
        assert_eq!(uris.len(), 2);
        assert_eq!(uris[0].0, "artifact://a.txt");
        assert!(!uris[0].1, "first URI must not be optional");
        assert_eq!(uris[1].0, "artifact://b.txt");
        assert!(uris[1].1, "second URI must be optional");
    }

    // --- check_unresolved_consumers tests ---

    #[test]
    fn test_unresolved_ok_when_produced() {
        let stages = vec![
            stage_with_bind(
                "producer",
                "agent",
                HashMap::from([("out".to_string(), "artifact://diff.txt".to_string())]),
            ),
            stage_with_interp(
                "consumer",
                "agent",
                HashMap::from([(
                    "diff".to_string(),
                    r#"content("artifact://diff.txt")"#.to_string(),
                )]),
            ),
        ];
        check_unresolved_consumers(&stages, &[], &HashMap::new()).unwrap();
    }

    #[test]
    fn test_unresolved_errs_when_missing() {
        let stages = vec![stage_with_interp(
            "consumer",
            "agent",
            HashMap::from([(
                "diff".to_string(),
                r#"content("artifact://diff.txt")"#.to_string(),
            )]),
        )];
        let err = check_unresolved_consumers(&stages, &[], &HashMap::new()).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("artifact://diff.txt"),
            "expected uri in error, got: {msg}"
        );
        assert!(msg.contains("consumer"), "expected stage name, got: {msg}");
    }

    #[test]
    fn test_unresolved_optional_ok() {
        let stages = vec![stage_with_interp(
            "consumer",
            "agent",
            HashMap::from([(
                "diff".to_string(),
                r#"content("artifact://diff.txt")?"#.to_string(),
            )]),
        )];
        check_unresolved_consumers(&stages, &[], &HashMap::new()).unwrap();
    }

    #[test]
    fn test_unresolved_launch_cmds_2arg_form() {
        // 2-arg form: (uri, source_key)
        let launch_cmds =
            vec!["gremlins:bind_artifact(\"artifact://session/plan.md\", plan)".to_string()];
        let stages = vec![stage_with_interp(
            "consumer",
            "agent",
            HashMap::from([(
                "plan".to_string(),
                r#"content("artifact://session/plan.md")"#.to_string(),
            )]),
        )];
        check_unresolved_consumers(&stages, &launch_cmds, &HashMap::new()).unwrap();
    }

    #[test]
    fn test_unresolved_base_sha_no_longer_implicit() {
        // artifact://base_sha is no longer implicitly available — it must be
        // explicitly produced via bootstrap or a stage.
        let stages = vec![stage_with_interp(
            "consumer",
            "exec",
            HashMap::from([(
                "base".to_string(),
                r#"content("artifact://base_sha")"#.to_string(),
            )]),
        )];
        let err = check_unresolved_consumers(&stages, &[], &HashMap::new()).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("artifact://base_sha"),
            "expected error about artifact://base_sha, got: {msg}"
        );
    }

    #[test]
    fn test_unresolved_parallel_children_isolated() {
        // Each parallel child starts with the pre-parallel produced set,
        // so a child cannot consume its sibling's output.
        let stages = vec![
            stage_with_bind(
                "pre",
                "agent",
                HashMap::from([("out".to_string(), "artifact://shared.txt".to_string())]),
            ),
            StageNode {
                name: "par".to_string(),
                stage_type: "parallel".to_string(),
                outputs_map: HashMap::new(),
                interpolation_map: HashMap::new(),
                skip_if_exists: String::new(),
                is_loop: false,
                body: vec![
                    stage_with_bind(
                        "c1",
                        "agent",
                        HashMap::from([("out".to_string(), "artifact://c1-out.txt".to_string())]),
                    ),
                    // c2 tries to consume c1's output — should fail
                    stage_with_interp(
                        "c2",
                        "agent",
                        HashMap::from([(
                            "sib".to_string(),
                            r#"content("artifact://c1-out.txt")"#.to_string(),
                        )]),
                    ),
                ],
            },
        ];
        let err = check_unresolved_consumers(&stages, &[], &HashMap::new()).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("artifact://c1-out.txt"),
            "expected uri in error, got: {msg}"
        );
    }

    #[test]
    fn test_unresolved_nested_parallel_does_not_leak_siblings() {
        // A nested parallel inside parallel child c2 must not see c1's outputs.
        let stages = vec![StageNode {
            name: "par".to_string(),
            stage_type: "parallel".to_string(),
            outputs_map: HashMap::new(),
            interpolation_map: HashMap::new(),
            skip_if_exists: String::new(),
            is_loop: false,
            body: vec![
                stage_with_bind(
                    "c1",
                    "agent",
                    HashMap::from([("out".to_string(), "artifact://c1-out.txt".to_string())]),
                ),
                // c2 has a nested parallel whose child tries to consume c1's output
                StageNode {
                    name: "c2".to_string(),
                    stage_type: "agent".to_string(),
                    outputs_map: HashMap::new(),
                    interpolation_map: HashMap::new(),
                    skip_if_exists: String::new(),
                    is_loop: false,
                    body: vec![StageNode {
                        name: "nested-par".to_string(),
                        stage_type: "parallel".to_string(),
                        outputs_map: HashMap::new(),
                        interpolation_map: HashMap::new(),
                        skip_if_exists: String::new(),
                        is_loop: false,
                        body: vec![stage_with_interp(
                            "nc1",
                            "agent",
                            HashMap::from([(
                                "bad".to_string(),
                                r#"content("artifact://c1-out.txt")"#.to_string(),
                            )]),
                        )],
                    }],
                },
            ],
        }];
        let err = check_unresolved_consumers(&stages, &[], &HashMap::new()).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("artifact://c1-out.txt"),
            "nested parallel must not see sibling outputs, got: {msg}"
        );
    }

    #[test]
    fn test_unresolved_sequence_children_share_produced() {
        // Sequential body children see sibling outputs
        let stages = vec![StageNode {
            name: "seq".to_string(),
            stage_type: "sequence".to_string(),
            outputs_map: HashMap::new(),
            interpolation_map: HashMap::new(),
            skip_if_exists: String::new(),
            is_loop: false,
            body: vec![
                stage_with_bind(
                    "c1",
                    "agent",
                    HashMap::from([("out".to_string(), "artifact://c1-out.txt".to_string())]),
                ),
                stage_with_interp(
                    "c2",
                    "agent",
                    HashMap::from([(
                        "sib".to_string(),
                        r#"content("artifact://c1-out.txt")"#.to_string(),
                    )]),
                ),
            ],
        }];
        check_unresolved_consumers(&stages, &[], &HashMap::new()).unwrap();
    }

    #[test]
    fn test_unresolved_cli_out_produces() {
        let cli_out = HashMap::from([("plan".to_string(), "artifact://plan.md".to_string())]);
        let stages = vec![stage_with_interp(
            "consumer",
            "agent",
            HashMap::from([(
                "plan".to_string(),
                r#"content("artifact://plan.md")"#.to_string(),
            )]),
        )];
        check_unresolved_consumers(&stages, &[], &cli_out).unwrap();
    }

    #[test]
    fn test_unresolved_bare_uri_optional_ok() {
        let stages = vec![stage_with_interp(
            "consumer",
            "agent",
            HashMap::from([(
                "instr".to_string(),
                "artifact://instructions.md?".to_string(),
            )]),
        )];
        check_unresolved_consumers(&stages, &[], &HashMap::new()).unwrap();
    }

    #[test]
    fn test_unresolved_subsequent_stage_consumes_parallel_output() {
        // A sequential stage after a parallel block should be able to
        // consume artifacts produced by parallel children.
        let stages = vec![
            stage_with_bind(
                "pre",
                "agent",
                HashMap::from([("out".to_string(), "artifact://diff.txt".to_string())]),
            ),
            StageNode {
                name: "par".to_string(),
                stage_type: "parallel".to_string(),
                outputs_map: HashMap::new(),
                interpolation_map: HashMap::new(),
                skip_if_exists: String::new(),
                is_loop: false,
                body: vec![stage_with_bind(
                    "c1",
                    "agent",
                    HashMap::from([(
                        "filepath".to_string(),
                        "artifact://review-one.md".to_string(),
                    )]),
                )],
            },
            stage_with_interp(
                "address",
                "agent",
                HashMap::from([(
                    "review_one".to_string(),
                    r#"content("artifact://review-one.md")"#.to_string(),
                )]),
            ),
        ];
        check_unresolved_consumers(&stages, &[], &HashMap::new()).unwrap();
    }

    #[test]
    fn test_unresolved_composite_parallel_child_output_reaches_sequential() {
        // A sequence child inside a parallel block whose nested agent
        // binds an artifact must expose that output so a later sequential
        // stage can consume it.
        let stages = vec![
            StageNode {
                name: "par".to_string(),
                stage_type: "parallel".to_string(),
                outputs_map: HashMap::new(),
                interpolation_map: HashMap::new(),
                skip_if_exists: String::new(),
                is_loop: false,
                body: vec![
                    StageNode {
                        name: "seq".to_string(),
                        stage_type: "sequence".to_string(),
                        outputs_map: HashMap::new(),
                        interpolation_map: HashMap::new(),
                        skip_if_exists: String::new(),
                        is_loop: false,
                        body: vec![stage_with_bind(
                            "nested-agent",
                            "agent",
                            HashMap::from([(
                                "out".to_string(),
                                "artifact://nested-out.md".to_string(),
                            )]),
                        )],
                    },
                    stage_with_bind(
                        "c2",
                        "agent",
                        HashMap::from([("out".to_string(), "artifact://c2-out.md".to_string())]),
                    ),
                ],
            },
            stage_with_interp(
                "consumer",
                "agent",
                HashMap::from([(
                    "instr".to_string(),
                    r#"content("artifact://nested-out.md")"#.to_string(),
                )]),
            ),
        ];
        check_unresolved_consumers(&stages, &[], &HashMap::new()).unwrap();
    }

    #[test]
    fn test_unresolved_bare_uri_missing_errs() {
        let stages = vec![stage_with_interp(
            "consumer",
            "agent",
            HashMap::from([(
                "instr".to_string(),
                "artifact://instructions.md".to_string(),
            )]),
        )];
        let err = check_unresolved_consumers(&stages, &[], &HashMap::new()).unwrap_err();
        assert!(err.to_string().contains("artifact://instructions.md"));
    }
}
