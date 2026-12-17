//! Persisted parallel child identities and try allocation.

use gremlins_magic_bus::HIERARCHY_SEPARATOR;
use serde::Serialize;

use crate::executor::state::contracts::StateStore;
use crate::executor::RunError;

/// Build a descendant identity from structural ancestry and a persisted try.
pub(super) fn child_id(parent: &str, group_name: &str, ordinal: u64, child: &str) -> String {
    format!("{parent}{HIERARCHY_SEPARATOR}{group_name}{HIERARCHY_SEPARATOR}{ordinal}{HIERARCHY_SEPARATOR}{child}")
}

/// Write-only record; reads use projections to preserve legacy/partial entries.
#[derive(Serialize)]
struct ParallelTry<'a> {
    scope: &'a str,
    group: &'a str,
    ordinal: u64,
}

/// Reuse the current structural occurrence's ordinal, or allocate a new one.
pub(super) fn resolve_try(
    state: &dyn StateStore,
    usage_scope: &str,
    cursor_path: &[String],
    group: &str,
) -> Result<u64, RunError> {
    let cursor = state.read_field("cursor");
    let mut frame = cursor_path
        .iter()
        .fold(cursor.as_ref(), |frame, key| frame?.get(key))
        .filter(|frame| {
            frame.get("type").and_then(|value| value.as_str()) == Some("parallel")
                && frame.get("name").and_then(|value| value.as_str()) == Some(group)
                && frame.get("branches").is_some_and(|value| value.is_object())
        })
        .cloned()
        .ok_or_else(|| {
            RunError::Message(format!(
                "missing or invalid parallel cursor frame for {group}"
            ))
        })?;
    let resumed_ordinal = frame
        .get("ordinal")
        .map(|value| {
            value.as_u64().ok_or_else(|| {
                RunError::Message(format!("invalid parallel cursor ordinal for {group}"))
            })
        })
        .transpose()?;
    let tries = state.read_field("parallel_tries");
    // IDs contain group names, so allocate across all structural paths.
    let ordinal = match resumed_ordinal {
        Some(ordinal) => ordinal,
        None => tries
            .as_ref()
            .and_then(|v| v.as_object())
            .into_iter()
            .flat_map(|entries| entries.values())
            .filter(|value| value.get("group").and_then(|v| v.as_str()) == Some(group))
            .filter_map(|value| value.get("ordinal").and_then(|v| v.as_u64()))
            .max()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| RunError::Message("parallel try ordinal exhausted".into()))?,
    };
    frame["ordinal"] = ordinal.into();
    state.cursor_enter(cursor_path, frame)?;
    let scope = cursor_path.join("/");
    let record = ParallelTry {
        scope: &scope,
        group,
        ordinal,
    };
    state.patch_map_entry(
        "parallel_tries",
        usage_scope,
        Some(serde_json::to_value(record).expect("parallel try is JSON-serializable")),
    );
    Ok(ordinal)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn child_identity_preserves_nested_ancestry() {
        let first = child_id("root", "group", 12, "branch");
        assert_eq!(first, "root.group.12.branch");
        let nested = child_id(&first, "inner", 3, "leaf");
        assert_eq!(nested, "root.group.12.branch.inner.3.leaf");
        crate::executor::gremlin::validate_gremlin_id(&nested).unwrap();
    }

    #[test]
    fn child_identity_builds_required_grandchild() {
        let parent = child_id("P", "fanout", 1, "C");
        let grandchild = child_id(&parent, "inner", 2, "D");
        assert_eq!(grandchild, "P.fanout.1.C.inner.2.D");
    }

    #[test]
    fn structural_ordinal_is_reused_and_frame_fields_are_preserved() {
        use crate::executor::state::FileSystemStateStore;
        use serde_json::json;

        let dir = tempfile::tempdir().unwrap();
        let state = FileSystemStateStore::from_path(dir.path().to_owned());
        let frame = json!({
            "type": "parallel", "name": "group", "ordinal": 7,
            "done": false, "branches": {"branch": {"done": true}}, "custom": 42
        });
        state
            .write_state(
                &json!({
                    "cursor": {"type": "sequence", "child": frame},
                    "parallel_tries": {"old": {"group": "group", "ordinal": 20}}
                })
                .as_object()
                .unwrap()
                .clone(),
            )
            .unwrap();
        let path = vec!["child".to_owned()];

        assert_eq!(resolve_try(&state, "new-scope", &path, "group").unwrap(), 7);
        assert_eq!(state.read_field("cursor").unwrap()["child"], frame);
        assert_eq!(
            state.read_field("parallel_tries").unwrap()["new-scope"],
            json!({"scope": "child", "group": "group", "ordinal": 7})
        );
        assert_eq!(
            resolve_try(&state, "another-scope", &path, "group").unwrap(),
            7
        );
    }

    #[test]
    fn missing_or_malformed_frame_is_rejected_without_mutation() {
        use crate::executor::state::FileSystemStateStore;
        use serde_json::json;

        let dir = tempfile::tempdir().unwrap();
        let state = FileSystemStateStore::from_path(dir.path().to_owned());
        for snapshot in [
            json!({}),
            json!({"cursor": null}),
            json!({"cursor": {}}),
            json!({"cursor": {"type": "exec", "name": "group", "branches": {}}}),
            json!({"cursor": {"type": "parallel", "name": "group", "branches": []}}),
            json!({"cursor": {"type": "parallel", "name": "group", "branches": {}, "ordinal": -1}}),
            json!({"cursor": {"type": "parallel", "name": "group", "branches": {}, "ordinal": "1"}}),
            json!({"cursor": {"type": "parallel", "name": "group", "branches": {}, "ordinal": null}}),
        ] {
            state.write_state(snapshot.as_object().unwrap()).unwrap();
            assert!(resolve_try(&state, "scope", &[], "group").is_err());
            assert_eq!(state.state_tree(), *snapshot.as_object().unwrap());
        }
    }

    #[test]
    fn new_occurrence_allocates_from_group_maximum_not_accounting_scope() {
        use crate::executor::state::FileSystemStateStore;
        use serde_json::json;

        let dir = tempfile::tempdir().unwrap();
        let state = FileSystemStateStore::from_path(dir.path().to_owned());
        state
            .write_state(
                &json!({
                    "cursor": {"type": "parallel", "name": "group", "done": false, "branches": {}},
                    "parallel_tries": {
                    "same-scope": {"group": "group", "ordinal": 3},
                    "legacy": {"group": "group", "ordinal": 8},
                    "invalid": {"group": "group", "ordinal": "99"},
                    "other": {"group": "other", "ordinal": 100}
                }})
                .as_object()
                .unwrap()
                .clone(),
            )
            .unwrap();

        assert_eq!(resolve_try(&state, "same-scope", &[], "group").unwrap(), 9);
        let frame = state.read_field("cursor").unwrap();
        assert_eq!(frame["type"], "parallel");
        assert_eq!(frame["name"], "group");
        assert_eq!(frame["branches"], json!({}));
        assert_eq!(frame["ordinal"], 9);

        // A later occurrence has a fresh frame, even at the same path and scope.
        state
            .cursor_enter(
                &[],
                json!({"type": "parallel", "name": "group", "branches": {}}),
            )
            .unwrap();
        assert_eq!(resolve_try(&state, "same-scope", &[], "group").unwrap(), 10);
    }
}
