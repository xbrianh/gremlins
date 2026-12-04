//! Persisted parallel child identities and try allocation.

use serde::Serialize;

use crate::executor::state::StateStore;
use crate::executor::RunError;

/// The registry URI marking `child_name` as done under `scope`.
pub(super) fn done_uri(scope: &str, child_name: &str) -> String {
    format!("artifact://{scope}/done/{child_name}")
}

/// Build a descendant identity from structural ancestry and a persisted try.
pub(super) fn child_id(parent: &str, group_name: &str, ordinal: u64, child: &str) -> String {
    format!("{parent}.{group_name}.{ordinal}.{child}")
}

/// Parse the final child segment, including when its parent is itself a child.
#[allow(dead_code)] // Kept beside the builder for future identity consumers.
pub(super) fn parse_child_id(id: &str) -> Option<(&str, &str, u64, &str)> {
    let mut parts = id.rsplitn(4, '.');
    let child = parts.next()?;
    let ordinal = parts.next()?;
    let group = parts.next()?;
    let parent = parts.next()?;
    if parent.is_empty() || group.is_empty() || child.is_empty() {
        return None;
    }
    Some((parent, group, ordinal.parse().ok()?, child))
}

/// Write-only record; reads use projections to preserve legacy/partial entries.
#[derive(Serialize)]
struct ParallelTry<'a> {
    scope: &'a str,
    attempt: &'a str,
    group: &'a str,
    ordinal: u64,
}

pub(super) fn resolve_try(
    state: &dyn StateStore,
    usage_scope: &str,
    scope: &str,
    group: &str,
) -> Result<u64, RunError> {
    let attempt = state.read_str("attempt");
    let attempt = attempt.split("-resume-").next().unwrap_or(&attempt);
    let tries = state.read_field("parallel_tries");
    let previous = tries.as_ref().and_then(|v| v.get(usage_scope));
    // Read projections, not whole typed records: legacy/partial entries can
    // still supply a reusable ordinal or contribute to the group maximum.
    let resumed_ordinal = previous
        .filter(|value| {
            value.get("scope").and_then(|v| v.as_str()) == Some(scope)
                && value.get("attempt").and_then(|v| v.as_str()) == Some(attempt)
        })
        .and_then(|value| value.get("ordinal"))
        .and_then(|value| value.as_u64());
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
    let record = ParallelTry {
        scope,
        attempt,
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
    fn child_identity_roundtrips_nested_ancestry() {
        let first = child_id("root", "group", 12, "branch");
        assert_eq!(first, "root.group.12.branch");
        assert_eq!(
            parse_child_id(&first),
            Some(("root", "group", 12, "branch"))
        );
        let nested = child_id(&first, "inner", 3, "leaf");
        assert_eq!(nested, "root.group.12.branch.inner.3.leaf");
        assert_eq!(
            parse_child_id(&nested),
            Some(("root.group.12.branch", "inner", 3, "leaf"))
        );
        crate::executor::gremlin::validate_gremlin_id(&nested).unwrap();
        for invalid in [
            "",
            "root",
            "root.group",
            "root.group.1",
            "root.group.no.leaf",
            "root.group.1.",
        ] {
            assert!(parse_child_id(invalid).is_none(), "{invalid}");
        }
    }

    #[test]
    fn child_identity_parses_required_grandchild() {
        let parent = child_id("P", "fanout", 1, "C");
        let grandchild = child_id(&parent, "inner", 2, "D");
        assert_eq!(grandchild, "P.fanout.1.C.inner.2.D");
        assert_eq!(
            parse_child_id("P.fanout.1.C.inner.2.D"),
            Some(("P.fanout.1.C", "inner", 2, "D"))
        );
    }
}
