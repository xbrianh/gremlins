//! Parallel child identities.

use gremlins_magic_bus::HIERARCHY_SEPARATOR;

/// Build a descendant identity from structural ancestry and a persisted try.
pub(super) fn child_id(parent: &str, group_name: &str, ordinal: u64, child: &str) -> String {
    format!("{parent}{HIERARCHY_SEPARATOR}{group_name}{HIERARCHY_SEPARATOR}{ordinal}{HIERARCHY_SEPARATOR}{child}")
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
}
