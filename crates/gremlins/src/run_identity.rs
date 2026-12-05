//! Format-independent relationships between dot-delimited run identities.

/// Return the owner's descendant suffix, or an empty slice for the owner itself.
pub fn relative_run<'a>(owner: &str, run: &'a str) -> Option<&'a str> {
    if owner == run {
        Some(&run[run.len()..])
    } else {
        run.strip_prefix(owner)?.strip_prefix('.')
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relative_runs_are_segment_aware() {
        for (owner, run, expected) in [
            ("owner", "owner", Some("")),
            ("owner", "owner.child", Some("child")),
            ("owner", "owner.child.deep", Some("child.deep")),
            ("owner", "foreign", None),
            ("owner", "owner-other", None),
            ("owner", "owner:child", None),
            ("owner", "ownerish.child", None),
            ("owner.child", "owner", None),
            ("owner.child", "owner.childish", None),
            ("owner.child", "owner.child.deep", Some("deep")),
        ] {
            assert_eq!(relative_run(owner, run), expected, "{owner}, {run}");
        }
    }

    #[test]
    fn relative_run_borrows_only_run() {
        let run = String::from("owner.child");
        let relative = {
            let owner = String::from("owner");
            relative_run(&owner, &run).unwrap()
        };
        assert_eq!(relative, "child");
        let equal = {
            let owner = run.clone();
            relative_run(&owner, &run).unwrap()
        };
        assert_eq!(equal, "");
    }
}
