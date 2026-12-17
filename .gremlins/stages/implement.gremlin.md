---
options.artifact_ns: string = ""
required-prompt: true
---

# @exec select-implementation-plan

```config
inputs.original: artifact://{{options.artifact_ns}}plan.md
inputs.retry: content("artifact://{{options.artifact_ns}}{loop_iter - 1}/retry-plan.md")?
outputs.selected: artifact://{{options.artifact_ns}}{loop_iter}/implementation-plan.md
```

```run
if [ -n "{retry}" ]; then printf "%s\n" "{retry}" > "{selected}"; else cp "{original}" "{selected}"; fi
```

# @exec capture-implement-baseline

```config
# Records the tree before each attempt; `{loop_iter}` keeps judge
# retries distinct, the namespace keeps nested callers distinct.
outputs.baseline: artifact://{{options.artifact_ns}}{loop_iter}/implement-baseline
```

```run
tree_snapshot capture > "{baseline}"
```

# @agent implement

```config
inputs.plan: content("artifact://{{options.artifact_ns}}{loop_iter}/implementation-plan.md")
inputs.baseline: content("artifact://{{options.artifact_ns}}{loop_iter}/implement-baseline")
done-check: tree_snapshot check "{baseline}"
idle-timeout: 600
capture-events: true
prompt-files[]: {{prompt}}
```

# @exec git-commit

```run
git add -A
```

```run
git diff --cached --quiet || git commit -m "implement plan"
```

# @exec require-impl-progress

```config
inputs.base_sha: content("artifact://base_sha")
```

```run
git merge-base --is-ancestor "{base_sha}" HEAD || {
  echo "implement diverged from {base_sha}; expected fast-forward" >&2
  exit 1
}
```

```run
test "$(git rev-list --count "{base_sha}..HEAD")" -gt 0 || {
  echo "implement produced no commits since {base_sha}" >&2
  exit 1
}
```

