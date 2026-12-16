---

---

# @exec resolve-pr-base

```config
inputs.prev_branch_path: artifact://pr-branch.txt?
inputs.base_ref: content("artifact://base_ref")?
outputs.base_ref_to_open_pr: artifact://pr-base-ref.txt
```

```run
prev_branch=""
if [ -n "{prev_branch_path}" ] && [ -f "{prev_branch_path}" ]; then prev_branch=$(cat "{prev_branch_path}"); fi
base_ref="{base_ref}"
if [ -z "$base_ref" ]; then
  base_ref=$(git -C "$GREMLINS_PROJECT_ROOT" symbolic-ref refs/remotes/origin/HEAD 2>/dev/null | sed 's|^refs/remotes/origin/||')
  [ -z "$base_ref" ] && base_ref="main"
fi
printf '%s' "${prev_branch:-$base_ref}" > "{base_ref_to_open_pr}"
```

# @exec diff-summary

```config
inputs.base_ref_to_open_pr: content("artifact://pr-base-ref.txt")
outputs.diff_summary: artifact://diff-summary.txt
```

```run
git_diff_summary "{base_ref_to_open_pr}" > "{diff_summary}"
```

# @sequence compose-pr

```config
skip-if-exists: artifact://pr-title.txt
```

## @agent

```config
inputs.base_ref_to_open_pr: content("artifact://pr-base-ref.txt")
inputs.plan_issue_number: content("artifact://plan-issue-number.txt")
inputs.plan: content("artifact://plan.md")?
inputs.diff_summary: content("artifact://diff-summary.txt")
outputs.pr_title: artifact://pr-title.txt
outputs.pr_body: artifact://pr-body.md
```

You are composing a GitHub pull request for implementation work that has already been committed.

## Implementation plan

<plan>
{plan}
</plan>

## Changes since base

<diff>
{diff_summary}
</diff>

Do NOT run git commands or inspect the working tree — all the information you need is above.
Write exactly the following two files using the provided content, then stop:

- `{pr_title}` — One line: the PR title. Derive from the plan heading.
- `{pr_body}` — The PR body in markdown. Summarize the plan briefly, then reference the changes from the diff summary. Include `Closes #{plan_issue_number}` on its own line.

The PR will target `{base_ref_to_open_pr}`. The branch name, push, and `gh pr create` are handled by another stage — do not generate a branch name.
# @exec push-and-open

```config
inputs.base_ref_to_open_pr: content("artifact://pr-base-ref.txt")
inputs.pr_title: content("artifact://pr-title.txt")
inputs.pr_body_file: artifact://pr-body.md
outputs.pr_number: artifact://pr-number.txt
outputs.pr_url: artifact://pr-url.txt
outputs.pr_branch: artifact://pr-branch.txt
```

```run
gh_create_pr "{base_ref_to_open_pr}" "{pr_title}" "{pr_body_file}" "{pr_number}" "{pr_url}" "{pr_branch}"
```

