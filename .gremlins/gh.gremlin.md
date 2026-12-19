---
description: Plans, implements, reviews and verifies a change in a separate worktree, opens a GitHub pull request, addresses Copilot review and CI failures, and merges the pull request on landing. Use for a code change, described by instructions or an existing plan or issue, that should go through a pull request.

require-one-of[]: instructions, plan
arguments.instructions: string?
arguments.plan: filepath, string?
arguments.base_ref: string?
bind.plan: artifact://plan.md
bind.instructions: artifact://instructions.md
---


# @bootstrap

```config
outputs.base_sha: artifact://base_sha
outputs.resolved_base_ref: artifact://base_ref
```

```launch
BASE_REF={base_ref}; if [ -z "$BASE_REF" ]; then BASE_REF=$(git -C "$GREMLINS_PROJECT_ROOT" symbolic-ref refs/remotes/origin/HEAD 2>/dev/null | sed "s|^refs/remotes/origin/||"); [ -z "$BASE_REF" ] && BASE_REF="main"; fi; printf "%s" "$BASE_REF" > {resolved_base_ref}
```

```launch
SHA=$(git -C "$GREMLINS_PROJECT_ROOT" rev-parse --verify "${BASE_REF:-HEAD}") && git -C "$GREMLINS_PROJECT_ROOT" worktree add --detach "$GREMLIN_WORKDIR" "$SHA" && echo "$SHA" > {base_sha}
```

```env
export GREMLINS_OPENAI_AGENTS_MAX_TURNS='1000'
THE_ENV="${GREMLINS_PROJECT_ROOT}/.gremlins/env"
if [ -f "$THE_ENV" ]; then
    source "$THE_ENV"
fi
# Keep `make install` in this worktree's gitignored target/ so it won't
# overwrite binaries in /usr/local or interfere with concurrent runs.
export PREFIX="${GREMLIN_WORKDIR}/target/install"
export PATH="${GREMLINS_PROJECT_ROOT}/.gremlins/bin:${PATH}"

```

# @use plan-gh

```config
# placeholders: plan, base_ref, instructions
prompt-files[]: style_guide.md
```

You are creating an implementation plan for a single gremlin.

## Where to write

Write your final plan to the file at `{plan}`. This file does not exist yet — you are creating it.

## Input: pre-existing plan (if any)

If the file `plan.md` already exists and is non-empty in the current directory, read it as source material. Refine its content into the plan. The file must begin with a `# Title` H1 on the very first line — if the existing content has no leading H1, derive a concise title from the content and add it as the first line.

If `plan.md` does not exist, gather context from the codebase and create a plan from scratch.

## Base branch

This implementation targets branch `{base_ref}`. Read the existing code on this branch to understand the current state before planning.

## Instructions

{instructions}

## Plan anatomy

Write the plan following the structure below. The gremlin explores the repo, reads the code, and figures out the specific files and edits — the plan gives it the destination, not driving directions.

### 1. Goal (one sentence)

What changes and why. If the motivation requires more than a sentence, give it its own short section, but keep it tight.

### 2. Changes

Describe the changes at the level of crates, packages, and modules — not individual files, line numbers, or diffs. The repo's own AGENTS.md files already document what each piece is for; the plan says what happens to them.

Each change names a crate, package, or module and describes the general transformation:

- **Good:** "Add a `yaml_io` module to the `_gremlins_core` Rust crate. All Python call sites that currently import from `gremlins.utils.yaml_io` switch to `_gremlins_core.utils.yaml_io`. Delete the Python `gremlins/utils/yaml_io.py` module."
- **Avoid:** "Edit `gremlins/executor/gremlin.py` line 31: change import from `gremlins.utils.yaml_io` to `_gremlins_core.utils.yaml_io`."

The gremlin reads the code and discovers which specific files need editing. Giving it a file-by-file script is both wasteful and counterproductive.

### 3. Constraints and guardrails

Non-obvious rules the gremlin must respect — gotchas that wouldn't be apparent from reading the code or the project's AGENTS.md files:

- "Must handle None inputs" (when the type system won't catch it)
- "No backward-compatibility shims" (project convention)
- "The error type must follow the pattern in convert.rs" (consistency)
- "Don't touch cmd_backend.rs or openrouter_backend.rs" (intentional exclusion)

Omit constraints that are already obvious from the code or project conventions.

### 4. Verification

How to know the work is done, in behavioral terms. The project already has `make test` and `make check`; describe what correctness looks like:

- What behavior should hold when the work is done
- Any new promise the system makes that deserves a permanent test. Often there is none.
- Any non-obvious verification step that `make test` won't catch

Don't list test files or test commands — describe what "correct" means, not how to run the suite.

## Rules

- **No design options.** State what will be done. If the approach isn't obvious enough to commit to in writing, the plan isn't ready.
- **One gremlin's worth.** The plan must be completable in one gremlin invocation. If the work is too large, say so.
- **Not a change script.** Do not list files, line numbers, or diffs. Describe at the level of crates, packages, and modules.

Start the plan with a `# Title` H1 header — the recipe uses awk to find the first H1 in plan.md to derive the GitHub issue title. The H1 must be the very first line.

If the plan references an existing issue or PR, mention it early in the body (e.g., "Ref #123").

# @use implement-and-qa

```config
options.verify_cmds[]: make -j8 check
options.verify_cmds[]: make -j8 test
```

# @use github-open-pr

# @use github-request-copilot-review

# @use github-wait-copilot

# @exec gather-github-review-content

```config
inputs.pr: content("artifact://pr-url.txt")
outputs.github_review_content: artifact://github-review-content.md
```

```run
gh_gather_review_content "{pr}" > "{github_review_content}"
```

# @exec prepare-github-findings

```config
inputs.base_sha: content("artifact://base_sha")
inputs.plan: artifact://plan.md
outputs.github_plan: artifact://github/plan.md
outputs.github_diff: artifact://github/diff.txt
```

```run
cp "{plan}" "{github_plan}"
```

```run
git diff {base_sha}...HEAD > "{github_diff}"
```

# @use address-findings

```config
options.artifact_ns: github/
options.findings: artifact://github-review-content.md
```

# @use check-and-fix

```config
options.artifact_ns: github/
options.cmds[]: make -j8 check
options.cmds[]: make -j8 test
```

# @use github-push-to-pr-branch

# @agent github-reply-to-reviews

```config
inputs.pr: content("artifact://pr-url.txt")
inputs.content: content("artifact://github-review-content.md")
inputs.decisions: content("artifact://github/address/decisions.md")
prompt-files[]: github_reply_to_reviews.md
```

# @use github-wait-ci

```config
prompt-files[]: style_guide.md
prompt-files[]: dev-env-howto.md
```

Review the CI check output below and decide whether corrective action is needed.

If the output indicates **all checks passed** (e.g. "ci-gate: all checks passed", "no failures", or similar), reply with a brief confirmation that CI is green and exit normally. Do **not** modify any files, run tests, or create commits.

If the output shows **failed or errored checks**, fix the code so the checks pass:

**Important constraints when fixing:**
- Fix the implementation code only.
- Do not modify CI configuration files (e.g. `.github/workflows/`).
- After fixing, stage the changed files by name and create a single git commit with a short descriptive message. Do not push.

---

**CI check output:**

{failure_output}


# @land

```config
inputs.pr_url: content("artifact://pr-url.txt")
```

```run
gh pr merge --squash --delete-branch "{pr_url}"
```

```run
git fetch origin
```

```run
git branch -f main origin/main 2>/dev/null || git merge --ff-only origin/main
```

```clean
git worktree remove --force "$GREMLIN_WORKDIR" || true
```

```clean
git worktree prune
```
