---
description: Plans, implements, reviews and verifies a change in a separate worktree, then squash-merges it into the local checkout on landing. Use for a self-contained code change, described by instructions or an existing plan, that does not need a pull request.

require-one-of[]: instructions, plan
arguments.instructions: string?
arguments.plan: filepath?
arguments.base_ref: string?
bind.plan: artifact://plan.md
bind.instructions: artifact://instructions.md
bind.base_ref: artifact://base_ref
---


# @bootstrap

```config
outputs.base_sha: artifact://base_sha
```

```launch
BASE_REF={base_ref} && SHA=$(git -C "$GREMLINS_PROJECT_ROOT" rev-parse --verify "${BASE_REF:-HEAD}") && git -C "$GREMLINS_PROJECT_ROOT" worktree add --detach "$GREMLIN_WORKDIR" "$SHA" && echo "$SHA" > {base_sha}
```

```env
export GREMLINS_OPENAI_AGENTS_MAX_TURNS='1000'
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-${GREMLINS_PROJECT_ROOT}/.cargo-gremlin-target}"
THE_ENV="${GREMLINS_PROJECT_ROOT}/.gremlins/env"
if [ -f "$THE_ENV" ]; then
    source "$THE_ENV"
fi
# Keep `make install` in this worktree's gitignored target/ so it won't
# overwrite binaries in /usr/local or interfere with concurrent runs.
export PREFIX="${GREMLIN_WORKDIR}/target/install"
export PATH="${GREMLINS_PROJECT_ROOT}/.gremlins/bin:${PATH}"

```

# @use plan

```config
prompt-files[]: style_guide.md
prompt-files[]: plan.md
```

# @use implement-and-qa

```config
options.verify_cmds[]: make -j8 check
options.verify_cmds[]: make -j8 test
```

# @agent commit-message

```config
inputs.plan: content("artifact://plan.md")
inputs.diff: content("artifact://diff.txt")
inputs.decisions: content("artifact://address/decisions.md")
outputs.commit_message: artifact://commit_message.txt
```

# Write a commit message

Describe the changes below as a git commit message.

## The plan

<plan>
{plan}
</plan>

## The diff

<diff>
{diff}
</diff>

## Fixes made in response to review

Each finding from the reviewers, and whether it was fixed or declined.

<decisions>
{decisions}
</decisions>

## Output

Write the commit message to the file at `{commit_message}`. Do not read other
files or run commands — the three inputs above are all you need.

A git commit message has this structure:

- A subject line: a concise, imperative-mood summary of the change, at most
  72 characters.
- A blank line.
- A body: a few short paragraphs describing what changed and why, including
  any notable fixes. Write fresh prose — do not paste the plan or diff
  verbatim.

# @land

```config
inputs.message: artifact://commit_message.txt
```

```run
WORKTREE_HEAD=$(git -C "$GREMLIN_WORKDIR" rev-parse HEAD)
```

```run
git merge --squash "$WORKTREE_HEAD"
```

```run
git diff --cached --quiet || git commit -F "{message}"
```

```clean
git worktree remove --force "$GREMLIN_WORKDIR" || true
```

```clean
git worktree prune
```
