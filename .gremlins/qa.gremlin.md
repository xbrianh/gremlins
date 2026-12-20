---
description: Checks, tests, reviews and fixes a range of commits that already exists, and on landing squashes its fixes into one commit on the branch you land from. Use to review work that is already committed on a branch. Does not implement a plan.

arguments.target-ref: string?
arguments.base-ref: string?
arguments.instructions: string?
bind.instructions: artifact://instructions.md
---

QA a range of commits already present in the repository — there is no
plan file, so this pipeline verifies, reviews, and fixes an existing
slice of history rather than implementing a plan.

Usage:
  gremlins launch qa
  gremlins launch qa --target-ref feature-branch --base-ref main
  gremlins launch qa --target-ref <sha> --base-ref <sha>
  gremlins launch qa --instructions "Do not support old formats."

Parameters (launch-time):
  target-ref  (optional)  tip of the commit range under QA (default: HEAD)
  base-ref    (optional)  base of the commit range under QA
                          (default: the repo's default branch)
  instructions  (optional)  guidance for the reviewers and the agents that
                            make fixes

The commits under QA are `git diff <base-ref>..<target-ref>`. The worktree
is checked out at `target-ref`; the diff and structural report are computed
relative to `base-ref`. QA runs format + check + test, performs semantic
and structural review, addresses the findings, re-verifies, and writes a
commit message. `gremlins land` then squashes the QA fixes into a single
commit on the branch checked out where it runs; the commits under QA are
left as they are.

# @bootstrap

```config
outputs.base_sha: artifact://base_sha
outputs.target_sha: artifact://target_sha
```

```launch
set -euo pipefail
TARGET_REF={target-ref}
[ -z "$TARGET_REF" ] && TARGET_REF=HEAD
BASE_REF={base-ref}
if [ -z "$BASE_REF" ]; then
  BASE_REF=$(git -C "$GREMLINS_PROJECT_ROOT" symbolic-ref refs/remotes/origin/HEAD 2>/dev/null | sed 's|^refs/remotes/origin/||')
  [ -z "$BASE_REF" ] && BASE_REF=main
fi
TARGET_SHA=$(git -C "$GREMLINS_PROJECT_ROOT" rev-parse --verify "$TARGET_REF")
BASE_SHA=$(git -C "$GREMLINS_PROJECT_ROOT" rev-parse --verify "$BASE_REF")
git -C "$GREMLINS_PROJECT_ROOT" worktree add --detach "$GREMLIN_WORKDIR" "$TARGET_SHA"
printf "%s" "$BASE_SHA" > {base_sha}
printf "%s" "$TARGET_SHA" > {target_sha}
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
export PATH="${GREMLINS_BIN}:${PATH}"

```

# @exec verify-chunk-format

```config
timeout: 300
```

```run
make autoformat || true
```

```run
git add -A
```

```run
git diff --cached --quiet || git commit -m 'format'
```

# @sequence verify-chunk

```config
skip-if-exists: artifact://{loop_iter}/done
max-iterations: 7
```


## @exec cmd

```config
outputs.verify_log?: artifact://{loop_iter}/verify_output.txt
outputs.done?: artifact://{loop_iter}/done
outputs.exec_exit_code: artifact://{loop_iter}/exec_exit_code
timeout: 900
```

```run
(make -j8 check && make -j8 test) > "{verify_log}" 2>&1; rc=$?; printf '%d' "$rc" > "{exec_exit_code}"; if [ "$rc" -eq 0 ]; then printf 'done' > "{done}"; fi; true
```

## @agent fix

```config
skip-if-exists: artifact://{loop_iter}/done
inputs.verify_output: content("artifact://{loop_iter}/verify_output.txt")
inputs.instructions: content("artifact://instructions.md")?
prompt-files[]: style_guide.md
prompt-files[]: dev-env-howto.md
prompt-files[]: verify_fix.md
prompt-files[]: run_instructions.md
```

# @exec verify-chunk-commit

```run
git add -A
```

```run
git diff --cached --quiet || git commit -m "fix checks"
```

# @exec compute-diff

```config
# compute the diff of the whole range (plus any QA fixes)
inputs.base_sha: content("artifact://base_sha")
outputs.diff: artifact://diff.txt
```

```run
git diff {base_sha}..HEAD > "{diff}"
```

# @parallel reviews

Two semantic reviews, one review of the tests and one structural review.

```fork
git worktree add --detach "$GREMLIN_FORK_WORKDIR" HEAD
```

## @agent review-one

```config
inputs.diff: content("artifact://diff.txt")
inputs.instructions: content("artifact://instructions.md")?
outputs.filepath: artifact://review-one.md
prompt-files[]: style_guide.md
prompt-files[]: qa_review.md
prompt-files[]: run_instructions.md
```

## @agent review-two

```config
inputs.diff: content("artifact://diff.txt")
inputs.instructions: content("artifact://instructions.md")?
outputs.filepath: artifact://review-two.md
prompt-files[]: style_guide.md
prompt-files[]: qa_review.md
prompt-files[]: run_instructions.md
```

## @agent test-good

```config
inputs.diff: artifact://diff.txt
inputs.instructions: content("artifact://instructions.md")?
outputs.filepath: artifact://test-good-review.md
prompt-files[]: style_guide.md
prompt-files[]: test-good.md
prompt-files[]: run_instructions.md
```

## @sequence complexity-review


### @exec collect

```config
inputs.base_sha: content("artifact://base_sha")
outputs.report: artifact://complexity-report.md
outputs.tree: artifact://complexity-report.md.tree
outputs.dot: artifact://complexity-report.md.dot
outputs.adjacency: artifact://complexity-report.md.adjacency
timeout: 300
```

```run
cargo_modules_report "{base_sha}" "artifact://complexity-report.md" "{report}" "{tree}" "{dot}" "{adjacency}" "--two-dot"
```

### @agent complexity-review

```config
inputs.diff: content("artifact://diff.txt")
inputs.report: content("artifact://complexity-report.md")
inputs.instructions: content("artifact://instructions.md")?
outputs.filepath: artifact://complexity-review.md
prompt-files[]: run_instructions.md
```

# Structural complexity review

Review the architecture and module structure of the changes below. You are
reviewing **architecture**, not line-level correctness. The semantic
reviewers already handle bugs, logic errors, naming, and style — your job
is to identify structural problems that span files or modules.

## Evidence sources

Two sources are available:

1. **The diff** — the complete, exhaustive `git diff` of the commit
   range under QA. Every changed line is present with full surrounding
   context. New `pub` items, new imports, new trait bounds, new module
   declarations — they are all here. You can trust this diff as the
   authoritative record of every change; there is no need to read source
   files to confirm what is already shown.

2. **The structural report** — the `cargo-modules` analysis: changed
   modules, module trees, and module-level dependency adjacency (edges
   collapsed to `module -> dep1, dep2, …`).

The report's "Dependency changes" section compares this change with its
base: new and removed dependencies, downcasts, visibility, fields and
trait methods. Start there. It reads source text, so it misses
dependencies created inside macros.

The report is your primary evidence. The diff is exhaustive — treat it as
ground truth. Only read a source file if the diff is genuinely ambiguous
about something structural, which should be rare.

## What you must NOT do

- Do **not** run build, test, lint, or format commands.
- Do **not** run `cargo-modules` yourself — the report already captured
  its output.
- Do **not** flag issues already covered by semantic review (bugs, typos,
  naming, style).
- Do **not** treat module cycles as problems — they are legal Rust and
  `cargo-modules --acyclic` produces false positives on item-level owns
  edges. Cross-layer coupling is the signal that matters.

## What to flag

In priority order:

1. **Broken encapsulation**. Code that reaches around a trait, struct or
   module instead of asking its owner. Go through every entry under
   "Dependency changes" and read the cited line. Flag:
   - a concrete type used where a trait it implements (the report names
     the trait) or an existing method would do, and every new downcast
   - a field, method or item made visible, or a trait method added, only
     so that a caller can reach internals
   - a mode flag passed through layers (the same new field on several
     structs is the usual sign), or one policy decided in two places
   - a new link between modules when the owner of the data could do the
     work, especially a link marked **now mutual**

   A new dependency is not a finding by itself. Say what it exposes or
   ties together, and name the owner that should do the work instead. An
   existing leak of the same kind does not excuse a new one.

2. **Cross-layer / bidirectional coupling**. A lower-layer module
   importing from a higher-layer one (e.g. a data layer importing from
   UI), or two modules importing from each other across a well-defined
   layer boundary. Use the dependency adjacency list to spot these.

3. **Fan-in / fan-out hotspots**. A module that is imported by 10+
   other modules (fan-in), or a module that imports 10+ others (fan-out).
   High fan-out often means a god module; high fan-in is fine if the
   module is a genuine utility or types crate but worth a second look.

4. **God modules**. A single module containing many public items across
   unrelated concerns. The module tree shows the hierarchy and visibility
   of every module but not item counts; confirm by reading only if the
   diff suggests unusually broad changes to a single module.

5. **Public API bloat**. Types or functions marked `pub` that are never
   used outside their own crate. The diff alone can suggest this; the
   dependency report is module-level and intra-crate only — confirm
   cross-crate callers by reading or grepping the changed sources.

## Output format

Write findings to `{filepath}` using exactly this per-finding schema
(same as the semantic reviewers, so the addressing stage can treat all
findings uniformly):

```
### `path/to/file.rs`, line <N>
**Category**: Encapsulation | Architecture | Coupling | Layering | Fan-in/out | Public API | Module boundaries
**Issue**: One sentence describing exactly what is wrong.
**Fix**: One sentence describing what to change.
```

- `line` is the line number in the **new version** of the file (the `+`
  side of the diff)
- Every finding must cite a specific file and line — no file-level or
  vague findings
- Use the category that best describes the structural problem

If there are no structural issues worth flagging, say so explicitly:

```
### No structural findings

The changed modules fit well within the existing architecture.
No broken encapsulation, cross-layer coupling, hotspots, god modules, or API bloat detected.
```

End with a 2–4 sentence overall summary of the architecture impact of
this change.

## Reference blocks

<diff>
{diff}
</diff>

<report>
{report}
</report>

**Write findings to `{filepath}`. Do not run build, test, lint, format,
or cargo-modules commands. Reading relevant source files is allowed.**

# @exec collect-reviews

```config
inputs.review_one: artifact://review-one.md
inputs.review_two: artifact://review-two.md
inputs.test_good_review: artifact://test-good-review.md
inputs.complexity_review: artifact://complexity-review.md
outputs.findings: artifact://findings.md
```

```run
{
  printf '# Code review one\n\n' && cat "{review_one}"
  printf '\n\n# Code review two\n\n' && cat "{review_two}"
  printf '\n\n# Test review\n\n' && cat "{test_good_review}"
  printf '\n\n# Structural complexity review\n\n' && cat "{complexity_review}"
} > "{findings}"
```

# @use address-findings

```config
options.findings: artifact://findings.md
```

# @exec verify-address-format

```config
timeout: 300
```

```run
make autoformat || true
```

```run
git add -A
```

```run
git diff --cached --quiet || git commit -m 'format'
```

# @sequence verify-address

```config
skip-if-exists: artifact://{loop_iter}/done
max-iterations: 7
```


## @exec cmd

```config
outputs.verify_log?: artifact://{loop_iter}/verify_output.txt
outputs.done?: artifact://{loop_iter}/done
outputs.exec_exit_code: artifact://{loop_iter}/exec_exit_code
timeout: 900
```

```run
(make -j8 check && make -j8 test) > "{verify_log}" 2>&1; rc=$?; printf '%d' "$rc" > "{exec_exit_code}"; if [ "$rc" -eq 0 ]; then printf 'done' > "{done}"; fi; true
```

## @agent fix

```config
skip-if-exists: artifact://{loop_iter}/done
inputs.verify_output: content("artifact://{loop_iter}/verify_output.txt")
inputs.instructions: content("artifact://instructions.md")?
prompt-files[]: style_guide.md
prompt-files[]: dev-env-howto.md
prompt-files[]: verify_fix.md
prompt-files[]: run_instructions.md
```

# @exec verify-address-commit

```run
git add -A
```

```run
git diff --cached --quiet || git commit -m "fix checks"
```

# @agent commit-message

```config
inputs.diff: content("artifact://diff.txt")
inputs.decisions: content("artifact://address/decisions.md")
outputs.commit_message: artifact://commit_message.txt
```

# Write a QA commit message

Write a single git commit message that describes the **QA fixes** applied to the
changes under review. The diff of the original changes is provided below for
context, but the commit message must center on what the QA pass fixed.

## Diff (context only)

<diff>
{diff}
</diff>

## QA fixes applied

Each finding from the reviewers, and whether it was fixed or declined.

<decisions>
{decisions}
</decisions>

## Output

Write the commit message to the file at `{commit_message}`. Do not read other
files or run commands — the two inputs above are all you need.

A git commit message has this structure:

- A subject line: must start with "QA fixes for" followed by a short description
  of what was fixed, at most 72 characters total.
- A blank line.
- A body: a few short paragraphs summarizing the categories and nature of
  fixes applied during QA. Write fresh prose — do not paste the diff or the
  decisions verbatim.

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
