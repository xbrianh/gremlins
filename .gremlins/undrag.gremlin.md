---
description: Plans, implements and reviews a change in a separate worktree, then makes one refactoring pass to lower the drag score of the code it touched, and squash-merges the result on landing. Use for a feature or fix, described by instructions or an existing plan, that should also leave the changed code simpler.

require-one-of[]: instructions, plan
arguments.instructions: string?
arguments.plan: filepath?
arguments.base_ref: string?
arguments.drag-model: string? = chatgpt/gpt-6-luna
arguments.estimates-per-survey: string? = 5
arguments.p: string?
arguments.skip-maintainability: string?
arguments.drag-config: filepath?
cli-out.base_sha: artifact://base_sha
cli-out.drag_config: artifact://drag_config.json
---

undrag — implement a feature (plan → implement-and-qa), then run a
single-pass drag reduction on the changed code.  The drag target is
auto-detected from the common ancestor directory of all changed .rs files.

Usage:
  gremlins launch undrag --instructions "add a --json flag to gremlins ls"
  gremlins launch undrag --plan plans/feature.md
  gremlins launch undrag --plan plans/feature.md --drag-model openai/gpt-4o

Parameters (launch-time):
  instructions              (optional)  feature description
  plan                      (optional)  path to a plan file
  base_ref                  (optional)  git ref for the worktree (default: HEAD)
  drag-model                (optional)  model for comprehensibility scoring
  estimates-per-survey      (optional)  LLM estimates per survey (default: 5)
  p                         (optional)  package-maintainability weight exponent
  skip-maintainability      (optional)  skip package maintainability scoring
  drag-config               (optional)  path to a drag config JSON file

NOTE: the bootstrap source is named `drag-model` (not `model`) because
`model` collides with gremlins' own global --model flag.

# @bootstrap

```launch
# Build the drag config JSON file. The `path` field is left unset
# — detect-target sets it after the feature is implemented.
# Written directly into artifacts/; GREMLINS_DRAG_CLI_CONFIG points
# to the artifact path so agents and gremlins-drag pick it up.
# ── stages ────────────────────────────────────────────────────────────
gremlins:bind_artifact("artifact://plan.md", plan)
```

```launch
gremlins:bind_artifact("artifact://instructions.md", instructions)
```

```launch
gremlins:bind_artifact("artifact://base_ref", base_ref)
```

```launch
BASE_REF={base_ref} && SHA=$(git -C "$GREMLINS_PROJECT_ROOT" rev-parse --verify "${BASE_REF:-HEAD}") && git -C "$GREMLINS_PROJECT_ROOT" worktree add --detach "$GREMLIN_WORKDIR" "$SHA" && echo "$SHA" > "$GREMLINS_STATE_DIR/artifacts/base_sha"
```

```launch
DRAG_CONFIG_SRC={drag-config} DRAG_MODEL={drag-model} DRAG_ESTIMATES={estimates-per-survey} DRAG_P={p} DRAG_SKIP_MAINT={skip-maintainability} drag-bootstrap-config "$GREMLINS_STATE_DIR/artifacts/drag_config.json"
```

```env
export GREMLINS_OPENAI_AGENTS_MAX_TURNS="1000"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-${GREMLINS_PROJECT_ROOT}/.cargo-gremlin-target}"
export CARGO_INCREMENTAL=0
THE_ENV="${GREMLINS_PROJECT_ROOT}/.gremlins/env"
if [ -f "$THE_ENV" ]; then
    source "$THE_ENV"
fi
export PREFIX="${GREMLINS_STATE_DIR}/install"
export PATH="${GREMLINS_PROJECT_ROOT}/.gremlins/bin:${PATH}"
export GREMLINS_DRAG_CLI_CONFIG="$GREMLINS_STATE_DIR/artifacts/drag_config.json"
# GREMLINS_DRAG_CLI_CONFIG is frozen at bootstrap.  Targets are
# passed on the gremlins-drag CLI by each drag stage.

```

# @use plan

```config
# ── feature: plan ─────────────────────────────────────────────────
prompt-files[]: style_guide.md
prompt-files[]: plan.md
```

# @use implement-and-qa

```config
# ── feature: implement & QA ────────────────────────────────────────
options.verify_cmds[]: make -j8 check
options.verify_cmds[]: make -j8 test
```

# @exec detect-target

```config
# ── detect the drag target from the feature diff ───────────────────
# Capture the commit before drag changes start.
inputs.base_sha: content("artifact://base_sha")
outputs.target: artifact://drag/target.txt
outputs.drag_base_sha: artifact://drag/drag_base_sha.txt
```

```run
git -C "$GREMLIN_WORKDIR" rev-parse HEAD | tr -d '\n' > {drag_base_sha}
```

```run
BASE_SHA="{base_sha}"
CHANGED_FILES=()
# Collect changed .rs files relative to the feature base.
while IFS= read -r -d '' f; do CHANGED_FILES+=("$f"); done < <(git diff "$BASE_SHA...HEAD" --name-only -z -- '*.rs')
if [ ${#CHANGED_FILES[@]} -eq 0 ]; then
  # No .rs files changed — widen to all changed files.
  while IFS= read -r -d '' f; do CHANGED_FILES+=("$f"); done < <(git diff "$BASE_SHA...HEAD" --name-only -z)
fi
if [ ${#CHANGED_FILES[@]} -eq 0 ]; then
  TARGET="."
else
  # Find the common ancestor directory of all changed files.
  TARGET=$(dirname "${CHANGED_FILES[0]}")
  while true; do
    all_under=1
    for f in "${CHANGED_FILES[@]}"; do
      case "$f" in
        "$TARGET"/*) ;;
        *) all_under=0; break ;;
      esac
    done
    if [ "$all_under" -eq 1 ] || [ "$TARGET" = "." ]; then
      break
    fi
    TARGET=$(dirname "$TARGET")
  done
fi
echo "detected drag target: $TARGET"
printf "%s" "$TARGET" > "{target}"
# artifact for: {target}
```

# @exec drag-baseline

```config
# ── drag: baseline score ──────────────────────────────────────────
inputs.target: content("artifact://drag/target.txt")
outputs.drag_baseline: artifact://drag/baseline-report.json
outputs.drag_score: artifact://drag/drag_best.txt
```

```run
gremlins-drag "{target}" > {drag_baseline}
```

```run
DRAG=$(jq '.drag' {drag_baseline})
printf "%s" "$DRAG" > {drag_score}
echo "baseline drag sum = $DRAG"
```

# @exec drag-explain

```config
# ── drag: model explanation ───────────────────────────────────────
outputs.explain: artifact://drag/explain.txt
```

```run
gremlins-drag --explain > {explain}
```

# @agent drag-plan

```config
# ── drag: plan the refactoring ────────────────────────────────────
model: copilot/claude-opus-5.5
inputs.target: content("artifact://drag/target.txt")
inputs.drag_baseline: content("artifact://drag/baseline-report.json")
inputs.explain: content("artifact://drag/explain.txt")
inputs.diff: content("artifact://diff.txt")
inputs.feature_plan: content("artifact://plan.md")
outputs.plan: artifact://drag/plan.md
outputs.skip?: artifact://drag/skip.txt
idle-timeout: 600
```

You are planning a refactor of the target at {target} to reduce its drag score.

**Your overriding goal is simple, beautiful, correct code.** Drag is the
metric, but genuine maintainability is the objective. The best refactorings
are often the hardest — restructuring module boundaries, untangling
control flow, redesigning abstractions. Do not reach for the easy change
when the right change is within reach. Effort spent now on quality means
far less maintenance burden later.

## The original feature plan

The feature was implemented from the plan below.  **Your refactoring
must preserve this functionality.**  The plan describes behavior the
feature is intended to provide; the drag reduction pass must not
remove, weaken, or regress any of it.  When a refactoring strategy
would change or drop planned behavior, treat that strategy as out of
scope and choose a different one.

<feature_plan>
{feature_plan}
</feature_plan>

## The feature diff

The target was just modified by a feature implementation.  The diff of
that feature is provided below — use it to understand what changed and
focus your refactoring on the new or modified code.

<feature_diff>
{diff}
</feature_diff>

## Baseline drag report

The current drag score for the target is shown below.  This is the
starting point — your refactoring will reduce it.

<baseline_report>
{drag_baseline}
</baseline_report>

## Drag model (how drag is computed)

{explain}

## How refactoring moves affect the score

### token_count
Reducing a module's own token count directly lowers its footprint
(since footprint includes the module itself) and may also reduce
footprints of upstream modules that transitively depend on it.
Smaller total code means less surface area for bugs and lower
cognitive load. However, token_count alone is a small part of the
total drag: the comprehensibility and package-maintainability
multipliers can each amplify drag by up to ~12× (when m=2.5 or
p=2.5). The footprint multiplier (1+footprint)^w2 is unbounded.

### footprint
A module's footprint is the token sum of everything it transitively
depends on. Breaking deep dependency chains, inlining small
single-use helpers back into their callers, and avoiding unnecessary
cross-module couplings all reduce footprint. When a module is
refactored to depend on fewer other modules, its footprint
shrinks — and every upstream module that depends on it may also
benefit. Footprint enters the formula as (1+footprint)^w2; larger
footprints amplify drag sub-linearly (w2=0.5 gives square-root
growth).

### comprehensibility
Comprehensibility is a multiplier on the footprint term:
exp(m·(1−comp)). The survey dimensions and their anchors are
described in the drag model above. To raise comprehensibility,
target the dimensions dragging a module's score down: split
dumping-ground files by concern (cohesion), break up mega-functions
(sizing), and relocate inline tests out of the production file
(test_hygiene), alongside naming, control-flow, data-flow, and
abstraction improvements. The effect is multiplicative with
footprint, so improving comprehensibility on a high-footprint module
yields more drag reduction than on a low-footprint one.

### package maintainability (only when `maint_score` is present)
Package maintainability is scored on ten dimensions (each 0–4),
normalized over 40 points; the dimensions and their anchors are
described in the drag model above. The package multiplier
exp(p·(1−maint)) amplifies the sum of module drags within that
package; low maintainability can increase effective drag by up to
exp(p). Improving any of the ten dimensions — extracting duplicated
logic into shared helpers, isolating changes to fewer files,
tightening cross-module interfaces, flattening deep transitive
chains, reducing public API surface, or sealing abstraction
boundaries — raises maint_score and shrinks the package multiplier.

## Splitting vs merging modules

Splitting one module into two can increase or decrease total drag
depending on how the split affects each factor:

- **token_count**: Splitting redistributes tokens across modules.
  Total token_count across the package may stay roughly the same
  (modulo any new imports, re-exports, or glue code).
- **footprint**: Each half may still carry the same shared
  transitive dependencies. If module A imports module B, A's
  footprint includes B's tokens plus everything B depends on —
  so splitting can increase the sum of footprints even when total
  tokens are unchanged.
- **comprehensibility**: Smaller, focused modules may be easier
  to understand (raising comp). Conversely, fragmentation across
  many files can obscure the overall design and force readers to
  jump between files (lowering comp). The net effect depends on
  whether the split creates clean conceptual boundaries or scatters
  related logic.
- **package maintainability** (when packages are present): More
  modules may affect decomposition, change isolation, and
  duplication scores. A split that creates clean, independent
  boundaries can improve these dimensions. A split that scatters
  related logic across files can hurt them. When no packages are
  scored, this dimension does not apply.

Example — splitting one module into two when both still share the
same transitive dependencies:

One module (2000 tokens, footprint 5000, comp 0.5, w2=0.5, m=2.5):
  drag = (1+5000)^0.5 · exp(2.5·0.5) ≈ 70.7 · 3.49 ≈ 246.8

Split into A (1000 tokens) and B (1000 tokens), where A depends on B
and both depend on shared downstream modules (3000 tokens beyond
A/B themselves):
  drag(A) = (1+5000)^0.5 · exp(2.5·0.5) ≈ 70.7 · 3.49 ≈ 246.8
  drag(B) = (1+4000)^0.5 · exp(2.5·0.5) ≈ 63.3 · 3.49 ≈ 220.8
  total ≈ 467.6

Here splitting increased total drag because both halves still carry
the shared footprint. The outcome can differ when a split severs
real dependency edges (reducing actual transitive reach) or when
comprehensibility improves enough to offset the footprint penalty.

Merging two modules reverses the analysis: footprint may decrease
(fewer module-to-module edges), but comprehensibility may suffer if
the result is a large, unfocused file. When packages are present,
the net effect on package maintainability dimensions depends on
whether the merge consolidates related logic or creates a monolithic
blob. When no packages are scored, this dimension does not apply.

## Your job

Write a high-level refactoring strategy — not a step-by-step
implementation guide. The implementation agent will figure out
concrete edits; your job is to set direction.

- Identify 2–4 specific drag drivers in the baseline report
  (high-footprint modules, low-comprehensibility modules, heavy
  cross-module coupling, etc.) that the feature diff touched or
  made worse.
- For each driver, describe the **strategy** to reduce it:
  e.g. "break the dependency chain between X and Y by inverting
  control through a trait" or "split the 3000-token dumping-ground
  module Z by concern into three focused modules."
- Explain **why** each strategy should reduce drag — which term(s)
  in the formula it affects.
- Prioritize the strategies in the order they should be applied.
- Keep the plan short: a few paragraphs of prose, not a long
  checklist. The implementation agent has the full codebase and
  will determine exact details.

### What to avoid

- Test reorganization as a primary strategy (tests are stripped
  from drag scoring; `mod tests` at bottom of file is fine).
- Cosmetic-only changes (renames, reordering, whitespace).
- Splitting files purely to split — only split when it severs
  real dependency edges or creates cleaner conceptual boundaries.

### Principles

- **Correctness and code quality above all.** Prefer changes that
  make the code genuinely better, even when they require more work.
- **Focus on the changed code** (see feature diff). The feature
  implementation is most likely to carry fresh drag; it also
  benefits most from review.
- **Scope is not limited.** If the right fix restructures module
  boundaries across several files, that is fine. Just make sure
  it is completable in a single pass.

## When no refactor is warranted

Drag reduction is optional. If the feature diff did not meaningfully
worsen the structure of the code it touched (e.g. mechanical call-site
plumbing, small bug fixes), do NOT invent changes to fill a quota.
Instead write a short justification to `{plan}` starting with the line
`NO_REFACTOR`, and also write the single word `skip` to `{skip}`.
The implementation stage will then be skipped and the pipeline will
finish normally. Only write `{skip}` in this case.

Write the plan to `{plan}`. Do NOT edit source files.


# @sequence drag-implement-guard

```config
skip-if-exists: artifact://drag/skip.txt
```

── drag: implement & QA ──────────────────────────────────────────
Skipped (implement + re-measure) when drag-plan decides no refactor
is warranted. drag-combine-diff still runs: commit-message needs it.

## @use drag-implement-and-qa

```config
definition: implement-and-qa
options.verify_cmds[]: make -j8 check
options.verify_cmds[]: make -j8 test
options.diff_base: artifact://drag/drag_base_sha.txt
options.artifact_ns: drag/
```

## @exec drag-after

```config
# ── drag: re-measure after refactoring ──────────────────────
inputs.target: content("artifact://drag/target.txt")
outputs.drag_after_report: artifact://drag/after-report.json
outputs.drag_after: artifact://drag/drag_after.txt
```

```run
gremlins-drag "{target}" > {drag_after_report}
```

```run
DRAG=$(jq '.drag' {drag_after_report})
printf "%s" "$DRAG" > {drag_after}
echo "after drag sum = $DRAG"
```

# @exec drag-combine-diff

```config
# ── combined diff (feature + drag) ────────────────────────────────
inputs.base_sha: content("artifact://base_sha")
outputs.diff: artifact://final-diff.txt
```

```run
git diff "{base_sha}"...HEAD > {diff}
```

# @agent commit-message

```config
# ── commit message ────────────────────────────────────────────────
inputs.plan: content("artifact://plan.md")
inputs.diff: content("artifact://final-diff.txt")
inputs.address_summary: content("artifact://address-summary.md")
inputs.drag_plan: content("artifact://drag/plan.md")
inputs.drag_before: content("artifact://drag/drag_best.txt")
inputs.drag_after: content("artifact://drag/drag_after.txt")?
inputs.target: content("artifact://drag/target.txt")
outputs.message: artifact://commit_message.txt
```

Write a git commit message describing the changes.

## Feature plan

<plan>
{plan}
</plan>

## Combined diff (feature + drag reduction)

<diff>
{diff}
</diff>

## Review fixes applied

<summary>
{address_summary}
</summary>

## Drag reduction

The feature was followed by an automatic drag reduction pass.
Drag before: {drag_before}
Drag after:  {drag_after} (empty if no refactor was applied)
Target: {target}

Drag reduction plan:
<drag_plan>
{drag_plan}
</drag_plan>

## Output

Write the commit message to the file at `{message}`. Do not read
other files or run commands — the inputs above are all you need.

A git commit message has this structure:

- A subject line: a concise, imperative-mood summary of the change, at
  most 72 characters.  Mention drag reduction only if it was applied.
- A blank line.
- A body: a few short paragraphs describing what changed and why,
  including the drag reduction if one was applied (if the drag plan
  starts with NO_REFACTOR, no refactor was made; do not claim one).  Write fresh prose — do not paste the
  plan or diff verbatim.


# @land

```config
# ── land ──────────────────────────────────────────────────────────────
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
