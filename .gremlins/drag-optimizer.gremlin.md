---
description: Makes one refactoring pass over a module or package to lower its drag score, with verification and review, and squash-merges the result on landing. Use to simplify existing code without changing its behaviour.

arguments.target: string?
arguments.drag-model: string?
arguments.instructions: string?
arguments.diff: filepath?
arguments.base_ref: string?
arguments.estimates-per-survey: string? = 5
arguments.p: string?
arguments.skip-maintainability: string?
arguments.drag-config: filepath?
cli-out.target: artifact://target.txt
cli-out.drag_model: artifact://drag_model.txt
cli-out.instructions: artifact://instructions.txt
cli-out.base_sha: artifact://base_sha
cli-out.drag_config: artifact://drag_config.json
cli-out.estimates_per_survey: artifact://comp_estimates.txt
cli-out.p: artifact://p.txt
cli-out.skip_maintainability: artifact://skip_maint.txt
---

Drag score optimizer — single-pass refactoring driven by gremlins-drag.

Usage:
  gremlins launch drag-optimizer --target crates/gremlins/src/lib.rs
  gremlins launch drag-optimizer --target src/ --drag-model openai/gpt-4o
  gremlins launch drag-optimizer --target my_pkg/ --instructions "focus on cyclomatic complexity"
  gremlins launch drag-optimizer --base_ref main
  gremlins launch drag-optimizer --base_ref main --instructions "focus on cyclomatic complexity"
  gremlins launch drag-optimizer --diff ../some-branch --instructions "focus on the diff"

Parameters (launch-time):
  target                    (optional)  module file or package directory to refactor
                                        when omitted, detected from the diff between
                                        base_ref and the current branch HEAD
  drag-model                (optional)  model for comprehensibility scoring (gremlins-drag --model)
  instructions              (optional)  extra guidance injected into the refactoring prompt
  diff                      (optional)  path to a diff file (e.g. from another branch)
                                        injected into the planning prompt so the planner
                                        can focus on the changed code
  base_ref                  (optional)  git ref for diff comparison base (worktree always checks out HEAD; default: HEAD)
  estimates-per-survey      (optional)  number of LLM estimates per survey (default: 5)

NOTE: the bootstrap source is named `drag-model` (not `model`) because `model`
collides with gremlins' own global --model flag.  Pass `--drag-model provider/model`
to forward a model spec to gremlins-drag.

How it works (a single drag pass — detect, measure, plan, implement, measure):
  1. Detect target — if --target was provided, use it; otherwise auto-detect
     from the diff between base_ref and branch HEAD.
  2. Measure — run gremlins-drag once to capture the baseline score.
  3. Explain — capture the drag model explanation (formula, surveys, curves).
  4. Plan — an agent inspects the baseline drag report and writes a
     refactoring strategy targeting the drag drivers.
  5. Implement & QA — implement the plan, then verify, review, and
     address review feedback (delegates to implement-and-qa).
  6. Measure — re-run gremlins-drag and compare before/after drag.
  7. Land — merge the worktree back into the main branch (manual via
     `gremlins land`).

# @bootstrap

```launch
# Build the drag config JSON file.  Scoring parameters come from the
# project config (or --drag-config override) with bootstrap overrides.
# Written directly into artifacts/; GREMLINS_DRAG_CLI_CONFIG points to
# it so gremlins-drag picks up scoring parameters.  Targets are passed
# positionally on the gremlins-drag CLI by each drag stage.
printf "%s" {target} > "$GREMLINS_STATE_DIR/artifacts/target.txt"
```

```launch
printf "%s" {drag-model} > "$GREMLINS_STATE_DIR/artifacts/drag_model.txt"
```

```launch
printf "%s" {instructions} > "$GREMLINS_STATE_DIR/artifacts/instructions.txt"
```

```launch
gremlins:bind_artifact("artifact://diff.txt", diff)
```

```launch
printf "%s" {estimates-per-survey} > "$GREMLINS_STATE_DIR/artifacts/comp_estimates.txt"
```

```launch
printf "%s" {p} > "$GREMLINS_STATE_DIR/artifacts/p.txt"
```

```launch
printf "%s" {skip-maintainability} > "$GREMLINS_STATE_DIR/artifacts/skip_maint.txt"
```

```launch
BASE_REF={base_ref} && BASE_SHA=$(git -C "$GREMLINS_PROJECT_ROOT" rev-parse --verify "${BASE_REF:-HEAD}") && HEAD_SHA=$(git -C "$GREMLINS_PROJECT_ROOT" rev-parse --verify HEAD) && git -C "$GREMLINS_PROJECT_ROOT" worktree add --detach "$GREMLIN_WORKDIR" "$HEAD_SHA" && printf "%s" "$BASE_SHA" > "$GREMLINS_STATE_DIR/artifacts/base_sha"
```

```launch
DRAG_CONFIG_SRC={drag-config} DRAG_MODEL={drag-model} DRAG_ESTIMATES={estimates-per-survey} DRAG_P={p} DRAG_SKIP_MAINT={skip-maintainability} drag-bootstrap-config "$GREMLINS_STATE_DIR/artifacts/drag_config.json"
```

```env
export GREMLINS_OPENAI_AGENTS_MAX_TURNS='1000'
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-${GREMLINS_PROJECT_ROOT}/.cargo-gremlin-target}"
export CARGO_INCREMENTAL=0
THE_ENV="${GREMLINS_PROJECT_ROOT}/.gremlins/env"
if [ -f "$THE_ENV" ]; then
    source "$THE_ENV"
fi
export PATH="${GREMLINS_PROJECT_ROOT}/.gremlins/bin:${PATH}"
export GREMLINS_DRAG_CLI_CONFIG="$GREMLINS_STATE_DIR/artifacts/drag_config.json"
# GREMLINS_DRAG_CLI_CONFIG points to the frozen drag config artifact for
# scoring parameters.  Targets are passed positionally on every call.
```

# @exec detect-target

```config
# ── detect the drag target (explicit --target, or diff-derived) ─────
# Capture the commit before drag changes start.
# If --target was supplied, use it.  Otherwise auto-detect from the
# diff between base_ref and the current branch HEAD.
inputs.base_sha: content("artifact://base_sha")
inputs.explicit_target: content("artifact://target.txt")
outputs.target: artifact://drag/target.txt
outputs.drag_base_sha: artifact://drag/drag_base_sha.txt
```

```run
git -C "$GREMLIN_WORKDIR" rev-parse HEAD | tr -d '\n' > {drag_base_sha}
```

```run
EXPLICIT="{explicit_target}"
if [ -n "$EXPLICIT" ]; then
  echo "using explicit target: $EXPLICIT"
  printf "%s" "$EXPLICIT" > "{target}"
else
  BASE_SHA="{base_sha}"
  CHANGED_FILES=()
  while IFS= read -r -d '' f; do CHANGED_FILES+=("$f"); done < <(git -C "$GREMLINS_PROJECT_ROOT" diff "$BASE_SHA...HEAD" --name-only -z -- '*.rs')
  if [ ${#CHANGED_FILES[@]} -eq 0 ]; then
    while IFS= read -r -d '' f; do CHANGED_FILES+=("$f"); done < <(git -C "$GREMLINS_PROJECT_ROOT" diff "$BASE_SHA...HEAD" --name-only -z)
  fi
  if [ ${#CHANGED_FILES[@]} -eq 0 ]; then
    TARGET="."
  else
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
fi
```

# @exec baseline

```config
# ── measure: baseline ───────────────────────────────────────────────
inputs.target: content("artifact://drag/target.txt")
outputs.report: artifact://baseline/report.json
outputs.drag_best: artifact://drag_best.txt
```

```run
gremlins-drag "{target}" > {report}
```

```run
DRAG=$(jq ".drag" {report})
printf "%s" "$DRAG" > {drag_best}
echo "baseline drag sum = $DRAG"
```

# @exec explain

```config
# ── drag model explanation (formula, surveys, curves) ────────────────
outputs.explain: artifact://explain.txt
```

```run
gremlins-drag --explain > {explain}
```

# @agent plan

```config
# ── plan: strategy for the single drag-reduction pass ───────────────
inputs.target: content("artifact://drag/target.txt")
inputs.drag_baseline: content("artifact://baseline/report.json")
inputs.explain: content("artifact://explain.txt")
inputs.instructions: content("artifact://instructions.txt")
inputs.diff: content("artifact://diff.txt")?
outputs.plan: artifact://drag/plan.md
idle-timeout: 600
```

You are planning a refactor of the target at {target} to reduce its drag score.

**Your overriding goal is simple, beautiful, correct code.** Drag is the
metric, but genuine maintainability is the objective. The best refactorings
are often the hardest — restructuring module boundaries, untangling
control flow, redesigning abstractions. Do not reach for the easy change
when the right change is within reach. Effort spent now on quality means
far less maintenance burden later.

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
exp(m·(1−comp)). The survey dimensions and their anchors are described in the drag model above. To raise
comprehensibility, target the dimensions dragging a module's score
down: split dumping-ground files by concern (cohesion), break up
mega-functions (sizing), and relocate inline tests out of the
production file (test_hygiene), alongside naming, control-flow,
data-flow, and abstraction improvements. The effect is
multiplicative with footprint, so improving comprehensibility on
a high-footprint module yields more drag reduction than on a
low-footprint one.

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

## Feature diff

The diff below shows code that was recently changed. Use it to
understand what was modified and focus your refactoring on the
new or modified code.  When no diff is provided (empty section
below), refactor the target broadly.

<feature_diff>
{diff}
</feature_diff>

## Your job

Write a high-level refactoring strategy — not a step-by-step
implementation guide. The implementation agent will figure out
concrete edits; your job is to set direction.

- Identify 2–4 specific drag drivers in the baseline report
  (high-footprint modules, low-comprehensibility modules, heavy
  cross-module coupling, etc.).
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
- **Scope is not limited.** If the right fix restructures module
  boundaries across several files, that is fine. Just make sure
  it is completable in a single pass.

Write the plan to `{plan}`. Do NOT edit source files.

## Additional guidance
{instructions}


# @use implement-and-qa

```config
# ── implement & QA: apply the plan, verify, review, and address feedback ─
options.verify_cmds[]: make -j8 check
options.verify_cmds[]: make -j8 test
options.diff_base: artifact://drag/drag_base_sha.txt
options.artifact_ns: drag/
```

# @exec after

```config
# ── measure: re-run gremlins-drag after the refactoring ─────────────
inputs.target: content("artifact://drag/target.txt")
outputs.after_report: artifact://after-report.json
outputs.drag_after: artifact://drag_after.txt
```

```run
gremlins-drag "{target}" > {after_report}
```

```run
DRAG=$(jq ".drag" {after_report})
printf "%s" "$DRAG" > {drag_after}
echo "after drag sum = $DRAG"
```

# @exec commit-message

```config
# ── commit message ────────────────────────────────────────────────────
inputs.baseline_report: artifact://baseline/report.json
inputs.drag_best_val: content("artifact://drag_best.txt")
inputs.drag_after_val: content("artifact://drag_after.txt")
inputs.target: content("artifact://drag/target.txt")
outputs.commit_message: artifact://commit_message.txt
```

```run
BASE_SUM=$(jq ".drag" < {baseline_report})
BEFORE="{drag_best_val}"
AFTER="{drag_after_val}"
TARGET="{target}"
{
  echo "drag-optimizer: reduce drag for $TARGET"
  echo ""
  echo "Baseline drag sum: $BASE_SUM"
  echo "Drag before: $BEFORE"
  echo "Drag after:  $AFTER"
  echo "Target: $TARGET"
} > {commit_message}
```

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
