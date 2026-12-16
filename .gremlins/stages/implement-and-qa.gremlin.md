---
flatten-into-parent: true
required-options[]: verify_cmds
---

Input contract: reads the plan written by an upstream plan stage and,
unless `options.diff_base` is set, the run's `artifact://base_sha`.
`options.artifact_ns` (optional) is a prefix applied to the plan and QA
artifact names so looping callers (e.g. drag-optimizer) can keep each
iteration's plan and review outputs distinct. It defaults to "" for the
non-looping local/gh pipelines. Internal outputs (`diff.txt`,
`review-one.md`, `review-two.md`, `complexity-review.md`,
`address-summary.md`) are emitted under the namespaced artifact names
consumed by downstream stages.

# @sequence implement-until-approved

```config
max-iterations: 11
skip-if-exists: artifact://{loop_iter}/implementation-approved
```

── implement ────────────────────────────────────────────────────
One initial attempt plus up to five retries; only approval enters QA.

## @use implement

```config
options.artifact_ns: {{options.artifact_ns | default("")}}
prompt-files[]: style_guide.md
prompt-files[]: dev-env-howto.md
```

Implement every required item in the plan below.

Use targeted tests for quick feedback. Run `make check` and `make test` when
requested by the plan or useful for verifying your changes.

<plan>
{plan}
</plan>

Before calling `Done`, check each requirement against the code and tests.
If anything is missing, implement it rather than ending with a progress summary.

## @agent judge

```config
# Leave model unset so model-by-stage can select a dedicated judge.
inputs.plan: content("artifact://{{options.artifact_ns | default("")}}plan.md")
inputs.previous_verdict: content("artifact://{loop_iter - 1}/implementation-verdict.md")?
inputs.diff_base: content("{{options.diff_base | default("artifact://base_sha")}}")
outputs.verdict: artifact://{loop_iter}/implementation-verdict.md
```

Answer two questions about the current checkout:

1. Is the work described in the plan substantially present?
2. Does the change add behavior the plan did not ask for?

<plan>
{plan}
</plan>

<previous_verdict>
{previous_verdict}
</previous_verdict>

Look only far enough to recognize the planned deliverables. An equivalent implementation counts. Use a previous verdict only to locate unfinished work from the original plan; ignore any review feedback it contains.

For the second question, read the whole change since the base commit `{diff_base}`, committed and uncommitted: `git diff {diff_base}` (plus `git status` for untracked files). Ignore anything at or before `{diff_base}`. List each user-visible behavior, command, option, public API, key binding, config setting, file or document it adds or changes. Each one must be named or clearly required by the plan. Code that only serves a planned item counts as planned: helpers, refactors the plan asked for, tests of planned behavior, and docs the plan asked to update. These count as unrequested:

- A feature, command, option, key binding or setting the plan does not mention.
- A change to existing behavior the plan does not ask for, or one its limits say to keep.
- A fallback, compatibility path or extra mode the plan does not call for.
- A new file the plan does not ask for, such as a report, audit or notes file.
- Tests or test helpers for behavior the plan does not change, or rewrites of existing tests it does not require.

Default to `COMPLETE`. Use `RETRY` when a substantial deliverable explicitly called for by the plan is clearly absent, or when the change contains unrequested work as defined above. If in doubt whether a planned deliverable is present, choose `COMPLETE`. If in doubt whether something was requested, check whether the plan needs it to work; if it doesn't, it is unrequested. Apart from this scope check, you are checking presence, not correctness: do not assess quality, investigate or report bugs, look for missing tests, evaluate coverage, or run checks.

Write only to `{verdict}`. For approval, write exactly `COMPLETE`. Otherwise write `RETRY` on the first line. Below it, briefly name what is absent and, for each unrequested item, where it is and that it must be removed or reverted. Include no other feedback.

## @exec route-implementation-verdict

```config
inputs.verdict: artifact://{loop_iter}/implementation-verdict.md
outputs.retry_plan?: artifact://{loop_iter}/retry-plan.md
outputs.approved?: artifact://{loop_iter}/implementation-approved
```

```run
case "$(head -n 1 "{verdict}")" in COMPLETE) touch "{approved}" ;; RETRY) tail -n +2 "{verdict}" > "{retry_plan}" && grep -q "[^[:space:]]" "{retry_plan}" || { echo "RETRY requires a nonempty gap-closing plan" >&2; exit 1; } ;; *) echo "Invalid implementation verdict; expected COMPLETE or RETRY" >&2; exit 1 ;; esac
```

# @use verify-implementation

```config
# ── verify implementation ────────────────────────────────────────
definition: check-and-fix
options.cmds[]: {{options.verify_cmds}}
```

# @exec compute-diff

```config
# ── compute diff ─────────────────────────────────────────────────
inputs.diff_base: content("{{options.diff_base | default("artifact://base_sha")}}")
outputs.diff: artifact://{{options.artifact_ns | default("")}}diff.txt
```

```run
git diff {diff_base}...HEAD > {diff}
```

# @parallel reviews

── parallel reviews ─────────────────────────────────────────────

```fork
git worktree add --detach "$GREMLIN_FORK_WORKDIR" HEAD
```

## @agent review-one

```config
inputs.plan: content("artifact://{{options.artifact_ns | default("")}}plan.md")
inputs.diff: content("artifact://{{options.artifact_ns | default("")}}diff.txt")
outputs.filepath: artifact://{{options.artifact_ns | default("")}}review-one.md
prompt-files[]: review.md
```

## @agent review-two

```config
inputs.plan: content("artifact://{{options.artifact_ns | default("")}}plan.md")
inputs.diff: content("artifact://{{options.artifact_ns | default("")}}diff.txt")
outputs.filepath: artifact://{{options.artifact_ns | default("")}}review-two.md
prompt-files[]: review.md
```

## @use complexity-review

```config
options.artifact_ns: {{options.artifact_ns | default("")}}
```

# Structural complexity review

Review the architecture and module structure of the changes below. You are
reviewing **architecture**, not line-level correctness. The semantic
reviewers already handle bugs, logic errors, naming, and style — your job
is to identify structural problems that span files or modules.

## Evidence sources

Three sources are available:

1. **The plan** — what was intended.
2. **The diff** — what actually changed.
3. **The structural report** — the `cargo-modules` analysis: changed
   modules, module trees, and module-level dependency adjacency (edges
   collapsed to `module -> dep1, dep2, …`).

The report is your primary evidence. You may **read source files** to
confirm a suspected coupling leak or hotspot — the report tells you
*which* modules to look at, but reading confirms *why*. Do not read
files that are irrelevant to the changed modules.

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

1. **Cross-layer / bidirectional coupling**. A lower-layer module
   importing from a higher-layer one (e.g. a data layer importing from
   UI), or two modules importing from each other across a well-defined
   layer boundary. Use the dependency adjacency list to spot these.

2. **Fan-in / fan-out hotspots**. A module that is imported by 10+
   other modules (fan-in), or a module that imports 10+ others (fan-out).
   High fan-out often means a god module; high fan-in is fine if the
   module is a genuine utility or types crate but worth a second look.

3. **God modules**. A single module containing many public items across
   unrelated concerns. The module tree shows the hierarchy and visibility
   of every module but not item counts; confirm by reading only if the
   diff suggests unusually broad changes to a single module.

4. **Public API bloat**. Types or functions marked `pub` that are never
   used outside their own crate. The diff alone can suggest this; the
   dependency report is module-level and intra-crate only — confirm
   cross-crate callers by reading or grepping the changed sources.

## Output format

Write findings to `{filepath}` using exactly this per-finding schema
(same as the semantic reviewers, so the addressing stage can treat all
findings uniformly):

```
### `path/to/file.rs`, line <N>
**Category**: Architecture | Coupling | Layering | Fan-in/out | Public API | Module boundaries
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
No cross-layer coupling, hotspots, god modules, or API bloat detected.
```

End with a 2–4 sentence overall summary of the architecture impact of
this change.

## Reference blocks

<plan>
{plan}
</plan>

<diff>
{diff}
</diff>

<report>
{report}
</report>

**Write findings to `{filepath}`. Do not run build, test, lint, format,
or cargo-modules commands. Reading relevant source files is allowed.**

# @agent address

```config
# ── address review feedback ──────────────────────────────────────
inputs.plan: content("artifact://{{options.artifact_ns | default("")}}plan.md")
inputs.diff: content("artifact://{{options.artifact_ns | default("")}}diff.txt")
inputs.review_one: content("artifact://{{options.artifact_ns | default("")}}review-one.md")
inputs.review_two: content("artifact://{{options.artifact_ns | default("")}}review-two.md")
inputs.complexity_review: content("artifact://{{options.artifact_ns | default("")}}complexity-review.md")
outputs.address_summary: artifact://{{options.artifact_ns | default("")}}address-summary.md
prompt-files[]: style_guide.md
prompt-files[]: dev-env-howto.md
```

Address the following issues raised by the reviewers.

A dedicated verify stage runs `make check && make test` after this stage
finishes. Do **not** run `make test` or `make check` yourself — the verify
stage handles both. A targeted `cargo test -p gremlins --lib -- <specific_test>`
or `cargo check` is fine for the code you changed.

## Plan

The original implementation plan for reference:

<plan>
{plan}
</plan>

The diff under review:

<diff>
{diff}
</diff>

## Code review one

<review>
{review_one}
</review>

## Code review two

<review>
{review_two}
</review>

## Structural complexity review

<review>
{complexity_review}
</review>

## Summary

After addressing the findings, write a concise summary of every fix made to `{address_summary}`. Include the file, line, issue category, and what was changed for each fix.

# @use verify-address-fixes

```config
# ── verify address fixes ─────────────────────────────────────────
definition: check-and-fix
options.cmds[]: {{options.verify_cmds}}
```

