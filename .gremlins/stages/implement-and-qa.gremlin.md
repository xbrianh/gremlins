---
options.verify_cmds[]: string
options.artifact_ns: string = ""
options.diff_base: string = artifact://base_sha
---

Input contract: reads the plan written by an upstream plan stage.
`options.artifact_ns` prefixes plan and QA artifact names so looping callers
(e.g. drag-optimizer) can keep each iteration's plan and review outputs
distinct. Internal outputs (`diff.txt`, `review-one.md`, `review-two.md`,
`test-good-review.md`, `complexity-review.md`, `findings.md`,
`address/decisions.md`) are emitted under the namespaced artifact names consumed
by downstream stages.

# @use judged-implementation

```config
options.artifact_ns: {{options.artifact_ns}}
options.diff_base: {{options.diff_base}}
```

# @use check-and-fix

```config
options.artifact_ns: {{options.artifact_ns}}
options.cmds[]: {{options.verify_cmds}}
```

# @exec compute-diff

```config
inputs.diff_base: content("{{options.diff_base}}")
outputs.diff: artifact://{{options.artifact_ns}}diff.txt
```

```run
git diff {diff_base}...HEAD > {diff}
```

# @parallel reviews

```fork
git worktree add --detach "$GREMLIN_FORK_WORKDIR" HEAD
```

## @agent review-one

```config
inputs.plan: content("artifact://{{options.artifact_ns}}plan.md")
inputs.diff: content("artifact://{{options.artifact_ns}}diff.txt")
outputs.filepath: artifact://{{options.artifact_ns}}review-one.md
prompt-files[]: style_guide.md
prompt-files[]: review.md
```

## @agent review-two

```config
inputs.plan: content("artifact://{{options.artifact_ns}}plan.md")
inputs.diff: content("artifact://{{options.artifact_ns}}diff.txt")
outputs.filepath: artifact://{{options.artifact_ns}}review-two.md
prompt-files[]: style_guide.md
prompt-files[]: review.md
```

## @agent test-good

```config
inputs.plan: content("artifact://{{options.artifact_ns}}plan.md")
inputs.diff: artifact://{{options.artifact_ns}}diff.txt
outputs.filepath: artifact://{{options.artifact_ns}}test-good-review.md
prompt-files[]: style_guide.md
prompt-files[]: test-good.md
```

The plan for this change is below. Keep a test it asks for by name, unless the
test breaks these rules; then say so and cite the plan.

<plan>
{plan}
</plan>

## @use complexity-review

```config
options.artifact_ns: {{options.artifact_ns}}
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

The report's "Dependency changes" section compares this change with its
base: new and removed dependencies, downcasts, visibility, fields and
trait methods. Start there. It reads source text, so it misses
dependencies created inside macros.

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
   If the plan has a Boundaries section, a cross-boundary dependency it
   does not permit is a finding.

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

# @exec collect-reviews

```config
inputs.review_one: artifact://{{options.artifact_ns}}review-one.md
inputs.review_two: artifact://{{options.artifact_ns}}review-two.md
inputs.test_good_review: artifact://{{options.artifact_ns}}test-good-review.md
inputs.complexity_review: artifact://{{options.artifact_ns}}complexity-review.md
outputs.findings: artifact://{{options.artifact_ns}}findings.md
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
options.artifact_ns: {{options.artifact_ns}}
options.findings: artifact://{{options.artifact_ns}}findings.md
```

# @use check-and-fix

```config
options.artifact_ns: {{options.artifact_ns}}
options.cmds[]: {{options.verify_cmds}}
```
