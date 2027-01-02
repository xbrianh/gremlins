---
description: Plans which review findings to fix, then implements that plan with a judge.
options.artifact_ns: string = ""
options.findings: string
---

`address-plan` decides what to do about each finding, so the implementer gets a
plan instead of raw reviews. Everything is written under `address/` in
`options.artifact_ns`. Implementation is skipped when no finding needs a change.

# @agent address-plan

```config
# Leave model unset so model-by-stage can select a dedicated planner.
inputs.findings: content("{{options.findings}}")
inputs.original_plan: content("artifact://{{options.artifact_ns}}plan.md")?
inputs.instructions: content("artifact://instructions.md")?
inputs.diff: artifact://{{options.artifact_ns}}diff.txt
outputs.plan: artifact://{{options.artifact_ns}}address/plan.md
outputs.decisions: artifact://{{options.artifact_ns}}address/decisions.md
outputs.no_changes?: artifact://{{options.artifact_ns}}address/no-changes
idle-timeout: 600
prompt-files[]: style_guide.md
```

# Plan the response to a review

Decide which of the review findings below to fix, and write a plan for fixing
them. Do not edit source files: another agent implements your plan.

## Decide

The change under review is in the file `{diff}`, and your working directory is a
checkout with it applied. Reviewers may not have seen all of the code, so check
each finding against it. Settle a doubt about correctness by investigating it.
Read the parts of `{diff}` that each finding concerns, not the whole file at once.

Fix a finding when it is right and fixing it is worth the code it adds. Decline
it when the reviewer misread the code, when it asks for something the change was
not meant to do, or when it asks for a test that doesn't meet the style guide.
Where findings conflict or overlap, settle on one answer.

## Write the plan

Write the plan to `{plan}`. The implementer may be a much less capable model. It
sees only your plan and the code, not the reviews, so settle every decision
yourself:

- Give each fix its own numbered step. Name the files and symbols to change,
  what is wrong now, and what the code must do afterwards.
- Work out the hard parts. If a fix needs a particular design, describe it.
- Name everything to delete. When a test goes, so do the helpers and fixtures
  that only it used.
- For each step, say how to tell that it is done.
- Include nothing about declined findings. A judge rejects any work the plan
  doesn't ask for.

If no finding needs a change, write one sentence saying so to `{plan}`, and also
write the single word `none` to `{no_changes}`. Only write `{no_changes}` in that
case.

## Record the decisions

List every finding in `{decisions}`, with its file and line, whether it will be
fixed or is declined, and the reason in a sentence.

## Reference

The instructions given when this run was launched. Follow them when you decide
what to fix. Empty if there were none.

<instructions>
{instructions}
</instructions>

The plan the change implements. Empty if there isn't one.

<original_plan>
{original_plan}
</original_plan>

The review findings:

<findings>
{findings}
</findings>

# @exec capture-address-base

```config
outputs.base: artifact://{{options.artifact_ns}}address/base_sha
```

```run
git rev-parse --verify HEAD > "{base}"
```

# @sequence address

```config
skip-if-exists: artifact://{{options.artifact_ns}}address/no-changes
```

## @use judged-implementation

```config
options.artifact_ns: {{options.artifact_ns}}address/
options.diff_base: artifact://{{options.artifact_ns}}address/base_sha
```
