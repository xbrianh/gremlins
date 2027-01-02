---
description: Implements a plan and has a judge check the result, retrying until the judge approves it.
options.artifact_ns: string = ""
options.diff_base: string = artifact://base_sha
---

Implements `plan.md` under `options.artifact_ns`. `options.diff_base` names the
artifact holding the commit the work starts from; the judge reads everything
changed since then. Each call in a pipeline needs its own namespace, because
the attempts and the approval are recorded under it.

# @sequence judged-implementation

```config
max-iterations: 11
skip-if-exists: artifact://{{options.artifact_ns}}{loop_iter}/implementation-approved
```

## @use implement

```config
options.artifact_ns: {{options.artifact_ns}}
prompt-files[]: style_guide.md
prompt-files[]: dev-env-howto.md
```

Implement every required item in the plan below.

A dedicated verify stage runs `make check && make test` after this stage
finishes. Do **not** run `make test` or `make check` yourself, or their
workspace-wide equivalents. Use targeted tests or `cargo check` for the code
you changed.

<plan>
{plan}
</plan>

Before calling `Done`, check each requirement against the code and tests.
If anything is missing, implement it rather than ending with a progress summary.

## @agent judge

```config
# Leave model unset so model-by-stage can select a dedicated judge.
inputs.plan: content("artifact://{{options.artifact_ns}}plan.md")
inputs.previous_verdict: content("artifact://{{options.artifact_ns}}{loop_iter - 1}/implementation-verdict.md")?
inputs.diff_base: content("{{options.diff_base}}")
outputs.verdict: artifact://{{options.artifact_ns}}{loop_iter}/implementation-verdict.md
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

For the second question, list the changed files since the base commit `{diff_base}`, committed and uncommitted, with `git diff --stat {diff_base}` and `git status` for untracked files. Then read `git diff {diff_base} -- <path>` for each file you need to decide whether its changes are planned. Ignore anything at or before `{diff_base}`. List each user-visible behavior, command, option, public API, key binding, config setting, file or document it adds or changes. Each one must be named or clearly required by the plan. Code that only serves a planned item counts as planned: helpers, refactors the plan asked for, tests of planned behavior, and docs the plan asked to update. These count as unrequested:

- A feature, command, option, key binding or setting the plan does not mention.
- A change to existing behavior the plan does not ask for, or one its limits say to keep.
- A fallback, compatibility path or extra mode the plan does not call for.
- A new file the plan does not ask for, such as a report, audit or notes file.
- Tests or test helpers for behavior the plan does not change, or rewrites of existing tests it does not require.

Default to `COMPLETE`. Use `RETRY` when a substantial deliverable explicitly called for by the plan is clearly absent, or when the change contains unrequested work as defined above. If in doubt whether a planned deliverable is present, choose `COMPLETE`. If in doubt whether something was requested, check whether the plan needs it to work; if it doesn't, it is unrequested. Apart from this scope check, you are checking presence, not correctness: do not assess quality, investigate or report bugs, look for missing tests, evaluate coverage, or run checks.

Write only to `{verdict}`. For approval, write exactly `COMPLETE`. Otherwise write `RETRY` on the first line. Below it, briefly name what is absent and, for each unrequested item, where it is and that it must be removed or reverted. Include no other feedback.

## @exec route-implementation-verdict

```config
inputs.verdict: artifact://{{options.artifact_ns}}{loop_iter}/implementation-verdict.md
outputs.retry_plan?: artifact://{{options.artifact_ns}}{loop_iter}/retry-plan.md
outputs.approved?: artifact://{{options.artifact_ns}}{loop_iter}/implementation-approved
```

```run
case "$(head -n 1 "{verdict}")" in COMPLETE) touch "{approved}" ;; RETRY) tail -n +2 "{verdict}" > "{retry_plan}" && grep -q "[^[:space:]]" "{retry_plan}" || { echo "RETRY requires a nonempty gap-closing plan" >&2; exit 1; } ;; *) echo "Invalid implementation verdict; expected COMPLETE or RETRY" >&2; exit 1 ;; esac
```
