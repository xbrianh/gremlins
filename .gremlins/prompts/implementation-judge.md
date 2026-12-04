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
