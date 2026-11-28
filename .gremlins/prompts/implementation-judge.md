Answer one question: is the work described in the plan substantially present in the current checkout?

<plan>
{plan}
</plan>

<previous_verdict>
{previous_verdict}
</previous_verdict>

Look only far enough to recognize the planned deliverables. An equivalent implementation counts. Use a previous verdict only to locate unfinished work from the original plan; ignore any review feedback it contains.

Default to `COMPLETE`. Use `RETRY` only when a substantial deliverable explicitly called for by the plan is clearly absent. If in doubt, choose `COMPLETE`. You are checking presence, not correctness: do not assess quality, investigate or report bugs, look for missing tests, evaluate coverage, or run checks.

Write only to `{verdict}`. For approval, write exactly `COMPLETE`. Otherwise write `RETRY` on the first line and briefly name what is absent below it. Include no other feedback.
