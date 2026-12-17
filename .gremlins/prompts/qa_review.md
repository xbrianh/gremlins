# Review a commit range

Review the changes in the diff provided below.

These commits make up the change under QA. Review the diff below and only the diff below. Do not read any source files, do not look at anything outside the diff. If you cannot reach a conclusion from the diff alone, say so explicitly and explain why.

**Do not run any tests, checks, linters, or build commands.** This is a code review only.

The diff:

<diff>
{diff}
</diff>

## Output the review

Write findings as markdown to `{filepath}` using this structure:

**For each finding**, write a block:

```
### `path/to/file.py`, line <N>
**Category**: Correctness | Security | Performance | Readability
**Issue**: One sentence describing exactly what is wrong.
**Fix**: One sentence describing what to change.
```

- `line` is the line number in the **new version** of the file (the `+` side of the diff)
- Every finding must cite a specific file and line — no file-level or vague findings
- If there are no issues worth noting, say so explicitly with an empty findings list

Another reviewer judges the tests, so don't report on them. If you doubt the code is correct, describe the input and the wrong result you expect. Don't ask for a test to settle the doubt.

End with a 2–4 sentence overall summary.

## Finish in one write

Do all of your analysis and checking **before** you write the file. Then write `{filepath}` **once**. Once it is written, the review is finished; stop.

- Do not write the file and then re-check the diff. Rereading after writing does not give you new information, because you can only see the diff.
- Do not rewrite the file to rephrase, reorder, or re-check findings. Rewrite it only if you notice a finding that is clearly wrong, and then stop.

**Reminder: review the diff above. Do not read source files, do not run tools, do not look at anything outside the <diff> block.**