# Review a commit range

Review the changes in the diff provided below.

The full diff is already in this prompt, so don't print it again with `git diff` or `git show`; to see a file in its final state, read the file.

These commits make up the change under QA. Start from the diff, then read the code around it. The working directory is a checkout with the change applied. When you suspect a defect, read what you need to confirm it or rule it out: the callers of changed code, the state it touches, and the code that runs before and after it. Don't leave a doubt open that reading the code would settle.

Report only defects that this change causes, or that it set out to fix and didn't. Leave out older problems you notice along the way.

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
**Evidence**: The code that shows it, as `path:line`, including any you read outside the diff.
**Fix**: One sentence describing what to change.
```

- `line` is the line number in the **new version** of the file. Cite the changed line that causes the defect, even when the wrong result appears elsewhere
- Every finding must cite a specific file and line — no file-level or vague findings
- If there are no issues worth noting, say so explicitly with an empty findings list

Another reviewer judges the tests, so don't report on them. If you doubt the code is correct, describe the input and the wrong result you expect. Don't ask for a test to settle the doubt.

End with a 2–4 sentence overall summary.

## Finish in one write

Do all of your analysis and checking **before** you write the file. Then write `{filepath}` **once**. Once it is written, the review is finished; stop.

- Do not write the file and then go back to the diff or the code.
- Do not rewrite the file to rephrase, reorder, or re-check findings. Rewrite it only if you notice a finding that is clearly wrong, and then stop.