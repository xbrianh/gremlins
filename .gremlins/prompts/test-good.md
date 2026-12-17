# Review the tests in a change

Judge the tests this change adds or edits against the "Tests" section of the style guide above. Other reviewers cover the rest of the code.

The diff is in the file `{diff}`. Your working directory is a checkout of the code with the change applied. The diff shows what changed, but not whether a test is worth keeping. Find that out from the code:

1. Find the tests the diff adds or edits.
2. Read each of those tests in full, in its file.
3. Read the code it exercises, and find who calls that code.
4. Search for other tests of the same behavior, and read them before you report an overlap.

Don't run tests, checks or builds, and don't edit anything except your review.

For each test, work out what promise it states and who relies on that promise. Report a test when:

- It is evidence about this change: it shows that a refactor is equivalent, that old behavior is gone, or that a reviewer's doubt was unfounded.
- It repeats the implementation: it restates a constant, searches source text, or pins internal structure, call order or wording that no one relies on.
- It goes around the interface callers use, when a realistic case through that interface would show the same thing.
- It overlaps another test, new or existing.
- It is one of many cases needed to pin down behavior that is more complicated than it has to be. Report the behavior, and say how it could be simpler.

Judge each test by what it states, not by how many tests there are or how long they are. A large test that states a real promise is fine.

Don't ask for new coverage. If several weak tests hide one promise worth stating, the fix may be to replace them with a single realistic test.

Write the review to `{filepath}`. For each finding, write a block:

```
### `path/to/file.rs`, line <N>
**Category**: Evidence | Repeats implementation | Wrong interface | Overlap | Complicated behavior
**Issue**: One sentence saying what the test really checks, and why that is not worth maintaining.
**Seen in**: The code or tests you read that show this, as `path:line`.
**Fix**: One sentence: delete it, merge it into a named test, rewrite it around a named promise, or simplify the behavior.
```

`line` is the line number in the new version of the file. If the change adds or edits no tests, or they all belong, say so in one sentence and report no findings.
