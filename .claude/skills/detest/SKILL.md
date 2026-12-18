---
name: detest
description: Find duplicated and worthless Rust tests in this workspace with per-test llvm-cov coverage and a scan for checks that something does not happen, judge them against the project's test rules with the user, and write gremlin-ready plans to plans/detest/. Use when the user runs /detest or asks to audit, dedupe or prune tests.
argument-hint: "[cargo package] [module filter]"
---

# detest

Find tests that aren't worth keeping, agree on them with the user, and write plans that the existing gremlins can carry out. **Don't edit tests or production code yourself**, apart from the temporary mutations in step 4. The work is handed off.

## The rules you judge by

Read these first. They are the standard; this skill only says how to apply them to the existing suite instead of to a diff:

- the "Tests" section of `.gremlins/prompts/style_guide.md`
- `.gremlins/prompts/test-good.md`: its categories (Evidence, Repeats implementation, Wrong interface, Overlap, Complicated behavior) and its fixes (delete it, merge it into a named test, rewrite it around a named promise, or simplify the behavior)

Judge every test by the promise it states and who relies on that promise. Never use a count, a size or a similarity score as the reason to cut a test. The numbers decide what you read first, not what you conclude. Don't ask for new coverage.

## 1. Scope

Take the scope from the arguments: a cargo package (`-p`), optionally narrowed with `--filter`, a regex on libtest names such as `'^executor::'`. Without arguments, ask the user which package to start with. Suggest a small one first: the `gremlins` crate has about 2,000 tests.

## 2. Collect

```sh
python3 .claude/skills/detest/scripts/detest.py --negatives-only -p <pkg>          # seconds: static scan only
python3 .claude/skills/detest/scripts/detest.py -p <pkg> [--filter <regex>]         # slow: adds coverage
```

Start the static scan, then run the coverage pass in the background. Each test is built with instrumentation and run alone, so a large crate takes a long time. Work on the negative checks while it runs.

Each run prints the path of `report.md`. The full data, including every test's covered lines, is in `report.json` and `coverage-*.json` beside it. Coverage is cached per commit and scope, so re-running reuses it.

What the coverage pass measures: the production lines each test reaches, including lines run by binaries the test spawns. Production lines are everything outside test files, `#[cfg(test)]` items and `#[test]` functions. Tests in files that call `env_clear()` run one at a time, so that the coverage of their child processes can be credited to them.

## 3. Read the report

Work through `report.md` section by section.

**Did not pass when run alone.** These tests depend on ordering or on their environment, and they are left out of the overlap analysis. Tell the user; don't judge them from coverage.

**Checks that text is absent.** Each negative `.contains(...)`-style check on a literal is put in one class:
- **absent:** the text appears nowhere in non-test Rust or the files it embeds.
  - Usually the check is evidence that something was removed, and nobody needs it: delete it.
  - First confirm the text can't be produced some other way. It might come from a dependency (tracing's ` INFO `), be built at runtime (`format!("line {i}")`), or come from a file loaded at runtime (pipeline Markdown).
- **input:** the test supplies that text itself. This is usually a real promise to keep something out, such as redaction or filtering. Keep it, but consider whether one assertion on the exact expected output would state it better than a list of absences.
- **production:** the program could produce the text. Read the check: often it pins wording that nobody relies on.

**Tests whose every assertion is negative.** Name the promise. "A missing file gives an empty result" is a promise. "The old flag is gone" is not.

**Tests that reach no production line.** These test only test code, constants or helpers: Repeats implementation, usually delete. If the test spawns a binary, first make sure it isn't a spawn whose coverage was lost.

**Clusters.** Tests whose covered lines are identical to, or contained in, another test's. Running the same lines doesn't mean stating the same promise. Read every test in the cluster and write down the promise each one states.
- **Same promise:** keep the test that goes through the interface callers use with the most realistic case. Delete the others, or merge their distinct inputs into it.
- **Many tests on the same lines with different inputs:** this is a table of cases, which points to Complicated behavior. Report the function and say how it could be simpler.
- **Different promises:** keep them. Each needs a sentence saying what it states that its neighbour doesn't.

**Partial overlap.** For each test this lists the nearest neighbour that reaches its rarest line, with the share of its weight that the neighbour also covers. Lines are weighted by how few tests reach them, so shared setup counts for little. Read from the top down. Stop when pairs keep turning out to state different promises, not at a fixed score.

## 4. When you can't tell

If you can't decide whether a test states something its neighbour doesn't, check with a mutation:
1. The file must have no uncommitted changes: check with `git diff --quiet -- <file>`.
2. Break the code the test's distinct assertion depends on.
3. Run both tests with `cargo nextest run -p <pkg> -E 'test(=<name>)'`.
4. Restore the file with `git checkout -- <file>`, and confirm it is clean.

If both tests fail, or both pass, on every mutation you try, they state the same promise. Never leave a mutation behind.

## 5. Review with the user

Present the findings grouped by promise, not by file. For each finding give:
- the tests involved
- the category
- the fix
- the evidence, as `path:line`

Let the user overrule anything. Only approved findings go into plans.

## 6. Write plans

Split the approved findings into plans of one gremlin's worth each: a coherent area that one reviewer can check, such as a module or one family of promises.

- **File name:** `plans/detest/<YYYY-MM-DD>-<package>-<slug>.md`. The `plans/` folder is gitignored; that is intended.
- **Earlier plans:** skip findings an existing plan in `plans/detest/` already covers. A plan whose named tests no longer exist has landed.

Follow the anatomy in `.gremlins/prompts/plan.md`: an H1 title, Goal, Changes, Constraints and guardrails, Verification. In detest plans:
- **Changes:** name the tests to delete or merge by module and function name, not by line number. For each merge, say which test survives and what it gains.
- **Constraints:** always include the following, addressed to the implementer and the reviewers:
  - Delete tests outright.
  - Never invert a deleted test, or add a test asserting that removed behavior is gone.
  - Don't change production behavior unless the finding is Complicated behavior and the plan says how to simplify.
- **Verification:** name every promise the deleted tests touched that is still worth stating, and the surviving test that states it.

## 7. Output

Print the paths of the plans you wrote, one per line, and nothing else. Don't launch gremlins. The user will ask if they want that.
