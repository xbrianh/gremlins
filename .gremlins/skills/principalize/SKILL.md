---
name: principalize
description: Review code from scratch, as it stands rather than as a diff, against this project's design principles and conventions, and report bugs, broken principles, code that keeps the letter of a rule but not its spirit, unneeded tests and double coverage as a structured report. Use when the user runs /principalize or asks for a de novo review of a branch, module or the whole codebase.
argument-hint: "[paths…] [--base <branch>] [--name <run>] [--coverage <dir>]"
---

# principalize

Review code as it is, not as it changed. Split the scope into units one reviewer can read whole, have two models review each unit independently against the project's rules, look across units for what no single reviewer can see, merge and verify the findings, and write a structured report. **Don't edit code.** The only exception is a temporary test to confirm a bug in step 5, which you delete.

## 1. Scope

Run from the checkout to review. The arguments are paths, files or directories, and three options:

- `--base <branch>`: the branch whose merge base sets the default scope (default `main`)
- `--name <run>`: names this run, so several runs on one commit, such as slices of a large review, keep separate directories
- `--coverage <dir>`: a detest output directory to use instead of running detest (step 2), so several runs can share one coverage pass

 Without paths, the scope is every module with a file the current branch changed against its merge base with `--base` (default `main`). Only file names are compared, so every module in scope is still reviewed in full. A module is a source file, its tests (`x_tests.rs`, `x/tests.rs`, `x/tests/`) and the `AGENTS.md` beside it.

```sh
R=target/principalize/$(git rev-parse --short HEAD)[/<run>]
python3 .claude/skills/principalize/scripts/units.py [paths…] [--base main] --out $R
```

If `$R/units.json` already exists, this is a stopped run: don't run `units.py` again, and go to "Resuming" below. Otherwise this writes `$R/units.json` and prints the units. Write `$R/meta.json` with `{"ref": "<branch> at <sha>", "scope": "<paths or 'modules changed against <base>'>", "units": <count>}`. Show the user the unit list and the total size before going on. If there are more than 20 units, ask whether to narrow the scope.

## 2. Coverage evidence

Tests are judged with coverage evidence from `/detest`. With `--coverage <dir>`, that directory is the evidence: skip the rest of this step. Otherwise, as soon as the units are known, start one coverage pass in the background covering every cargo package with Rust files in scope. One run, because every detest run for a revision writes to the same directory:

```sh
python3 .claude/skills/detest/scripts/detest.py -p <package> [-p <package> …] [--filter <regex>]
```

Narrow `--filter` to the scope's modules when the scope is a small part of a large package. It prints a `report.md` path. Its directory is the coverage evidence: `report.json` holds the overlap analysis (same-file clusters, containment in tests elsewhere, the cost ranking with each test's nearest neighbour) and the static scans, and `coverage-*.json` beside it holds each test's covered production lines. Hand that directory to the reviewers of units with tests. Don't wait for coverage before starting units without tests, and don't hold up the whole review for it. If the pass fails, say so in the report and judge tests by reading.

## 3. Review each unit, twice

Each unit gets two reviewers that work independently: one `general-purpose` subagent with `model: opus` and one with `model: sonnet`. A review from one model is not a result. Before launching any review, start one subagent on each model with the prompt "Reply with the word ready." If either fails, stop and tell the user which model can't run; review nothing.

Run at most four subagents at a time. Each prompt is the full text of `reviewer.md` in this skill's directory, followed by:

- the unit's file list from `units.json`
- the findings file to write: `$R/reviews/<unit id>.<model>.json`, where `<model>` is `opus` or `sonnet`
- the coverage directory, if the unit has tests and the pass has finished

Never show one reviewer the other's findings; their agreement is only evidence if they reach it separately. Check each findings file when its subagent finishes:

```sh
python3 .claude/skills/principalize/scripts/report.py check $R/reviews/<unit id>.<model>.json
```

The script exits with the index of the first finding that breaks the schema. Send that reviewer back to fix it; don't edit their findings yourself. A reviewer that fails or writes nothing gets one rerun. If that fails too, the unit is unreviewed: leave both of its reviews out of the merge, and name the unit in the final message.

## 4. Look across units

Some defects only show across units. Do this pass yourself while the units run, and write `$R/reviews/cross.json` in the same format.

- **Seams.** For each seam named in the `AGENTS.md` files (`StateStore`, `Conversation`, `GremlinDefinition`, `Backend` and `ToolHandler`, `DaemonSession`, the message bus, the layers in `executor/`), run `.gremlins/bin/dependency_graph show <name>` from the repository root. Read every edge into the seam's internals from outside it.
- **Ownership.** Find state or policy with more than one owner: the same decision made in two modules, two types that describe one thing, a field copied so two layers can each decide.
- **Duplicated mechanisms.** Two parsers, two caches, two retry loops or two ways to name the same thing.
- **Docs against code.** Each `AGENTS.md`, `DESIGN.md` and `README.md` section in scope must describe the code as it is today. Report claims the code contradicts, and narrative about earlier designs.
- **Double coverage across files.** From the coverage reports, read every cross-file containment between tests in scope and decide whether the promises match.

## 5. Merge and verify

For each unit, merge the two reviewers' lists into `$R/findings/<unit id>.json`, and copy the cross-unit findings into `$R/findings/cross.json`. Every merged finding has a `found_by` list: `opus`, `sonnet` or both, and `cross` for the cross-unit pass.

- Two findings are the same defect when they point at the same wrong behaviour or the same broken rule at the same place, even if worded differently. Keep the better description and list both models in `found_by`.
- Don't raise or lower a finding's severity because one model or both found it. Agreement changes how much checking it needs, not how serious it is.

Before the report goes to the user, check these findings yourself:

- every finding only one model made, whatever its severity
- every `high` finding and every `bug`, even when both models made it
- every finding from the cross-unit pass

For each:

- Read the cited lines and the path between them. Drop a finding the code doesn't support. Correct a finding that is real but described wrongly.
- A `bug` stays `confirmed` only if you can name the inputs and state that produce the wrong outcome. When a temporary test would settle it cheaply, write one, run it with `cargo nextest run -p <pkg> -E 'test(=<name>)'`, record the outcome in the finding's `issue`, and delete the test. `git status` must show the tree as you found it.
- A `double-cover` finding stays only if you can say which caller-visible promise both tests state and where the surviving test checks it.
- Merge findings from different units that describe one defect. Keep the one at the line that is wrong, and join their `found_by` lists.

Write your corrections into `$R/findings/`, never into `$R/reviews/`, which keep what each model said. Then render the report:

```sh
python3 .claude/skills/principalize/scripts/report.py render $R
```

## Resuming

A run can stop anywhere, for instance when a model runs out of credits. Its directory records how far it got; resume from there with the same arguments:

1. Keep `$R/units.json`. Unit IDs must stay the same.
2. Run `report.py check` on each file in `$R/reviews/`. Delete any that fail: a review interrupted while writing.
3. Launch only the reviews still missing, after checking both models can run (step 3).
4. Do the cross-unit pass if `$R/reviews/cross.json` is missing.
5. Merge and verify every unit with both reviews but no `$R/findings/<unit>.json`, then render the report.

## 6. Report

`$R/report.md` groups findings by category (bugs first), then by severity, and gives each an ID (`P001`…). Each finding says whether both models, one, or the cross-unit pass found it, and a table counts that per category. `$R/findings.json` holds the same findings for tools. Tell the user:

- the report path
- the counts by category and severity, and how many findings each model made alone
- how many findings you dropped in verification, by which model made them
- the `high` findings, one line each, with their IDs
- any unit left unreviewed and any coverage pass that failed

Let the user overrule findings. Don't start fixing anything unless asked.
