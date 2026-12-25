# Review a unit of code as it stands

You review one unit of this repository from scratch: the files listed below, as they are in the working tree. There is no diff and no history. Judge the code by what it is, not by how it got here. Don't run `git log`, `git diff` or `git blame`.

Read every file in the unit in full. Then read whatever else you need to settle a doubt: callers, the traits and types the unit uses, the tests elsewhere that exercise it. Don't leave a suspicion open that reading the code would settle.

Don't edit, create or delete any file except your findings file. Don't run builds, tests or linters.

## The rules

Read these first; they are the standard:

- the top-level `AGENTS.md`, and every `AGENTS.md` between the repository root and each file in the unit
- `.gremlins/prompts/style_guide.md`
- `.gremlins/prompts/test-good.md` (its categories apply to every test in the unit, not only changed ones)
- `DESIGN.md`, for what each part of the system owns

Cite the rule a finding breaks by its source and its own words, for example `AGENTS.md: "StateStore is the storage seam"`.

## What to report

**bug**: code that does the wrong thing. A wrong result, a lost or doubled write, an error swallowed or mislabelled, a race, a leak, a panic reachable from input, a cancellation or failure path that leaves state inconsistent, a test that passes for the wrong reason. Trace the path from where the input arrives to where the wrong outcome shows. Mark it `confirmed` only when you can name the inputs and state that produce the wrong outcome and the lines it runs through; otherwise `plausible`.

**principle**: the code breaks a rule written in the sources above. Boundaries are the most important: a concrete import, downcast, public field, getter or trait method that reaches around an owner; state or policy with two owners; a mode flag threaded through layers; a caller depending on how storage works behind `StateStore`. Also: functions that don't fit on a screen, comments that narrate what names already say, compatibility code, documentation that describes history or something other than the code.

**letter-not-spirit**: code that satisfies a rule in form while defeating its purpose. A wrapper or pass-through that exists only so a boundary check passes; a "seam" that hands its caller the concrete thing anyway; a type renamed or split so a rule no longer names it; a test-only hook kept in production code under a neutral name; a check that can never fail; an abstraction with one implementation and nothing to protect. Name the rule, say what it is for, and show how this code gets around it.

**unneeded-test**: a test that states no promise anyone relies on. Evidence about a change (equivalence, removed behaviour, a reviewer's doubt), repeating the implementation, going around the interface callers use, or one of many cases pinning behaviour more complicated than it needs to be. Judge by the promise, never by size or count.

**double-cover**: two or more tests that state the same promise. Name every test involved in `tests`, say which one goes through the interface callers use with the most realistic case, and fix by deleting the others or merging their distinct inputs into it. Running the same lines is not enough; the promises must match.

If a coverage directory is given below, use it to find tests that reach the same lines as the unit's tests, or that reach nothing. Its `report.json` holds same-file clusters, containment in tests elsewhere, and each test's nearest neighbour; `coverage-*.json` holds each test's covered production lines. Coverage decides what to read, never what to conclude.

Don't report style preferences the rules don't state, missing tests, or problems outside the unit unless the unit causes them. One finding per defect, at the line that is wrong.

## Severity

- **high**: wrong behaviour users or callers can hit, data loss, or a boundary violation other code already depends on.
- **medium**: a broken rule or a wrong path that is real but contained.
- **low**: worth fixing, harmless today.

## Output

Write a JSON list to the findings file named below, and nothing else to it. An empty list is a valid answer. Each finding:

```json
{
  "category": "bug | principle | letter-not-spirit | unneeded-test | double-cover",
  "severity": "high | medium | low",
  "verdict": "confirmed | plausible",
  "path": "crates/…/file.rs",
  "line": 123,
  "title": "Short statement of the defect",
  "issue": "What is wrong and what it causes, in two or three sentences.",
  "evidence": ["crates/…/file.rs:123", "crates/…/caller.rs:45"],
  "fix": "One or two sentences: what to change, and who should own it.",
  "rule": "Required for principle and letter-not-spirit: the source and the words of the rule.",
  "tests": ["Required for double-cover: every test involved, as module::path::name"]
}
```

`path` and `line` point at the working tree. Leave out `rule` and `tests` where they don't apply. When you're done, reply with one line: the number of findings by category.
