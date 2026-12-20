---
name: rollout
description: Roll out a large plan or design doc by splitting it into single-gremlin plans and running them with a given gremlin definition, a wave at a time, revising the design after each wave lands, until the design is complete.
argument-hint: <gremlin-def> <plan-or-design.md> [branch]
---

# Roll out a design

Arguments: `$ARGUMENTS`. The first is the gremlin definition that implements
each plan, by name (resolved under the project's `.gremlins/`) or path. The
second is the plan or design document. The third, if given, is the branch to
land on.

This needs `gremlins` installed. Work from the project's repository root.

## Set up

1. Read the definition's front matter. It must take a `plan` argument and have a
   `@land` block, since you launch it with `--plan` and land it with
   `gremlins land`. If it doesn't, stop and tell the user.
2. Read the document and the project's agent instructions (AGENTS.md, CLAUDE.md)
   for the code it touches. The document is the design for this rollout. If it
   has no step breakdown, add one with a status line, so a later session can
   pick up where this left off.
3. Find the plans directory: the folder that holds the design, or that folder's
   parent when it holds only designs (for example `designs/`). Plans that have
   landed go in its `completed/` folder. If the plans directory is not in a git
   repository, copy the design once into a `backups/` folder in the plans
   directory before the first change to it. Create the folder if needed. Never
   put backups in the project or in a temporary folder.
4. Choose the branch:
   - If a branch was given and exists, check it out. If not, create it from the
     default branch.
   - If none was given and the current branch is not the default branch, use it.
   - If none was given and you are on the default branch, create a branch named
     after the design.
   `gremlins land` lands on whatever branch is checked out, so check before each
   landing.
5. Check `gremlins ls` for gremlins already running. Leave them and the daemon
   alone.

## Split the work into waves

A step is one outcome one gremlin can implement and check in one run. A wave is
a set of steps that can run at the same time:

- No step in a wave depends on another step in it.
- Steps in a wave change different files. Two gremlins editing the same file
  will conflict when the second one lands.
- One step per wave is fine. Don't split a step just to fill a wave.

Each step deletes what it replaces. Don't plan a step that leaves old and new
code side by side for a later step to clean up.

Record the steps and waves in the design.

## Each wave

1. **Re-read the code** the wave touches. Earlier waves changed it, and the
   design may be stale.
2. **Write one plan per step** with the `/gremplan` skill. Load it before the
   first plan and follow its write mode for each one, including the check of
   your own draft. Put the plans in the plans directory, named
   `<design>-<n>-<slug>.md`. Each plan stands alone: no links to the design,
   other plans or this conversation. If an earlier session left a plan for the
   step, run `/gremplan` in check mode against the current code and fix what it
   finds before launching it.
3. **Launch** each one from the repository root as its own background command:
   `gremlins launch --wait <gremlin-def> --plan <plan path>`. It prints the
   gremlin's ID at once and exits when the run first finishes, so you are
   notified per gremlin. Every gremlin in a wave starts from the same commit,
   so launch them all before the first one can land. After launching the wave
   and finishing any work that doesn't depend on it, end the turn with a
   one-line status. You are told when each background command exits. Do not hold
   the turn open with `sleep`, a loop, or a wait on the process.
4. **Read the exit code:** `0` done, `1` failed, `3` bailed, `4` stopped,
   `5` launch failed or outcome unknown, `2` bad arguments. For `5`, check
   `gremlins info <id>` before rescuing. `resume` has no `--wait`: after a
   resume, wait with a background command that loops until
   `gremlins info <id>` no longer shows status `running`. End the turn after
   starting that background command too. Don't poll in between.
5. **Rescue** any that didn't finish `done`:
   - Read `gremlins log <id>` and the bail fields to find out why.
   - If it hit a transient failure, `gremlins resume <id>`.
   - If one stage went wrong, `gremlins resume <id> --stage <stage>`.
   - If the plan was wrong or too big, fix the plan to the `/gremplan`
     standard, `gremlins rm <id>`, and relaunch. Split the step if it doesn't fit one run.
   - Don't fix a gremlin's worktree by hand.
6. **Review** each finished diff. `gremlins info <id>` gives its workdir; diff
   it against the commit the gremlin started from. Check that it:
   - does what the plan asked and nothing more
   - deletes what it replaces: no legacy paths, fallbacks or compatibility code
   - adds no tests for deleted or old behavior and no test per error
   - adds no numeric limits as a fix for quality problems
   If it falls short, rescue it as in step 5.
7. **Land** each gremlin one at a time with `gremlins land <id>`, then check
   that its commit is on the branch. On a merge conflict, resolve it by hand,
   keeping both changes' intent, and commit. Once the landed commit is confirmed
   on the branch, run `gremlins rm <id>`.
8. **Check** with the project's format, lint and test commands when the wave
   landed more than one gremlin or you resolved a conflict, because that code
   was never tested together. A single clean landing was already checked by its
   gremlin, if the definition runs checks.
9. **Record** it: move the landed plans to `completed/`. In the design, mark the
   steps landed with their commits, fix the links to their plans, and revise
   the remaining steps with anything the wave taught you.

Then start the next wave.

## Finish

When every step has landed:

1. If the project has a definition that reviews an existing range of commits
   (such as `qa`), launch it over the whole range. Read its front matter for its
   arguments. Tell it what the range does, where bugs are most likely, which
   behavior changes are decided and not findings, and the rules for fixes: real
   defects only, smallest change, no refactoring, options, compatibility code or
   extra tests, and that finding nothing is a good result. Review its fixes the
   same way, then land them. If there is no such definition, skip this.
2. Mark the design complete, with every commit.
3. Report to the user: what landed, behavior changes, anything not tested.
   Don't push or open a pull request unless asked. Don't start any follow-on
   design.
