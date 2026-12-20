---
name: gremplan
description: Write an implementation plan that one gremlin can carry out, or check an existing plan document, with strict attention to the traits, structs and module boundaries the work touches. Use when the user runs /gremplan or asks to write, review, check or tighten a gremlin plan.
argument-hint: "write <what to build> | check <plan.md>"
---

# gremplan

Arguments: `$ARGUMENTS`

Two modes. Pick one before doing anything else:

- **write**: produce a new plan document from the user's instructions, an issue or a design.
- **check**: judge an existing plan document against the same standard and the current code.

If the mode isn't named, the path of an existing plan on its own means check; a description of work means write. With no arguments, use what the conversation is about. If that leaves the mode or the subject unclear, ask.

Both modes use the whole standard below. Neither mode edits code or launches gremlins.

## Mode: write

1. Read the project instructions, the `AGENTS.md` nearest each module involved, and the code itself. Follow the current behavior from its entry point to its result. If this is follow-up work, find what already works and what is still missing; don't paste the old plan back in or cite it.
2. Make the boundary map described under "Honor the boundaries". Do this before choosing a design, because it decides where the change belongs.
3. If a required behavior or an ownership question is undecided, ask. Don't guess, and don't list options in the plan.
4. Check the size. If the work won't fit one gremlin, propose a smaller, independently useful outcome and ask the user to confirm it.
5. Write the plan where the user says. Otherwise use `../gremlins_plans/` if it exists, else `plans/`. Name it after the outcome. Don't overwrite an existing file without asking.
6. Run check mode on your own draft and fix what it finds.
7. Tell the user the path, the decisions you made that they didn't state, and who owns each new piece of state or policy.

## Mode: check

1. Read the whole plan, then read the code it names. Confirm that every file, symbol and claim about current behavior is true now.
2. Make the boundary map for the code the plan touches, **including code it will force the implementer to touch but doesn't mention**.
3. Look for the easiest wrong implementation: one that satisfies every step and every check while breaking a boundary, skipping a step or adding scope. Each one you find is a gap in the plan. Do this for every step; it finds more than reading for style.
4. Compare the plan with the rest of the standard.
5. Report findings, most serious first. For each, give the step, what would go wrong with file and line evidence, and the wording or decision that fixes it. Put boundary findings first when severity is equal. Separate decisions only the user can make from corrections you can make yourself. If the plan is sound, say so; don't invent findings.
6. Don't edit the plan until the user agrees. Then reread it, since it may have changed, make the agreed edits, and check that the steps, limits, tests and "Done when" still match each other.

# The standard

Write for someone who has the checkout and the plan, but not the design conversation. The plan must stand alone: other plans, design notes and conversation history are not available during the run. State what the implementer needs directly.

The implementer executes the plan; they don't extend it. Everything the plan doesn't ask for is out of scope, so name every behavior change you want. Leave local choices such as private helper names to them. **Don't leave decisions about behavior, ownership or dependencies to them.**

## Honor the boundaries

Implementing agents take the shortest path to working behavior. They import a concrete type, downcast a trait object, make a field public or pass an "is this chat?" flag down three layers, and all of it compiles and passes tests. A plan that describes only behavior permits this. So the plan decides who owns what and which dependencies are allowed.

### Make a boundary map

For each trait, struct or module the work touches, find out from the code:

- **What it owns and hides**, and which invariant that protects.
- **Who uses it now**, and whether they go through a trait, a method or a concrete type. Run `.gremlins/bin/dependency_graph show <name>` from the repository root to list the dependencies whose source or target contains that name, then search for constructors and field accesses.
- **Which way dependencies point** between the modules involved.
- **Where the information is already available.** The right home for a decision is usually the place that already has every input to it.
- **What is already leaking.** An existing downcast or concrete import is not permission to add another.

Seams to look for in this project (confirm each against the code before citing it):

| Seam | What must stay behind it |
|---|---|
| `StateStore` | Files, paths, locks. Callers never reach for `FileSystemStateStore` or build paths. Judge new operations by whether an S3-backed store could provide them. |
| `Conversation` | `StandardConversation` internals. The agent loop uses the trait. |
| `GremlinDefinition` | `ChatDefinition` and `StaticDefinition` specifics. |
| `Backend`, `ToolHandler` | Provider and tool details. |
| `daemon_client::DaemonSession` | Sockets, queues, reconnects and replay. The TUI uses only its API. |
| Message bus | The core is generic. Senders emit events where they originate, and consumers subscribe. |
| Layers in `executor/` | Each knows only what `executor/AGENTS.md` says it knows. |

### Design rules

1. **Give each piece of new state or policy one owner.** Other code asks the owner to act; it doesn't read the owner's fields and decide for it.
2. **Resolve policy at the edge and pass the result inward.** Where a value comes from (settings, environment, chat or pipeline) is settled once, by the caller that knows. Inner code receives the final value and can't tell which caller it serves. No mode flags threaded through layers, and no two fields where inner code picks one.
3. **Depend on what is already there.** Use the existing trait, method or handle. If it can't express the need, the plan says exactly how it changes and why its abstraction still holds. Don't work around it in callers.
4. **Keep carriers ignorant.** A type that only stores something for another holds an opaque handle. It doesn't interpret the contents or expose getters for them.
5. **Put shared types with the abstraction, not with one implementation**, so using one doesn't import the other.
6. **Make invalid states unrepresentable** across a boundary. Use `Option` or an enum, not a sentinel number that each reader must remember to handle.
7. **Don't widen visibility to save effort.** No new `pub` fields, getters that only expose internals, or test-only hooks in production APIs.
8. **Add abstractions only for a present need.** A new trait with one implementation and no boundary to protect is also an unnecessary edge. Composition only, never inheritance.

A new dependency edge is a concrete import, constructor call, downcast, field access or trait method that links two modules or types which weren't linked that way before. Some are necessary. Each necessary one is named in the plan with its direction and reason. Every other new edge is forbidden.

### Write it into the plan

The implementer sees only the plan, so every plan that changes code gets a **Boundaries** section holding:

- The owner of each new piece of state, policy or behavior, and what each neighbor is allowed to know about it.
- The new edges the plan permits, as `from → to: reason`, or "None".
- The specific shortcuts to refuse here, by name: the downcast, flag, field or import this implementer would be tempted by. General advice to "respect encapsulation" doesn't work.
- This text, copied exactly:

> Honor existing traits, structs and modules. Do not add a concrete import, downcast, public field, trait method or mode flag that crosses a module boundary unless this plan names it. An existing leak is not a precedent. If a step seems to need an unnamed dependency, find the owner that can do the work behind its current interface. If there is none, stop and report the conflict instead of adding the dependency. Reviewers: an unnamed cross-boundary dependency is a finding even when all tests pass.

Give every boundary decision a check in "Done when" that can be made from the diff or a search, such as "`definition/chat.rs` has no production import from `conversation::standard`". Use inspection for this, not permanent tests about source structure.

## Sections of a plan

1. **Goal.** In one sentence, say what the user or caller can do after this change that they cannot do today.
2. **Start here.** Name the few files, modules or symbols that lead to the work. For each, say one useful fact about what it does today, including working behavior to keep and what it encapsulates if the change touches that.
3. **Required changes.** Numbered steps in dependency order, one job each. Name who does it, what triggers it and what result it must produce. If two callers need the change, name both; if one is excluded, say which. When order matters, name the event to wait for. Say what happens on failure or cancellation when that affects the result. Don't prescribe line edits or invent a call graph; naming an owner or an allowed dependency is neither.
4. **Boundaries.** As above.
5. **Limits.** Nearby behavior that must stay the same, and tempting work that is out of scope: extra modes, convenience options, compatibility paths, broader test rewrites. Omit if neither applies. Leaving something out of this section doesn't put it in scope.
6. **Tests.** Which behavior needs a test, and which existing tests to delete or change.
7. **Done when.** For each required change and boundary decision, give a check: set up this case, take this action, expect this result. Refer to step numbers so a missing check is easy to spot. Include the case that catches the most likely partial fix. A green suite alone does not show that a new path was exercised.

Choose an outcome one gremlin can implement **and check** in one run. Count the different paths that must change, not the number of bullets.

## No backward compatibility

When a plan replaces something, the old version goes completely. The code afterwards reads as if it had never existed.

- Delete the old code, its tests, fixtures, messages and documentation in the same change. Name them in the plan; an implementer keeps whatever the plan doesn't mention.
- Don't ask for aliases, fallbacks, migration code, hints about the old form, or detection of old files and stored data. An old key gets the same error as any typo.
- Comments, documentation and names describe what exists now. They don't mention the earlier version or compare with it.
- If a user would lose something they rely on, such as a stored run that can no longer be resumed, tell the user before handing off the plan. Don't add a compatibility path to avoid the question.

## Keep tests few

Test what the new code does, with the fewest tests that would catch a real mistake. Prefer one test that runs a realistic case from entry point to result, and a table when the same rule has several cases. Test through the interface callers use; a test that needs private access is a sign that the boundary is wrong.

- Don't ask for tests that assert something is gone, rejected because it is old, or unchanged.
- When code is deleted, delete its tests. Don't turn them into their opposite.
- Don't ask for a test per error message or per branch. Test a rejection only when rejecting is the behavior being added, and use one table.
- When a fixture must change, convert it and keep the test's subject. Change an existing test instead of adding a similar one.
- Check deletions, documentation and one-off results by hand or with a search under "Done when".
- If a test would still pass with the new code removed, or only proves that old code is gone, cut it.

Reviewers inside the run will ask for more tests unless the plan stops them. Copy this exactly into the "Tests" section of every plan that changes code, then add what this plan needs tested:

> Add no tests for deleted or old behavior, and no test per error. Add no compatibility code, migration hints or fallbacks. Reviewers: an untested error path is not a finding, and neither is a user with old files or data. A test or code that breaks these rules is.

## Use words that tell the reader what to do

Prefer a short sentence with a named actor and verb. Use the code's own term for the same thing throughout. Keep a precise technical name and explain what it means in this change. Split a bullet when its second half could be skipped and the first half would still look finished.

Instead of "scope corrections to the execution," write: "When the viewer connects, save the ID of the execution it sees. If that execution ends before the viewer sends a correction, reject the correction. Do not send it to the next execution." A matching check is: "Connect to A, end A, start B with the same name, then send from the old connection. The viewer sees a rejection and B receives no message."

The same applies to ownership. Instead of "carry the result through the runtime limits," write: "The chat supervisor resolves the threshold and puts the final value in that turn's limits. The conversation reads only that value. Do not add a second threshold or a chat flag."

## Before handoff

- **Skip a step.** Which check would fail? If none would, add the missing check or remove the step.
- **Take the shortcut.** Implement each step in your head with the laziest import, downcast, flag or public field. Which line of the plan forbids it, and which check catches it?
- **Look for room to do more.** Where a step could allow extra behavior, such as "handle errors", "improve", "support" or "clean up", say exactly what result is wanted and stop there.
- **Cut the rest.** No repo tour, no standard project commands, and no audit reports, notes files or summaries as deliverables. If evidence is needed, ask for it in the commit message.
