# Style Guide

- Write beautiful code.
- Use a beautiful style.
- Create beautiful architecture.

## Boundaries

Traits, structs and modules hide things on purpose. Code that works by reaching around them is wrong, even when it compiles and every test passes.

- Don't add a concrete import, downcast, public field or trait method that crosses a module boundary just to reach what you need. Find the owner and ask it to do the work through its existing interface.
- Give each piece of state or policy one owner. Settle a choice where its inputs are known and pass the result inward; don't thread mode flags through layers.
- An existing leak is not a precedent.
- If a new dependency between modules is truly necessary, keep it narrow and say in your final message what it is and why.

## Tests

A test is part of the codebase, not evidence about a change. It states something the system promises, in terms that would survive a rewrite of the internals. Before keeping a test, ask whether someone who never saw this change would want it.

- Prove your work however you like, including with throwaway tests. Delete those before you finish, and say in your final message what you checked.
- Test through the interface callers use, with realistic cases.
- If the behavior is already covered, improve that test or leave it alone.
- Needing many cases to pin down a function's behavior is a sign the behavior is too complicated. Simplify it if the task allows; otherwise say so in your final message.
