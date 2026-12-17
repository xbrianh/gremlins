# Style Guide

- Write beautiful code.
- Use a beautiful style.
- Create beautiful architecture.

## Tests

A test is part of the codebase, not evidence about a change. It states something the system promises, in terms that would survive a rewrite of the internals. Before keeping a test, ask whether someone who never saw this change would want it.

- Prove your work however you like, including with throwaway tests. Delete those before you finish, and say in your final message what you checked.
- Test through the interface callers use, with realistic cases.
- If the behavior is already covered, improve that test or leave it alone.
- Needing many cases to pin down a function's behavior is a sign the behavior is too complicated. Simplify it if the task allows; otherwise say so in your final message.
