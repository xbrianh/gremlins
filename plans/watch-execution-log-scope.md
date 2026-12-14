# Watch execution log scoping

Execution rows use the existing scoped log reader with the selected run, stage
subtree and exact execution ID. Leave the Task filter unset to include execution
output and all descendant Tasks. Root, Stage, Task and Child behavior is unchanged.
History is filtered before tail bounding; appended output uses the same scope.

## Test-compilation prerequisite

The event-filter fixture in `crates/gremlins/src/events/filter_tests.rs:374–389`
must match the existing event schema. `EventKind::TokenUsage` contains only
`last_prompt_tokens` and `last_cached_input_tokens`; usage and cost belong to
`ModelCallUsage`. Retain the fixture correction that removes the obsolete fields
from `TokenUsage` and supplies `ModelCallUsage.cost_usd`. Reverting it would fail
test compilation. This is a test-only schema alignment, not a change to event
schemas, filtering policy or usage accounting.

## Regression coverage

Use escaped stage and execution identifiers. Check execution, Task, nested Task
and sibling Task output in history and follow, with enough excluded history to
exceed the tail bound. Wrong-execution, wrong-stage and child-run records retain
the selected Task ID so Task assertions independently exercise each boundary.
Keep the existing unfiltered Root check.
