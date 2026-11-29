# Request usage test reduction

## Scope and exact LOC

Only source file changed: `crates/gremlins/src/clients/request_usage_tests.rs`.
All source changes used Edit. No cargo or make commands were run.

Deleted entire tests (original, pre-edit line numbers; counts include attribute through closing brace):

| Removed test | Original lines | Test LOC | Separator LOC removed |
| --- | --- | ---: | ---: |
| `success_keeps_usage_subsets_and_only_usage_raw_fields` | 287–326 | 40 | 1 |
| `dropping_polled_pending_owner_publishes_one_incomplete_request` | 361–387 | 27 | 1 |
| `stream_error_and_retry_have_fresh_ids_and_same_chain_and_corr` | 421–461 | 41 | 1 |

Removed unused imports: `std::future::Future` and `rig_core::error::{ErrorKind, ErrorReport}` (2 LOC).
Total: 108 test LOC + 3 blank separator lines + 2 import lines = **113 lines removed, 0 added**. File: **695 → 582 lines**. Test count: **17 → 14**.

## Retained evidence

References below use post-edit lines unless explicitly identified otherwise.

- All three provider wire tests remain unchanged:
  - `anthropic_stream_wire_keeps_disjoint_cache_and_reasoning_metadata` (457–496): disjoint input/cache creation/cache read accounting and reasoning metadata.
  - `chat_stream_wire_keeps_inclusive_usage_and_copilot_billing` (498–539): inclusive usage, cache/reasoning subsets, OpenAI and Copilot dialects, billing metadata.
  - `responses_stream_wire_keeps_usage_and_sibling_copilot_billing` (541–582): Responses usage, cache/reasoning subsets, sibling Copilot billing.
  - Shared `assert_wire_usage` (395–438) checks normalized subsets, exact usage-only raw fields, completion/reporting, correlation via `published`, and private-content exclusion. `assert_successive_requests` (440–455) checks distinct request IDs, same agent chain, per-request totals and turn totals.
- `stream_preserves_all_usage_metadata_keys_together` retains all four keys (`usage`, `usageMetadata`, `usage_metadata`, `copilot_usage`) together while excluding private content.
- `aborting_pending_task_publishes_one_incomplete_request` (318–348) polls a pending stream, aborts its owning task, and checks one incomplete/unreported record with the original request ID, agent ID, zero turns, missing prompt usage, and no duplicate event. This retains the pending-owner drop path.
- Unmodified `crates/gremlins/src/clients/agent/agent_loop/accounting_tests.rs`: `retry_persists_failed_attempt_and_success_once` (3–6) and `retry_persists_reported_failed_attempt_and_success_once` (8–11) exercise real agent-loop retry persistence through `retry_persists_attempts`. Lines 58–80 assert two requests/records, distinct IDs, same agent/stage execution and turn correlation, failed attempt with zero turns, and successful attempt with one turn. Lines 98–99 retain one-turn aggregate and collector flush coverage.
- `provider_error_or_abort_keeps_reported_usage_without_completed_turn` (350–376) retains both error and abort cases, reported usage with zero completed turns, and exact raw usage-only output excluding private error/cancellation text.
- All six compaction tests, `final_observation_is_request_local_and_only_available_after_drop`, and `missing_usage_stays_missing_and_fallback_never_copies_response` remain unchanged. Metadata and abort tests remain unchanged.

## Validation

- `git diff --check -- crates/gremlins/src/clients/request_usage_tests.rs`: passed.
- `git diff --numstat`: 0 additions, 113 deletions in the owned source file.
- `git diff main...HEAD --name-status` identifies this file as added (`A`): no main-branch tests were removed.
- No other source files edited. Validation was static only; no cargo or make run.
