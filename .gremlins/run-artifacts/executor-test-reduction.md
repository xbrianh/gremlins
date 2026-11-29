# Executor test reduction

Scope: only crates/gremlins/src/executor/{stage_invocation_tests.rs,run_agent.rs,run_agent/bail_tests.rs}. Reviewed main...HEAD before editing: 3150 insertions / 149 deletions across these files. No production changes. All 9 existing main #[test]/#[tokio::test] functions in run_agent.rs remain. Its production prefix before #[cfg(test)] is byte-identical to HEAD. Other two files are branch additions. No CLI edits.

## Actual reduction against HEAD

| File | Before | After | Net LOC removed | Diff |
|---|---:|---:|---:|---|
| stage_invocation_tests.rs |1247|1021|226|0 added /226 deleted|
| run_agent.rs |2716|2679|37|0 added /37 deleted|
| run_agent/bail_tests.rs |270|251|19|11 added /30 deleted|
| Total |4233|3951|282|11 added /293 deleted|

Four whole tests removed, one transport and one backend removed. No helper wrapping or code golf.

## Exact removed names and retained coverage

1. `exec_subscription_after_start_replays_start_then_streams_and_end` (86 LOC including separator).
   - Retained executor `exec_streams_and_logs_share_boundaries_on_success_and_failure`: runs a real shell for exit 0 and 23; checks both stdout/stderr drain, preparation/stream logs share invocation identity, and start < content < end.
   - Retained executor `repeated_leaf_has_distinct_stage_run_filters_inside_one_sequence_pair`: repeated dispatch gets distinct stage_run_id values, exact subscriptions do not leak into the next invocation, and actual native history returns both boundaries plus scoped streams.
   - Retained bus `snapshot_and_future_preserve_envelopes_and_filter_scope`: checks history/live handoff preserves envelopes and exact filter scope for lossless and lag-tolerant subscriptions, and combined events match later history.
   - Retained bus `per_run_eviction_is_exact_and_preserves_global_order`, `global_eviction_drops_oldest_and_bounds_metadata_across_many_runs`, `omissions_and_zero_limits_keep_no_run_metadata_but_deliver_live`: own bounded-history/omission semantics.
   Rationale: removed test repeated real-shell envelope checks and bus snapshot/eviction implementation tests. Existing real-exec integration still exercises production envelopes and replay; no need for a second shell plus a private two-event bus simulation.

2. `model_request_retry_stays_inside_one_agent_invocation` plus `RetryTransport` and `RetryingAgentBackend` and implementations (140 LOC).
   - Retained agent_loop `loop_429_retries_same_turn_without_losing_history`: retry same turn/history rather than advancing conversation.
   - Retained agent_loop `loop_immediate_stream_error_retries_same_turn`: original prompt reaches retry, failed attempt does not count as completed turn.
   - Retained agent_loop `invocation_route_survives_stream_retry_and_target_change`: two stream attempts, interactive target replacement during retry, all observed output retains exact explicit invocation route, including late text and token usage.
   - Retained agent_loop/accounting `retry_persists_failed_attempt_and_success_once` and `retry_persists_reported_failed_attempt_and_success_once`: two distinct request records retain same execution/turn, one completed turn, durable accounting once after repeat flush.
   - Retained executor `backend_failure_closes_both_pairs_and_shares_session_identity` and `chat_input_and_output_use_invocation_identity`: runner supplies actual invocation route to backend/session, output is bounded by invocation lifecycle.
   Rationale: retry is internal to a single backend call; duplicate outer layer built a custom transport just to rerun owner-level retry/correlation checks. Keep outer dispatch-to-backend identity seam, test retry at owner.

3. `leaf_producer_keeps_its_identity_after_session_replacement` (37 LOC).
   - Retained agent_loop `invocation_route_survives_stream_retry_and_target_change` exercises actual producer across retry and replacement (rather than manually emitting an event with a saved CorrId).
   - Retained executor `chat_input_and_output_use_invocation_identity` covers executor input/output identity integration.
   Rationale: deleted test manually reused a local immutable CorrId; it did not execute run_agent and added no distinct producer behavior.

4. `inbox_bail_waits_for_accounting_and_accounting_failure_suppresses_ended`.
   - Retained executor/bail `handle_bail_waits_for_executor_accounting_and_error_boundary`: real agent_loop receives operator control, receipt is not prematurely delivered, no terminal before executor accounting, durable usage exists when Ended arrives, no duplicate Done/Ended.
   - Retained executor/bail `handle_bail_accounting_failure_has_no_success_terminal`: persistence failure wins over bail and suppresses successful terminal.
   - Retained executor/bail `chat_bail_leaves_terminal_classification_to_supervisor`: both accounting outcomes retain chat terminal ownership; successful accounting resolves through `gremlin.execution_inputs`, while failure and both pipeline cases use the handle.
   - Retained execution_input `controls_are_distinct_and_receipted`, `resolve_matches_exact_fields_and_keeps_concurrent_inboxes`, `aliases_share_delivery_revocation_and_never_follow_replacement`: exact identity resolution, control receipts, aliases/revocation.
   - Retained interactive/input `cross_factory_handles_route_by_exact_identity`: a handle from factory B sends through the shared registry to factory A's session, only the addressed session receives the correction, and its receipt becomes Delivered without polling either event stream. This slim test replaces the removed cross-factory receipt matrix; `readonly_binding_records_identity_without_accepting_input` separately retains readonly binding.
   - Retained agent_loop/input `inbox_bail_is_control_but_correction_bail_is_literal_text`: inbox control interpretation belongs here.
   Rationale: both resolver branches return the same execution inbox sender before identical loop/accounting code. Keep one existing chat case on the raw registry and all other cases on the handle, without restoring the redundant routing matrix; preserve all externally distinct executor outcomes. Original reduction counts above predate this focused review follow-up.

## Deliberately retained unique integration/regression contracts

- `session_chat_real_loop_correction_and_next_turn_usage`: real Task child usage, exact correction delivery/persistence once, next-turn baseline, teardown revocation and reopening without cached fallback. Although accounting overlaps owner tests, the executor/correction/history/next-turn interaction is distinct; retain.
- `native_done_waits_for_commit_and_accounting`: artifact commit failures (chat and pipeline), executor-owned completion and Task-vs-outer accounting. Retain.
- `session_chat_native_failure_flushes_corrected_and_task_usage_before_error`: durable recovery/retry baseline despite corrupted cache, no Done on error. Retain.
- All native/cmd/native migrations, explicit-compaction exclusion, command final-vs-snapshot usage and command failure/cancellation/no-usage contracts retained: these exercise run_agent-owned branches, not just collector behavior.
- Nested sequence skips/preparation errors/bail, cancellation vs task abort (RAII drop), readonly commands, prepared identity mismatch, backend setup failure, parallel child identities retained.
- All main conversation decoding/context, cancellation recovery, and model replacement dispatch tests retained.

## Executor review follow-up

- `accounting.rs`: adapted the interleaved collector test with a second invocation at the same path, asserting separate persisted rows and exact per-invocation token/turn totals plus aggregate totals. Extended the unreported-request store test with incomplete `turns = 99` and unreported failed `prompt_tokens = 100`, retaining only reported tokens and completed turns after reopen.
- `run_agent/bail_tests.rs`: one existing chat success case resolves through `gremlin.execution_inputs`; the other three existing scenarios retain handle resolution.
- Focused validation: `cargo test -p gremlins --lib executor::accounting::tests -- --test-threads=1` (17 passed); `cargo test -p gremlins --lib executor::run_agent::bail_tests -- --test-threads=1` (3 passed). No `make test` or `make check` run.

## Original reduction validation

- `git diff --check`: passed.
- Script compared all 9 main test names against working run_agent.rs: none missing.
- Script compared production prefix against HEAD: unchanged.
- `make -f /private/var/folders/2g/5r4bmp5519g7vtv8w_lm8gjw0000gn/T/.tmpBk5S60/artifacts/executor-test-reduction.mk reduction-test`: passed.
  - executor::run_agent: 29 passed, 0 failed (includes 3 retained bail tests).
  - executor::stage_invocation_tests: 15 passed, 0 failed.
- Full QA intentionally left to coordinator.
- Initial `make --eval` attempt unsupported by Apple make; replaced by artifact-only makefile including project Makefile. No source build configuration changed.

Artifact placement: /tmp rejected by sandbox; .git is a worktree pointer, not directory. Used explicit permitted tool artifact root under the OS temporary directory, outside source. Companion makefile lives beside this report.
