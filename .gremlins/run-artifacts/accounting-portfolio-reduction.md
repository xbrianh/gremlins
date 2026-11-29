# Accounting portfolio reduction

## Scope / evidence

Landscape-first review; compared `git diff main...HEAD` for both owned files. Both are new on this branch (A), so no main tests exist in either file. Only source edits made by this assignment are deletions in:

| File | HEAD LOC | Retained LOC | Deleted LOC | Tests before → after |
|---|---:|---:|---:|---:|
| crates/gremlins/src/executor/accounting.rs | 1046 | 887 | 159 | 22 → 17 |
| crates/gremlins/src/clients/request_usage_tests.rs | 695 | 582 | 113 | 17 → 14 |
| Total | 1741 | 1469 | **272** | **39 → 31** |

No helper wrappers introduced. Whole tests removed; unused imports removed in request_usage_tests. Production accounting prefix is byte-identical to HEAD. All retained test bodies are identical to HEAD, verified by script. Machine-readable evidence: `accounting-reduction-invariants.json` in this directory. Request-usage detail: `request-usage-reduction.md`.

Read-only portfolio review: clients/agent/agent_loop/accounting_tests.rs, executor/run_agent.rs, executor/stage_invocation_tests.rs. These files are concurrently owned by other workers and were not edited here. Names below were rechecked against the working tree; line positions may move during other workers' reductions.

## Deleted accounting tests and retained support

1. `retries_count_reported_partial_tokens_and_only_completed_turns` (30 LOC including separator). Real agent-loop `retry_persists_failed_attempt_and_success_once` and `retry_persists_reported_failed_attempt_and_success_once` retain actual failed/successful requests, separate request IDs, shared turn/execution correlation, reported partial charges, zero failed turns and one completed turn. `durable_dedup_survives_store_reopen` retains repeated-request idempotence. `completed_unreported_request_counts_turn_without_inventing_tokens` retains independence from supplied usage.turns (42 → 1). Removed synthetic test's explicit bogus failed turns=99/unreported tokens=100 combination is not duplicated literally.
2. `recovery_replays_journal_before_summary_over_legacy_baseline` (37 LOC). `interrupted_projection_duplicate_then_next_request_fresh_and_legacy` retains checkpoint records ahead of derived files for both empty and legacy baselines, replay duplicate followed by new request, baseline+12/2 turns and stage projection. `recovery_replays_complete_wal_ahead_of_both_projections` retains WAL-ahead recovery with/without partial tail, baseline 40→49→52, dedup and preserved command state. Removed test's extra completion-token/subprocess-cost sentinel assertions are not claimed identical elsewhere.
3. `first_native_write_captures_legacy_cmd_usage_without_rewriting_rows` (27 LOC). `imported_native_rows_survive_local_projection` retains first-write baseline 17→22, byte-prefix preservation of imported rows and a separate new projection. `recovery_without_native_journal_preserves_legacy_files` retains byte-exact legacy-only no-op. Real run_agent `session_chat_legacy_native_cmd_native_preserves_separate_balances` retains transitions across legacy/native/command/native. Removed test's direct checkpoint baseline/legacy_rows representation assertions are intentionally dropped; retained tests check observable balances/rows.
4. `command_usage_between_native_executions_is_preserved` (28 LOC). `scoped_stage_append_is_preserved_by_native_recovery` retains native 3 + command 6 + native 2 = 11, two turns, command row 6 and native projection 5 through the scoped store. Real run_agent transition test above retains command/native integration. Separate root-store synthetic repetition removed; scoped variant is retained because registry scoping is distinct.
5. `repeated_same_path_has_distinct_invocation_sums` (37 LOC). `interleaved_executions_keep_paths_and_preserve_cmd_state` retains the same collector/register/interleaved usage/flush path with two execution IDs, three requests, two projected rows, sum 10, exact-run filtering and per-execution paths. Stage test `repeated_leaf_has_distinct_stage_run_filters_inside_one_sequence_pair` retains actual repeated same-path stage IDs and exact subscriber isolation. Removed test's separate per-row turn assertions are not claimed literally covered by the stage-boundary test.

## Deleted request-usage tests and retained support

- `success_keeps_usage_subsets_and_only_usage_raw_fields`: all three production wire-decoder tests retain normalization/cache/reasoning/raw privacy and per-request sums; `stream_preserves_all_usage_metadata_keys_together` retains all four metadata aliases together. Removed synthetic per-alias loop is redundant with these contracts.
- `dropping_polled_pending_owner_publishes_one_incomplete_request`: `aborting_pending_task_publishes_one_incomplete_request` polls pending then aborts the owning task; retains original identity, incomplete/unreported status, zero turns, missing tokens and exactly one publication.
- `stream_error_and_retry_have_fresh_ids_and_same_chain_and_corr`: real agent-loop retry tests above retain failed/success IDs/correlation and charge/turn behavior. `provider_error_or_abort_keeps_reported_usage_without_completed_turn` retains error/abort reporting and exact usage-only raw privacy. Synthetic internal `failed` flag assertion intentionally dropped.

## Focused unique coverage kept

- All three wire tests: `anthropic_stream_wire_keeps_disjoint_cache_and_reasoning_metadata`, `chat_stream_wire_keeps_inclusive_usage_and_copilot_billing`, `responses_stream_wire_keeps_usage_and_sibling_copilot_billing`; provider-specific cache accounting, reasoning and Copilot billing remain.
- All six compaction tests, including persistent compaction+agent sums (180 prompt, 25 completion, one turn, two requests), missing iteration counters, error charging and request-kind cancellation.
- Request-local final observation, missing-vs-explicit-zero usage, metadata allowlist and pending abort.
- Complete WAL replay, wholly partial WAL truncation before append, malformed complete WAL non-rewrite, same-length WAL edit and checkpoint warm-cache invalidation.
- Durable reopen dedup, conflicting duplicate envelope rejection without modifying four files; checkpoint crash replay and imported rows.
- Outer conversational filtering, completed unreported normalized turn with no invented tokens, scoped command/native recovery.
- Collector sticky write failure after filesystem repair, corrupt startup journal barrier, exact-run child exclusion and interleaved execution paths.
- LegacyStore mock/default capability test retained: this is a unique compatibility contract, not redundant scaffolding. No helper-only compression used to chase LOC.

## Validation / QA handoff

`git diff --check -- crates/gremlins/src/executor/accounting.rs crates/gremlins/src/clients/request_usage_tests.rs` passed. Static invariant script passed; retained test bodies unchanged and production prefix byte-identical. Deletions only: 0 additions / 272 deletions. No CLI or Makefile changes. No tests run by this assignment; coordinator owns full QA. Use existing `make test` for tests and `make check` for full checks (no direct cargo test invocation). Do not interpret static checks as execution proof.
