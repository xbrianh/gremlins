# Core test portfolio reduction

Launch SHA: `28ca19484e62f0210d1324076b1434409b993f6a`.

## Result

948 net Rust LOC removed (984 deletions, 36 insertions), nine core test files changed. 21 test names removed, including one replaced with a focused readonly-binding test: 20 fewer test cases overall. No CLI or production changes. No file moves or new scenario wrappers. Main coverage preserved; branch-added redundant scenarios and unused transports/fixtures removed. Detailed inventory: `test-inventory.json`; per-file exact measurements: `loc-vs-launch.json`.

| Family | Net LOC removed |
|---|---:|
| Agent-loop input | 166 |
| Agent-loop accounting | 87 |
| Interactive input | 109 |
| Request usage | 113 |
| Executor accounting | 159 |
| run_agent and bail | 56 |
| Stage invocations | 226 |
| Supervisor rules | 32 |
| **Total** | **948** |

## Retained tests supporting removed families

- Execution envelopes/replay: `exec_streams_and_logs_share_boundaries_on_success_and_failure`, `repeated_leaf_has_distinct_stage_run_filters_inside_one_sequence_pair`; bus snapshot/filter/eviction tests.
- Retry identity and accounting: `retry_live_usage_charges_failed_attempt_without_replacing_last_prompt` retains fresh request IDs, same chain/correlation, failed zero turns and successful one turn; `invocation_route_survives_stream_retry_and_target_change` retains immutable producer route; `headless_parallel_and_nested_tasks_persist_each_request_once` retains real durable loop/collector integration.
- Bail barriers: retained handle/chat persistence-barrier and failure-suppression tests, detailed in `executor-test-reduction.md`.
- Input lifetime/authority: `dropping_one_sender_preserves_queue_and_other_sender`, `receipts_complete_independently_even_with_duplicate_request_ids`, `capacity_rejection_does_not_accept_or_overwrite`, `registration_is_hidden_until_cancellation_guard_is_installed`, `revoke_settles_queued_and_in_flight_but_preserves_delivery`, `resolve_matches_exact_fields_and_keeps_concurrent_inboxes`; outer cancellation/replacement and held-tool cases retained.
- Accounting: `durable_dedup_survives_store_reopen`, `interrupted_projection_duplicate_then_next_request_fresh_and_legacy`, `recovery_replays_complete_wal_ahead_of_both_projections`, `imported_native_rows_survive_local_projection`, `scoped_stage_append_is_preserved_by_native_recovery`, `interleaved_executions_keep_paths_and_preserve_cmd_state`.
- Wire contracts: all three provider-specific usage wire tests retained. Supervisor `commands_preserve_padding_and_ignore_extras`, `bail_preserves_operator_reason`, `command_error_table_and_selector_precedence`, and rules adapter/receipt-limit cases retain the removed decoder repetition.

Exact removed-to-retained mappings and supporting invariants are in the linked family reports in this directory. The accounting report's initial references to removed retry tests are superseded by the reconciled `accounting-reduction.md`: the retained live retry test now owns the identity/correlation assertions.

## Why not thousands?

The requested thousands-line target was not achieved. Four disjoint implementation reviews and a read-only follow-up did not substantiate further safe whole-scenario deletions. Concrete retained distinctions:

- `execution_input.rs` owns bounded capacity, exact/ambiguous resolution, incorporation-versus-revocation, weak lifetime, and missed-wake races. Supervisor tests add controller ownership, ACK-before-dispatch, JSON receipt publication, and slow final-write ordering; these are not substitutes.
- Supervisor replacement tests separately cover preflight rejection, close during retirement, commit suppression, and resource/producer reaping. Registry tests distinguish stale guards, concurrent claims, unwind release, and owned versus external producer waits.
- Accounting distinguishes complete WAL replay, partial tail truncation, malformed complete records, same-length edits, durable dedup conflicts, imported baselines, and sticky write failures. Removing these for LOC would erase different recovery/failure contracts.
- Real nested Task accounting and cancellation before/after parent completion are different attribution and flush barriers. Provider wire formats differ in cache/reasoning/Copilot billing ownership.
- Remaining stage tests distinguish real shell boundaries, nested failure/abort closure, parallel identities, and native persistence completion. Fixture-heavy retained cases still exercise unique outer wiring rather than only owner arithmetic.

See `supervisor-test-reduction.md`, `supervisor-attachment-review.md`, `clients-reduction-summary.md`, and `accounting-portfolio-reduction.md` for source-specific evidence. This is a substantive reduction, not a claim that the numeric target was met.

## QA

- `make check`: passed (format, all-target Clippy, workspace cargo check).
- `make test`: passed: 1,850 core tests and 49 landscape tests.
- `make test-cli test-bus`: passed; no CLI changes.
- Targeted stage-invocation and run-agent tests passed during executor reduction.
- `git diff --check`: passed.

Logs are retained alongside this report. Artifacts are run documentation, not source invariants or shipped code.
