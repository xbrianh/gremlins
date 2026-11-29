# Accounting reduction — final reconciled evidence

Compared main...HEAD: accounting_tests.rs is entirely branch-added (726 lines); main has no version. Final 639 lines, net -87. Removed complete tests retry_persists_failed_attempt_and_success_once and retry_persists_reported_failed_attempt_and_success_once plus shared retry_persists_attempts fixture. Removed unused 40-token failure sentinel. No production changes.

Removed contracts -> actual retained tests:
- Both removed retry tests: retry_live_usage_charges_failed_attempt_without_replacing_last_prompt retains real failed/successful two-attempt integration, exact live prompt/completion/cache totals 30/3/15, one completed turn and last prompt 20. Added 12 focused lines here after reconciliation with other workers: exactly two ModelCallUsage publications, distinct IDs, identical correlation/agent chain, incomplete failure with zero turns and completed success with one turn. No replacement scenario/helper added.
- Reported failed counters/no completed turn: request_usage_tests::provider_error_or_abort_keeps_reported_usage_without_completed_turn.
- Durable failed-counter inclusion: executor/accounting.rs::outer_usage_keeps_failed_attempts_and_excludes_tasks_and_other_runs.
- Durable exactly-once/reopen: executor/accounting.rs::durable_dedup_survives_store_reopen.
- Unreported counters not invented: executor/accounting.rs::completed_unreported_request_counts_turn_without_inventing_tokens; request_usage_tests::missing_usage_stays_missing_and_fallback_never_copies_response.
- Actual loop-to-collector attribution and exact durable projections: headless_parallel_and_nested_tasks_persist_each_request_once (unchanged).

Unique cases unchanged: headless_parallel_and_nested_tasks_persist_each_request_once; cancellation_preserves_child_usage_before_parent_returns; cancellation_while_task_is_outstanding_preserves_child_usage. Real nested/parallel dispatch, parent/child model/agent attribution, exact counters, unique IDs and pre-flush persistence remain.

Read-only recovery/failure review: executor accounting recovery_replays_complete_wal_ahead_of_both_projections, recovery_discards_entire_partial_wal_tail_before_next_append, accounting_write_failure_is_visible_and_sticky_at_flush remain. No request_usage/executor/supervisor edits by this assignment.

Reconciled concurrent workers: stream_error_and_retry_have_fresh_ids_and_same_chain_and_corr and retries_count_reported_partial_tokens_and_only_completed_turns were independently removed elsewhere; neither is claimed as retained coverage here. Retry identity/correlation checks were retained directly in the existing live owner test instead.

No tests run (coordinator owns full QA). Scoped git diff --check passes.
