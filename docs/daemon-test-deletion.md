# Daemon watch/log/chat test deletion

Baseline: `854c5a2c7e1cdb4970ebb4a443e5a6c6145fe42f`.

## Size

Net reduction against the baseline: **2,463 test/support lines** (2,540
removed, 77 added). This includes every added test/support line, including
assertions retained in existing tests and the new session-id test. Moves
contribute zero net savings. This report is not counted.

The behavior-preserving extraction of `log_checkpoint` adds 3 net production
lines (19 added, 16 removed), counted separately rather than as test savings.
Counting every changed Rust line gives a conservative net reduction of
**2,460 lines** (2,556 removed, 96 added). The unrelated judge parser is restored
to the baseline and contributes no changes.

## Deleted files

| File | Surviving owner |
| --- | --- |
| CLI `daemon_client/socket_test.rs` | `commands::model_clear_builds_clear_socket_op`; `session_chat_identity::replace_chat_waits_for_active_turn_retires_parked_run_and_keeps_session`; conversations retirement tests; unrelated stream independence is duplicate/lower-layer, no replacement. |
| supervisor `tests/watch.rs` | `attachment.rs` selector, metadata and terminal tests; magic-bus filtering/history/lag tests. Invalid session ids now have a direct owner check below. Socket route matrix and passive disconnect scenarios: duplicate/lower-layer, no replacement. |
| supervisor `tests/log_isolation.rs` | `registry_snapshot_uses_persisted_log_events_not_bus_head`; broadcast isolation is duplicate/lower-layer, no replacement. |
| supervisor `tests/reply_correlation.rs` | `rpc.rs` reply-envelope table and CLI `pending.rs` reply matching. No multi-path dispatch replacement. |

## Deleted individual tests

Names in this table are in supervisor `attachment.rs` unless qualified.

| Test | Surviving owner / disposition |
| --- | --- |
| `ops/snapshot_tests::definition_dispatch_reads_active_snapshot_not_mutable_source` | `session.rs` `committed_revision_*` / `legacy_definition_alias_*`, plus state-store tests. |
| `passive_forwarding_preserves_selector_terminal_and_lag_rules` | `watch_terminal_identity_and_restart_rules`; magic-bus lag tests. |
| `watch_native_replay_filters_descendants_and_preserves_tool_identity` | magic-bus `snapshot_and_future_preserve_envelopes_and_filter_scope` owns subscription scope; the existing `watch_truncated_replay_uses_closing_boundary_without_guessing_agents` retains pure `watch_frame` assertions distinguishing tool payload `id` from correlation `run_id`. |
| `watch_selector_queue_excludes_sibling_flood_and_orders_parent_lifecycle` | magic-bus `filtered_sibling_flood_does_not_lag_one_ordered_mailbox` and `filtered_history_and_live_keep_selected_events_and_lifecycle_in_sequence`. |
| `watch_replay_restart_clears_only_run_terminal` | `watch_terminal_identity_and_restart_rules`; duplicate socket replay fold removed. |
| `watch_supervisor_parent_replay_preserves_distinct_child_sources` | magic-bus `snapshot_and_future_preserve_envelopes_and_filter_scope`. |
| `watch_run_wide_native_replay_and_live_termination` | `watch_terminal_identity_and_restart_rules`; magic-bus ordered history/live tests. |
| `watch_gap_keeps_native_watermarks_and_parent_terminal` | magic-bus `per_run_eviction_is_exact_and_preserves_global_order`; `watch_terminal_identity_and_restart_rules`. |
| `watch_native_replay_buffers_live_output_while_history_is_blocked` | magic-bus snapshot/live and lag tests; duplicate/lower-layer, no replacement. |
| `watch_truncated_replay_without_type_evidence_stays_unclassified` | Merged existing case into `watch_truncated_replay_uses_closing_boundary_without_guessing_agents`, without a replacement test. |
| `log_handler_tests::blocked_replay_follows_identical_retry_and_drains_after_queued_terminal` | `lifecycle_snapshot_preserves_identical_events_and_empty_fragments`; bus buffering is duplicate/lower-layer, no replacement. |
| `log_handler_tests::replay_wire_preserves_live_sequence_and_completes_after_lines` | Existing lifecycle snapshot and bus event-envelope tests; duplicate/lower-layer, no replacement. |

The retained log writer-cut test checks the registry cut and the actual pure
`log_checkpoint` decision used by the handler: replay off produces no frame;
replay on preserves the cut's sequence, offset and coverage after the bus
advances. The helper extraction preserves production behavior and adds no
harness or test-only branch. The identical-event/empty-fragment and
persisted-vs-head tests remain. The no-type-evidence case now passes a chunk
directly to empty metadata, without bus eviction or history subscription.

## New tests

Exactly one: `session_id_validation_rejects_invalid_missing_and_mismatched_targets`.
Gap: neither `validate_session_id` nor `verify_session_id` had direct owner
coverage for invalid characters/path traversal, absent targets, and valid but
mismatched targets. Calls only these pure functions; no connections or timing.

No new passive-reader harness: that rejection is inline in a socket select loop,
not a separately callable decision. Extracting it would require the production
refactoring prohibited by this deletion pass. No dispatch correlation test or
production type refactor was introduced.

## Removed fixtures/hooks

- CLI socket-test local peers/fixtures, its module declaration,
  `tui::exercise_clear_command`, and test-only `DaemonSession::session_id`.
- Watch/log-isolation/reply-correlation local peers, socket helpers and module declarations.
- Test-only `session::handle_session_aux` adapter.
- Test-only `attachment::write_watch_history`, socket pipelines and their local fixtures/imports.
- Definition socket setup and blocked-log replay setup/imports.

No production behavior, protocol, or CLI changes; only the pure checkpoint
construction/opt-in decision was extracted to preserve direct coverage. Input wiring, receipts,
paused chat, and the explicitly non-blocking follow-up remain untouched.

## Validation

### Historical results (original deletion implementation, before review fixes)

These results were recorded in the original deletion report. Its exact tested
revision was not recorded, so they cannot be attributed to the reviewed
`2b9f02fc7` revision (which changed the parser) or this review-fix revision.
They do not establish a full-suite pass for the submitted revision.

- `make check`: passed.
- Targeted supervisor suite: 190 passed.
- Full `cargo test -p gremlins -p gremlins-cli` (through a temporary Make
  recipe): 1 unrelated failure, 1,922 gremlins tests passed. The failure is
  `clients::backends::chatgpt::run_test::unchanged_second_attempt_is_nudged_after_judge_retry`,
  at `run_test.rs:1317`: its parser requires the literal
  `Your only writable file is `, absent from the checked-in
  `.gremlins/prompts/implementation-judge.md`. The review fixes restore the
  parser to the starting baseline; the prompt remains untouched.
- Both package suites with only that unrelated test skipped: passed, including
  1,922 gremlins tests, 567 CLI tests (1 ignored), CLI integration tests, and
  doctests (14 ignored).

### Review-fix revision

- `make fmt`: passed.
- Targeted `log_checkpoint_is_opt_in_and_uses_writer_cut`: passed (1 test).
- Targeted `watch_truncated_replay_uses_closing_boundary_without_guessing_agents`:
  passed (1 test).
- Unfiltered package suites: **unverified for this revision**. The baseline
  judge parser is restored; its previously reported prompt mismatch is not
  fixed in this deletion pass.
- `make check` and `make test` were not run during review fixes; the dedicated
  verify stage owns those checks.
