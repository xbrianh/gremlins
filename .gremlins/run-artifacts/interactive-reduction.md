# Interactive input test reduction

## Scope and counts

- Only source edited: `crates/gremlins/src/clients/interactive/input_tests.rs`.
- Reviewed `crates/gremlins/src/clients/execution_input.rs` read-only; no edits.
- Input test file: 412 → 303 lines, net **109 lines removed**.
- Diff: 120 deletions, 11 insertions. Test cases: 11 → 10.
- Removed unused `INPUT_CAPACITY` and `oneshot` imports.
- No tests run; coordinator owns QA. `git diff --check` passed.
- Existing unrelated working-tree changes were left untouched.

## Removed coverage → actual retained owners

Removed whole `independent_handles_keep_queued_requests_and_receipts_after_one_disconnects`:

- Sender-drop queue survival and continued use of another sender → `execution_input::tests::dropping_one_sender_preserves_queue_and_other_sender`.
- Independent delivered/pending/not-delivered receipts → `execution_input::tests::receipts_complete_independently_even_with_duplicate_request_ids`.
- Bounded queue rejection without overwriting accepted input → `execution_input::tests::capacity_rejection_does_not_accept_or_overwrite`.

Replaced `overlapping_factories_route_by_identity_without_debugger_or_event_consumption` with focused `readonly_binding_records_identity_without_accepting_input`:

- Exact identity resolution and concurrent inbox independence remain owned by `execution_input::tests::resolve_matches_exact_fields_and_keeps_concurrent_inboxes`.
- Readonly (`commands=false`) session creation and binding still record the identity, expose no sender through the handle, and return `Disconnected` from input receive. This unique interactive contract is retained explicitly, without debugger or event polling.
- The multi-factory cross-handle scenario itself is removed, not claimed as retained elsewhere.

## Unchanged interactive invariants and retained tests

Everything from `cancellation_during_backend_selection_never_publishes_accepting_input` through EOF is byte-for-byte unchanged (verified against HEAD):

- `cancellation_during_backend_selection_never_publishes_accepting_input`: cancellation before session creation or before binding never publishes accepting input; identity is still recorded.
- `ended_execution_never_publishes_accepting_input`: an ended lifetime cannot publish accepting input.
- `late_bind_after_factory_drop_never_publishes_accepting_input`: late binding after pipeline/chat factory teardown stays disconnected.
- `cancellation_settles_queued_and_polled_input_without_consumer_progress`: cancellation wiring settles queued and held corrections, preserves delivered receipts, revokes stale senders, and allows successor delivery after old-session drop.
- `execution_drop_and_factory_teardown_revoke_retained_senders`: both session drop and factory teardown revoke retained senders and settle queued/polled receipts.
- `factory_drop_wakes_next_input_on_paused_session_without_cancellation` and `replacement_wakes_next_input_on_paused_session_without_cancellation`, via unchanged `paused_next_input_ends`: factory/replacement wake wiring, paused-state preservation, and latched execution end.
- `stream_wait_wakes_on_cancel_replacement_and_teardown`: pending stream wait wakes for each retirement path.
- `replacement_revokes_previous_input_even_while_previous_session_is_alive`: replacement revokes old input while its session lives; dropping that old session does not disrupt successor delivery.
