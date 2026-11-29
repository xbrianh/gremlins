# Supervisor branch-test reduction

## Result

Removed exactly one whole branch-added test, 32 LOC (0 additions), in `crates/gremlins/src/executor/supervisor/input_rules.rs`:

- `tests::command_decoding_and_errors_are_wire_exact`

No production changes, main-test changes, CLI changes, helper wrapping, file moves, or edits to clients/execution_input. No newly unused plumbing results: `request` and `chat` remain used by retained tests. All other six allowed files are unchanged.

The requested many-hundreds-LOC target was NOT reached. Review found that broader whole-test deletion would discard unique contracts. This is a conservative reduction, not a claim that the volume goal was achieved.

## Comparison and scope evidence

Started with Landscape at repository root, then supervisor and execution_input outlines. Compared `git diff main...HEAD` and branch diff numstats. input.rs (303 LOC), input_owner_tests.rs (352), input_rules.rs (456), input_wire.rs (413), session_task_owner_tests.rs (290) are branch-new files. Attachment/registry review separately compared main...HEAD.

Final `git diff --numstat -- crates/gremlins/src/executor/supervisor`:

    0  32  crates/gremlins/src/executor/supervisor/input_rules.rs

`git diff --check -- crates/gremlins/src/executor/supervisor` produced no diagnostics. Other dirty files existed or were changed concurrently by other assignments; they were not edited by this assignment.

## Removed family -> actual retained coverage

Removed `command_decoding_and_errors_are_wire_exact` retested the PendingReceipts delegation to input_wire with no pending receipts. Retained:

- `input_wire::tests::commands_preserve_padding_and_ignore_extras`: directly asserts Message/Pause/Step/Resume/Bail variants, original padded request ids/text, and ignored extras.
- `input_wire::tests::bail_preserves_operator_reason`: exact padded bail reason plus null/numeric/blank rejection diagnostics.
- `input_wire::tests::command_error_table_and_selector_precedence`: exact required req_id/cmd/text diagnostics, unknown-command rejection, exhaustive invalid value types, all five bound retarget selector rejections, and target-before-id precedence.
- `input_rules::tests::command_actions_preserve_detach_capacity_limit_validation_precedence`: checks Enqueue(Message) through PendingReceipts, empty-state decoder error wrapping via CommandAction::Reject, detach before capacity/validation, capacity close, and receipt-limit rejection frame with req_id.
- `input_rules::tests::retired_aliases_on_every_route`: checks PendingReceipts error message wrapping for retired aliases on input/chat routes.
- `input_rules::tests::pending_limit_precedes_command_validation_and_settlement_frees_capacity`: checks queued wire frames, exact too-many-receipts error envelope, delivered frames, and restored capacity after settlement.

The removed test compared decoder output against the same decoder rather than independent expected variants. The retained wire tests assert the actual contract directly; retained rules tests still exercise its adapter and error envelope. No receipt/race test was removed.

## Distinct interactions intentionally retained

### Input owner

- `ack_failure_and_timeout_release_without_dispatch`: failed/timed-out ACK and session close during ACK must not dispatch buffered bail; controller claim is reacquirable.
- `revoke_preserves_original_delivered_before_ended`: deterministic original-incorporation versus selected closure race, delivered precedes ended.
- `correction_releases_before_shared_settlement`: successful one-shot correction releases ownership while receipt remains pending. Detach is not equivalent to this path.
- `released_binding_rejects_dispatch`: capability check after release prevents enqueue even if select-loop closure observation is stale.
- `connected_one_shot_waits_for_slow_final_write`: queued/delivered publication survives slow final write.
- `failed_enqueue_releases_without_queued`: full inbox releases claim and publishes error only, never queued.
- `detach_releases_controller_before_original_receipt_settles`: detached acknowledgment releases controller immediately but preserves original receipt publication without implicit control.

### Session owner

- `teardown_releases_resources_waits_for_turn_and_reaps_owned_run`: both listener-abort modes, claims/aux cleanup, cancellation, done barrier, persisted stopped status.
- `chat_model_prefers_seeded_parked_model_then_live_fallback`: parked/live precedence, empty fallback, current-turn and absent model states.
- `replacement_cancels_waits_and_retires_without_closing_session`: actual session-task replacement, old-run reaping, new reservation without live run, session remains open.
- `replacement_rejects_closed_session_without_changing_reservation`: preflight closed/torn-down rejection preserves old reservation.
- `replacement_commit_after_close_does_not_publish_reservation`: distinct closure-during-retirement race prevents commit publication.

### Rules/wire

Retained descriptor tables have different responsibilities: input_wire tests cover raw structural/type/padding/precedence contracts and validator callback order; input_rules tests cover canonical gremlin-id validation and chat preflight's distinct target/id/nonce requirements. Retired alias routing tests additionally exercise chat preflight and PendingReceipts, not just the raw decoder. Duplicate request-id receipt tests preserve wire token and revoked-successor behavior; client receipt tests do not assert these JSON frames.

### Attachment and registry

See companion `supervisor-attachment-review.md` in this artifact directory for exact retained names and assertion evidence. No safe whole-test removal was identified: stamped versus fallback metadata cleanup, eviction versus closing-boundary reconstruction, identity validation, restart effects, concurrent claims, stale guard protection, unwind release, external producer wait, and owned producer join are distinct paths.

## Read-only overlap review: clients/execution_input.rs

Inspected outline/test inventory and compared ownership boundaries. Relevant retained client tests include `aliases_share_delivery_revocation_and_never_follow_replacement`, `receipts_complete_independently_even_with_duplicate_request_ids`, `capacity_rejection_does_not_accept_or_overwrite`, `revoke_settles_queued_and_in_flight_but_preserves_delivery`, `incorporation_commits_before_concurrent_revocation`, `resolve_matches_exact_fields_and_keeps_concurrent_inboxes`, `resolve_never_arbitrarily_selects_an_ambiguous_stage`, and `closed_observes_receiver_drop_and_does_not_follow_replacement`.

These assert inbox lifecycle/selection/receipt mechanics, not supervisor claim authorization, ACK ordering, JSON publication, session replacement, or teardown barriers. They do not justify removing those slim supervisor interactions.

## QA

Coordinator owns QA, as requested. No tests/builds were run; no direct cargo invocation. Only diff-check was run. Any coordinator tests should use make.
