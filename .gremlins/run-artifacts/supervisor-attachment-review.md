# Supervisor attachment/registry review

## Result and scope
Landscape was first. Compared `git diff main...HEAD -- crates/gremlins/src/executor/supervisor/attachment.rs crates/gremlins/src/executor/supervisor/run_registry.rs`, and read all branch-added tests in both files. Inspected clients/execution_input.rs structure read-only; endpoint receipt tests are not substitutes for watch metadata or registry ownership tests.

No justified whole-test deletions. Exact removed names: **none**. Removed plumbing: **none**. LOC removed: **0** (attachment.rs 0, run_registry.rs 0). No repository files modified. Production and main tests preserved. No QA run, per request.

The requested /tmp/supervisor-attachment-review.md write was rejected as outside sandbox. This report is in the permitted external artifacts directory instead.

## Actual retained attachment tests and assertions

1. `watch_rejects_invalid_selectors_without_broadening`: null/empty-string/number/object for each id/stage/stage_run_id/scope fails; conversation scope and unsupported target fail; retired execution target returns error. Unique selector/wire validation.
2. `watch_running_invocation_type_survives_evicted_entry_and_turn_started`: history limit 1 evicts opening boundary and TurnStarted; incomplete history has exactly one StreamChunk; retained sequence equals cut, live sequence cut+1; agent/exec/sequence/parallel/unknown/absent type preserved appropriately. Exact live stage_run_id and correlation_turn asserted. Other stage/invocation/descendant run cannot inherit type; close clears bus envelope classification. Unique running-invocation metadata retention after entry eviction and TurnStarted.
3. `watch_truncated_replay_uses_closing_boundary_without_guessing_agents`: unstamped bus retains chunk and closing boundary after opening eviction; prepass recovers all five stage types. Sequence 2, exact invocation/turn, closing active=false asserted. Raw after-close chunk has no stage_type; other invocation and descendant remain unclassified. Evidence-free chunk stays unknown. ToolResult keeps id=tool-42 separate from run_id=unknown-watch. Unique retrospective closing-evidence recovery and tool/run wire identity.
4. `watch_stamped_closing_boundary_clears_fallback_metadata`: bus stamps both boundary envelopes; both envelope and rendered frame type are exec. Replay prepass fills fallback cache; processing stamped close clears it; late raw chunk has no stage_type and cache is empty. NOT redundant with test 3: early return on stamped envelope type can leak fallback here while unstamped recovery passes. Test 2 only checks the late bus event's stage_type, not watch fallback removal.
5. `watch_boundary_metadata_requires_consistent_identity`: payload run/stage/invocation mismatch neither stamps retained chunk nor classifies raw chunk through WatchMetadata. Unique malformed boundary rejection across two classification paths. Terminal test exercises watch_effect instead, not classification.
6. `watch_terminal_identity_and_restart_rules`: correlation/payload mismatch matrix; matching exact invocation closes for parent/descendant but stage-only selection does not. Parent started yields RunStarted; stopped/completed/failed yield RunEnded only with matching envelope AND payload parent identity. Foreign, child, and mismatched lifecycle ignored. Unique exact-target and restart/lifecycle contracts.

## Actual retained registry tests and assertions

1. `simultaneous_claims_have_exactly_one_winner`: 16 threads synchronize and retain winner until all attempts complete; losers assert controller_busy; exactly one winner; reclaim succeeds after thread completion. Unique real contention/race.
2. `claims_are_exact_and_release_on_unwind`: same run/different invocation and different run/same invocation coexist; duplicate exact pair fails; dropping claim permits reclaim; catch_unwind with held claim permits subsequent reclaim. Unique key-axis isolation and panic recovery; race test covers neither.
3. `stale_guard_cannot_release_replacement`: forcibly remove old entry, claim replacement, drop stale guard; competing claim remains controller_busy; dropping replacement permits reclaim. Unique token-identity/ABA recovery, absent from ordinary drop/unwind tests.
4. `stop_waits_for_external_chat_producer_without_holding_registry_lock`: bind external completion receiver; stop cancels but remains unfinished and status running; contains_run returns false while waiting (map lock released); late producer bind fails; sender destruction releases barrier; final status stopped. Unique external producer failure/abort recovery and lock/liveness ordering.
5. `stop_joins_producer_before_publishing_terminal`: installs owned pending task with OnDrop atomic flag; stop completes only after guard dropped; status becomes stopped and registry no longer contains run. Unique owned-task abort/join contract. External completion receiver test never installs owned task.

## Deletion decision
All eleven branch-added tests protect distinct race, failure/recovery, exact-target, wire, or metadata-path contracts the request explicitly preserves. Closest apparent duplicate is stamped versus unstamped closure, but those exercise different branches and detect different leaks. Shared setup is not redundant assertion coverage. Removing setup alone would require helper extraction/partial-test surgery, not whole redundant test/plumbing deletion. No helper wrapping, code golf, production changes, or other repository edits performed.
