Remove the session read_blob op

Delete the read_blob dispatch arm and handle_read_blob handler so requests
fall through to the existing unknown-session-op response.

Delete both obsolete session tests:
- read_blob_returns_raw_tail_without_coverage_for_existing_and_missing_blobs
- read_exec_blob_returns_raw_tail_without_coverage_ignoring_sidecars

No test helpers or imports were removed: the definition tests still use them.
Keep persisted watch replay and its raw-tail coverage semantics unchanged.
Update blob I/O and executor documentation to describe persisted_tail frames.

Move live-first store resolution unchanged from ops/query.rs to supervisor/store.rs.
Persisted readers and query handlers import that canonical resolver directly;
ops no longer re-exports it. Preserve live-store preference, disk state-file
checks, and exact wire errors.

Share one request-correlated reply write for ordinary session operations while
keeping self-writing chat/cancel_chat and the explicit read_definition branch.
Add single-response/correlation tests, including read_blob's ordinary unknown-op
fallback. Leave existing definition, blob-I/O, watch replay, and tail shapes intact.

Dependency review: persisted -> store -> RunRegistry/state replaces the direct
persisted -> ops -> query edge. The resolver has no query/dispatch imports.
RunRegistry still reaches lifecycle, Gremlin, and executor code, so this removes
an avoidable upward edge without claiming a small total transitive footprint or
introducing a registry abstraction.

Validation: make check, make test, make build.
