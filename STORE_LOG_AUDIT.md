# Store-backed log follow — final PR audit

## Scope and method

Reviewed the complete implementation against `HEAD`: unstaged `git diff`, staged
`git diff --cached` (the new design record), and all untracked source/test files.
There are no implementation commits yet, so a three-dot commit diff would omit
the work. This record is the requested PR-description audit. The final audit
made no source changes.

## Checks, findings, and disposition

- **Exactly one operational-log client path.** CLI `log_gremlin` now constructs
  one `Gremlin`, opens its log, and uses `LineFollower`; it never connects to the
  daemon. TUI `/log` constructs `daemon_client::LogFollow`. Removed session APIs,
  request special cases, offsets, bus `LogLine` rendering, socket frame handling,
  frame classification and their removed-behavior tests are actually deleted.
  No renamed adapter, conditional old path, subscription fallback or feature
  switch was found. The earlier audit's outstanding main-command migration is
  now fixed.
- **Boundaries.** Gremlin accessors are thin uncached calls/conversions. The
  owned `GremlinBlobReader` exposes only `Read + Seek`, with no public inner
  handle or other escape hatch. No log-specific store methods were added.
  `LineFollower` production imports are exclusively `std::io`; it knows no run,
  status, store, bus or timer. TUI types contain no Gremlin/blob/follower/file
  handles; its event-loop-local `LogFollow` is the sole owner.
- **Completion and ownership.** The TUI timer drives the owner every 200 ms;
  it renders only returned text. The owner checks `is_finished` before reading,
  emits the terminal line once, and its ended guard performs no further I/O.
  Liveness is not inferred from lifecycle events. New commands, dismissal,
  navigation and loop exit drop the owner. `following_log` remains the selected
  view identity after completion until dismissal; it is not used to infer run
  liveness. CLI checks completion before the final read and exits terminal
  follow using the recorded exit code. There are no stable-length checks,
  completion retries, extra drain loops or bus-status caches.
- **Truncation contract.** A truncation result resets the generic follower and
  the owner renders the marker. If completion is already observed on that same
  tick, the specified check/read/end sequence still ends immediately. This is
  not an append-only run-log scenario; no extra final-drain loop or daemon
  workaround was added. Generic truncation and subsequent reads are tested.
- **Errors.** Missing blobs only retry opening on a later owner tick. Other
  start errors reach the TUI's single error-line renderer; tick errors emit one
  error line and end. No swallowed errors or socket fallback was found.
- **Daemon scope.** Production changes are private blob-constant replacements
  and the explicit session forwarder filter. Writer, relay, debug subscriber,
  stream-event classification and explicit watch attachments remain unchanged.
  The socket regression verifies that lifecycle frames still arrive while an
  earlier same-run log event does not.
- **Suspicious vocabulary/suppressions.** Scanned every changed/new file for
  `legacy|compat|fallback|shim|old_|deprecated|todo|fixme|hack|xxx`. Hits are
  unrelated existing state/watch/chat/rendering behavior, or documentation
  explicitly rejecting a fallback. No new compatibility branch, dead-code
  suppression or other `#[allow(...)]` was added.
- **Literal greps.** The old-path grep has no operational-log matches. Its one
  incidental match is the pre-existing CLI subcommand-name list containing
  `"log"`. The store-boundary grep is empty in daemon_client; in tui its only
  matches are an existing chat-prefetch rustdoc link to `FileSystemStateStore`
  and two unrelated `"finished"` screen test fixtures. These are not store
  access, finished-marker inference or log paths. They were not cosmetically
  renamed to manufacture an empty grep. `log_follow_handle` and
  `open_log_async` are absent from TUI code.
- **Docs.** Removed stale bus-cut log-follow claims; documented run-owned writer,
  typed accessors and client ownership with references to the existing marker
  guarantee. The requested design path was absent from this checkout; its new
  record marks only step 0 done, without reconstructing later steps.

## Size and public surface

CLI tracked changes: **125 added / 279 removed**. New files add **572 lines**:
`line_follower.rs` 193, `log_follow.rs` 138, integration `tests/log.rs` 241.
Total CLI change: **697 added / 279 removed**, net **+418**. Excluding the two
new helper modules and their tests, existing CLI code/docs shrink by **154
lines**; the additional 241-line integration tests are explicitly requested.
There is no unexplained increase outside the planned helpers/tests.

Every new public item is planned:

- `Gremlin::{open_log, is_finished, exit_code}`.
- `GremlinBlobReader` and its crate-root re-export.
- `LineFollower`, its `new`, `tail`, `read_new`, `position`, and client re-export.
- `ReadNew` (`Lines`, `Truncated`) and client re-export.
- `LogFollow`, its `start`, `tick`, and client re-export.
- `CommandResult::FollowLog` variant within the existing public command enum.

The two blob constants and the reader tuple field are crate-private. No new
public store API or unplanned public surface was found.

## Verified commands and behavior

- `make check`: passed formatting, all-target clippy and cargo check.
- `make test`: passed 1,874 gremlins library tests and 49 landscape tests.
- `make test-cli`: passed 522 unit tests (one existing ignored), plus all
  integration tests, including the new daemonless log command test.
- `make build RUSTFLAGS='-W dead_code -W unused'`: passed. No new warnings;
  the only warnings are three existing unused arms of the `delegate` macro
  in state.rs, untouched by this implementation. No suppression was added.
- `git diff --check`: passed.
- Generic follower tests verify tail/follow, partial lines, truncation,
  chunk-spanning/lossy text and exactly-once ordered delivery of 100,000 lines.
- The owner subprocess test verifies missing-log retry, live exactly-once lines,
  partial completion, terminal final drain, finished tail, and no output after
  completion, without a daemon.
- The CLI integration test launches a real deterministic exec run with the
  cmd/true test model, waits for completion and daemon shutdown, holds its
  exclusive daemon lock, then proves `gremlins log` succeeds and stdout matches
  the persisted log byte-for-byte.

- A live Unix PTY integration test verifies terminal follow emits output while
  the producer is running, stays attached, drains the final output byte-for-byte,
  stops automatically, and propagates the recorded nonzero exit code.
- An actual TUI PTY session in an isolated sandbox followed a gated live run via
  `/log run-dddb`. All five persisted log lines appeared exactly once, followed
  by exactly one `[run finished (exit 0)]`. Another second of timer ticks added
  no completion line; no stop/dismiss command was sent. The TUI remained open.

The final integration additions were reviewed after their passing `make check`
and `make test-cli` runs. They add test coverage, not another client log path.
No source correction was necessary in the final audit.
