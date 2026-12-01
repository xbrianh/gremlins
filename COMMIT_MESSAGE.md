Move TUI query reads to typed store accessors

Read initial listings, resyncs, /ls and /info off the UI thread without daemon
query requests. Add typed RunUsage and preserve terminal usage repair, watch
cleanup, table formatting and target-scoped output.

Delete SessionRequest::{List, Status, Info, Definition}, the corresponding
typed_socket_operation arms, upsert_run_from_ls, parse_resync_runs and
format_ls_response. The daemon ls, status, info and definition ops still exist;
CliStatus, watch subscriptions and session chat remain unchanged.

Reject stale initial snapshots and refresh initial metadata from a current
listing. Surface blocking store-read panics without pruning runs. Use checked
turn-count conversions and document preservation of unavailable last-turn data.
Keep persisted fixture serialization in library test support and test table
formatting with explicit unconstrained and narrow widths.

Validation: make fmt, cargo check --workspace --all-targets, make clippy.
Full make check and make test are reserved for the dedicated verify stage.
