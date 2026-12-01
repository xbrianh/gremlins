Read persisted queries through typed Gremlin accessors

Add typed status views, open-run listings, and authoritative committed-definition
reads. Share them between daemon handlers and the CLI; status, info, and ls no
longer connect to or start the daemon. Preserve output layouts and usage cells.

Persisted running runs without a finished marker now report running, not orphan.
No pid-based liveness checks or new orphan detection are introduced.

Hide Gremlin.state within the library, migrate cleanup and land to public APIs,
and expose artifact content for ephemeral Drag runs. Keep socket operations and
TUI queries intact.

Test terminal and running views, strict revision fallback, listing filters,
CLI output and socket independence, cleanup refusal, and land compatibility.
Validation: make check, make test, make test-cli, make build.
