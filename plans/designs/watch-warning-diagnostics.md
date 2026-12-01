# Watch warning diagnostics

## Step 0 — Store-backed log follow: done

Operational `/log <id>` and `gremlins log <id>` read the run's ordinary log
blob through `Gremlin::from(id)` and its typed `open_log()`, `is_finished()`
and `exit_code()` accessors. `LineFollower` implements generic byte tailing
and incremental reads; `daemon_client::LogFollow` owns the TUI follow while
the TUI only renders returned lines. Session broadcasts exclude `LogLine`.
The writer, debug subscriber, child-prefix relay, and explicitly opened watch
attachments remain unchanged. See `DESIGN.md`'s store-backed operational logs
section and its state-store finished-marker guarantee.

The daemon's explicit log operation remains for later deletion; clients no
longer use it. Watch/session-history work is separate from this completed step.

This design path was absent from the checkout when step 0 was implemented;
this record does not reconstruct or mark later design steps complete.
