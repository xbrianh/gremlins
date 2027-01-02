# TUI Module — AGENTS.md

Terminal UI for the `gremlins` CLI. Uses **ratatui** and **crossterm** on the main terminal screen, not an alternate screen. Overflow is promoted to terminal scrollback.

## File Map

| File | Role |
|------|------|
| `mod.rs` | Entry point, event loop, conversation selection, operation tasks, and receipt routing. |
| `app.rs` | Application state: runs, selected target, watch highlight, composer, history, and cursor; no widget ownership. |
| `app/conversations.rs` | Per-conversation execution ownership, pending submissions, receipts, and session-chat turn identity. |
| `app/lifecycle.rs` | Exact-invocation live execution membership from lifecycle boundaries. |
| `background.rs` | Session-chat background jobs, counts, replies, and wake state. |
| `bus_events.rs` | Run/stage lifecycle and pipeline state updates from bus records. |
| `session_chat_events.rs` | Session-chat identity migration and turn-tagged presentation routing. |
| `protocol.rs` | Stream-frame classification and record invocation identity `(run, stage, stage_run_id)`. |
| `screen.rs` | `LiveArea`, typed `Scene`/`ScreenView`, terminal lifecycle, per-target render state, and `RunsView`. |
| `screen_app.rs` | Application-to-render adapter and conversation transitions. |
| `render_context.rs` | Render inputs, conversation targets, identities, and live execution views. |
| `stage_tree.rs`, `stage_tree/` | Saved-definition stage tree, execution/task rows, refreshes, usage, and tree rendering. |
| `stream_pane.rs` | Watch output formatting and bounded stream-pane state. |
| `watch_log.rs` | Store-backed Watch log reads, selection, and follow lifecycle. |
| `watch_seed.rs` | Persisted active-invocation discovery and stale-read rejection. |
| `store_queries.rs` | Background store queries and status refresh coordination. |
| `widgets/mod.rs` | `LiveAreaWidget` interface and widget exports. |
| `widgets/layout.rs` | Shared recursive measurement, allocation, and overflow engine. |
| `widgets/transcript.rs`, `widgets/streaming.rs`, `widgets/lines.rs` | Transcript FIFO, embedded live-tool slots, and styled line/wrapping helpers. |
| `widgets/input_bar.rs`, `widgets/info_bar.rs`, `widgets/queued.rs` | Composer, status, and queued-submission rows. |
| `widgets/command_tooltip.rs` | Slash-command and skill tooltip rendering. |
| `widgets/test_support.rs` | Shared widget test helpers. |
| `reasoning_band.rs` | Display-only reasoning band, activity, timers, and completion totals. |
| `buffer.rs` | Styled FIFO and wrapping helpers. |
| `markdown.rs` | Markdown-to-ratatui rendering. |
| `commands.rs` | Pure slash-command dispatch and help text. |
| `completion.rs` | Slash-command, skill, and filepath completion state. |
| `editor.rs` | External editor integration with terminal-reader suspension and draft recovery. |
| `input_buffer.rs` | Composer text and substitutions; not a daemon transport. |
| `chat_context.rs`, `chat_prefetch.rs` | Context assembly and bounded background context collection. |
| `motif.rs`, `text.rs`, `theme.rs` | Visual motifs, text helpers, and theme styles. |
| `identity_tests.rs` | Pure state/render tests for identity migration, turn isolation, and parked conversation state. |
| `attachment_replay_tests.rs`, `background_lifecycle_tests.rs`, `chat_batch_tests.rs`, `home_usage_tests.rs` | Attachment replay, background lifecycle, chat batching, and HOME usage coverage. |
| `task_tests.rs`, `tool_status_tests.rs` | Task presentation and tool-result styling coverage. |
| `watch_motion_tests.rs`, `watch_reconnect_tests.rs`, `watch_tree_tests.rs`, `watch_usage_tests.rs` | Watch navigation, reconnect, tree selection, and usage coverage. |
| `../daemon_client/` | `DaemonSession`: owns all daemon sockets, subscriptions, live-only reconnect, and exact-input bindings. |

## Architecture

```
run()
 ├─ Reject non-TTY stdout; initialize configuration
 ├─ Initialize LiveArea (main screen, raw mode, cursor lifecycle)
 ├─ Save real stderr and redirect diagnostics to tui.log
 └─ run_app()
      ├─ DaemonSession::connect(true)
      ├─ take_events() → one SessionEvent receiver (notifications and Request replies)
      ├─ Crossterm reader → terminal input channel
      ├─ Initialize App and install reserved chat_run_id; start store status snapshot
      ├─ Compose → commit overflow → draw
      ├─ Select over terminal input, SessionEvent, local reads, and redraw ticks
      │    └─ On non-HOME attachment or inline follow: open_watch_async_with_replay(tag, corr: CorrId, n) → subscription ID
      └─ Close session on success or error; restore terminal/stderr
```

`daemon_client::DaemonSession` is the TUI's transport boundary. Do not add socket readers, request queues, native-input handles, or replay logic inside the TUI. Use its API:

- `request_async(tag: Value, operation: SessionRequest)` dispatches control and session operations. Replies arrive as `SessionEvent::Request { tag, result }` on the receiver returned by `take_events()`; the event loop routes them by `tag["kind"]`.
- Use `SessionRequest::Input { execution, command }` for exact execution commands and corrections, `SessionRequest::Chat { request }` for a boxed `Future<Output = Value> + Send`, and `SessionRequest::Clear` to retire and replace session chat. Exact-input binding is lazy and session-owned; chat dispatch captures the session epoch before awaiting enrichment.
- The TUI collects message prefetch and repository context off the event loop under one five-second budget, and submits project root, operator environment, and the full active skills array (including empty). Collection failures omit enrichment, not the prompt.
- `open_watch_async_with_replay(tag: Value, corr: CorrId, n: usize)` returns a subscription ID immediately and reports opening through `SessionEvent::SubscriptionOpened`. `corr` selects the watched records and `n` bounds replay. The awaited `open_watch(corr: CorrId)` API also exists, but the TUI uses the replay variant. Close subscriptions with `close_subscription(id: u64)`.
- `chat_run_id()` returns the authoritative session-chat run identity; `reserve_chat_turn()` reserves a turn identity before submission.
- `release_input(execution: Execution)` releases the session-owned exact-input binding in input-operation order.
- `close()` releases owned transports; closing is idempotent.

### One daemon event stream

`take_events()` is called once. Daemon notifications and operation replies share that receiver:

| `SessionEvent` payload | UI handling |
|------------------------|-------------|
| `Bus(LogRecord)` | Update run/stage lifecycle and pipeline state. |
| `Chat(ChatEvent)` | Apply session-chat display events to their owning turn and target, even when another conversation is selected. |
| `Raw(Value)` | Handle raw protocol notifications, including authoritative session-chat identity acknowledgments. |
| `Subscription { id: u64, frames: Vec<Value> }` | Route each nonempty, delivery-ordered batch to its owning watch subscription; reject stale IDs. |
| `SubscriptionCompleted { id: u64 }` | Close seed discovery, complete the matching follow, and release the subscription. |
| `SubscriptionOpened { id: u64, tag: Value, result: Result<(), String> }` | Start watch-seed discovery on success and update the matching attachment or inline-follow lifecycle; surface opening errors. |
| `Request { tag: Value, result: Result<Value, String> }` | Dispatch chat, model, reset, background, cancel, socket, delivery, and control replies by tag kind. |

There are no separate daemon bus, raw, chat, watch, or delivery receivers in the UI. Local read-result channels carry only store reads (including status refreshes), watch-log reads, and skill discovery. Completed daemon operations, model queries, resets, and command receipts arrive as tagged `SessionEvent::Request` replies on the single daemon event stream. Command receipts remain distinct from bus output.

HOME shows eligible records from its own run’s log in order from the start of the run, whether selected or parked. The daemon client owns one reader, delivers through `SessionEvent::Chat`, and waits for queue room without dropping records or slowing the agent. The TUI knows neither the reader nor its storage.

Watch is separate from HOME and may skip events. Watch subscriptions carry lifecycle and status only. The daemon client owns reconnect and visible lagged, reconnecting, and reconnected notices. The TUI applies lifecycle boundaries immediately, without sequence cuts or replay state. The inline stream pane shows the selected stage's output, read from the run log by `watch_log.rs` (not from live record frames). Subscription IDs reject stale frames without coupling output to input ownership. `watch_seed.rs` discovers persisted active invocations on opening and reconnect; request generations reject stale reads, and boundaries received during a read win over its snapshot.

### Typed chat enrichment

`chat_prefetch.rs` captures one `ChatPrefetchReader` for each gremlin-ID matcher
and requests typed `ChatAttemptSummary` values. Core owns attempt selection,
state validation, and bail-detail reads; the TUI must not scan attempt directories
or decode persisted state/bail JSON. The TUI owns presentation: message matching,
deduplication, candidate limits, deadlines, summary formatting, and byte budgets.
Keep enrichment in the existing background collection boundary; missing summaries
silently omit candidates. Matcher tests use the fixed no-argument
`gremlins::store_test_support` seeders, not TUI-owned storage fixtures.

### Store-backed Watch queries

`store_queries.rs` opens one `GremlinView::from(id)` per saved-definition/history
or reconnect query. Reuse that view for `definition_snapshot`, `parallel_tries`,
and `open_log`, including inside `scan_watch_records`, so all reads stay on the
same resolved attempt. Standalone parallel-tries refreshes, `/info`, usage reads
(including `read_watch_usage`), and persisted active-invocation seeds also use
`GremlinView`, never a writable `Gremlin` handle. Keep these reads in their
existing `spawn_blocking` / `store_read` boundaries. Usage retains ledger revisions
and exact row scopes; seed generations reject stale reads and live boundaries win.
History log scans are best-effort after loading the saved definition; reconnect
scan failures are surfaced through `WatchBoundaries`. Seed read failures silently
complete the discovery window; usage failures preserve existing totals.

### Store-backed log follow

`/log <id>` is an unfiltered log view; it accepts no correlation flags.
For filtered history use CLI `gremlins log RUN --corr 'r:RUN:s:inspect'`
(the `inspect` stage subtree). `/log <id>` starts
`daemon_client::LogFollow`, owned locally by the event loop.
It opens the run once with `GremlinView::from(id)` and uses its typed `open_log`,
`is_finished`, and `exit_code` accessors for tailing and appended lines.
The TUI only renders returned lines and ending status: it never opens a log
subscription, store, blob, or file handle. The 200 ms redraw tick drives follow;
completion comes only from checkpoint `finished: true` through `is_finished`, not
lifecycle events. A new command or leaving the view drops the owner and closes
the reader. Completion or a read error also drops the owner and disables its
timer without dismissing the selected transcript. Missed ticks are skipped,
and starting a follow resets the timer. Following stays on the opened attempt;
reissuing `/log` selects the latest attempt after a resume.

## Conversation and Input Rules

In the whole-run view, each invocation’s settled lines move into the run’s transcript in arrival order, and only unsettled lines and live calls stay per invocation.

- **Selection is passive.** Watch → Up/Down → Enter selects a conversation. When the run list is wide enough, it previews the highlighted run's whole-run output to the right, read from the run log like the follow pane; this opens no follow and grants no input authority. Ctrl-O opens/closes the selected run's inline follow: its stage tree replaces the run table, with pending/running/done status and a ▶ on the deepest running stage. Direct fork children appear beneath their parallel stage without expanding their stages. While following, Up/Down moves a path-stable stage cursor, independently of the running marker; without a follow it moves between runs. The inline stream is stage-scoped from the run log: a stage cursor selects that stage subtree, while the root selects the whole run (`(all)`). Esc closes the pane first. On Watch, Ctrl-W closes an open inline follow, opens the highlighted run when no follow is open, or returns to chat when no run is highlighted. Neither the cursor nor the pane changes input routing or sends run controls.
- **Saved definitions own tree structure.** Load only the run's saved `definition.json`, never a current pipeline definition or a structure inferred from live events. While loading, retain a root-only tree; on failure, retain the root and show a visible definition-load error. Do not append synthetic live invocation leaves, including on loading or failure. `StageTree` owns structural membership checks. After a successful load, `StageTree` ignores valid same-run stage boundaries whose full stage path is absent from the saved definition. It warns with the run and path only on the first such boundary per tree. Live discovery still updates execution state; it does not define tree membership.
- **Watch discovery preserves run ownership.** The overview paints one terminal line per run, never invocation sublines. Ownership follows the nearest listed run, including session chat. Owned children discovered before their listing arrives wait for that listing; do not expose them as synthetic invocation leaves or orphan aggregates. Truly unowned live sources appear once each as temporary running aggregates with unavailable metadata and metrics; these do not enter the listing or become ancestors. Their follow uses the same saved-definition loading and failure rules.
- **Watch Enter uses the visible cursor.** Without a follow, Enter opens the highlighted run aggregate (reusing session chat for its row). Expand a run with Ctrl-O/Ctrl-W to select exact invocations in its tree. While following, only the cursor in the tree matching the followed run is used: the root opens that aggregate run (reusing session chat for its root). An agent or exec stage with exactly one recorded execution at that exact path opens that invocation, including after completion. Multiple executions appear as individually selectable numbered rows; the stage row itself is inert. Zero-execution stages and all other stage types, Task rows, and child rows are inert. Enter never picks a descendant, latest attempt, or running sibling. A missing or mismatched tree or missing cursor row is also inert: Watch, its follow, and the conversation remain unchanged. Resolve a valid target before closing the follow and selecting passively; opening output grants no new input authorization.
- **Targets are identities.** `Target::Run` aggregates a run's invocations; `Target::Invocation` selects one exact `stage_run_id`. Exact viewers reject siblings and never follow a replacement merely because the stage name matches.
- **Session chat remains background-owned.** Its daemon-client reader is independent of the selected-target watch. Returning through Watch Enter reuses session chat rather than opening duplicate output readers.
- **Output is not input capability.** Tagged agent events may identify an execution and enable the composer as a UI hint. `SessionRequest::Input` dispatch still validates the exact execution; stale executions, unsupported backends, and competing controllers can reject binding.
- **No correction fallback.** Selected-agent text corrects its exact execution, never an untargeted session-chat prompt or a replacement execution. Exec stages are read-only.
- **Receipts belong to submissions.** Track their originating target/execution. Until its receipt arrives, a submission shows as a `queued:` row above the composer of its originating target. That row is live UI, not transcript history. A late receipt must not clear another execution's draft or a newer draft on the same target. Rejections recover text in the originating transcript and require explicit retry.
- **Leaving is not control.** Closing a passive subscription or switching conversations sends no pause, resume, cancel, or message command.

### Session-chat identity and reset

Session creation reserves a nonempty `chat_run_id`, distinct from `session_id`. Install it before waiting for a run snapshot or `TurnStarted`. Authoritative enqueue acknowledgments can migrate that identity before display events arrive, without stealing selection from another conversation.

The session rejects retired identity acknowledgments before publishing them; the TUI installs their nonempty turn identity without tracking session generations. Turn-tagged events must match the active turn before mutating execution ownership, transcript, or completion state. The reader is installed before prompts and background wakes; later prompts and same-run acknowledgments reuse it. On identity replacement, old delivery stops before the identity event, and the new run starts from its beginning. Clear, retirement, and close stop delivery even when the event queue is full.

Reset is allowed only on the session-chat aggregate, not an invocation of that run, and only when recreation is not already pending. Retire old turn state, clear its UI state, and block submissions while replacement is pending. A late successful reset installs the new reservation but selects it only if the old session-chat target is still selected. Errors belong to the old target, never the currently selected conversation.

### Session background jobs

`/bg` lists running session-chat jobs plus a count of finished ones;
`/bg all` lists every job. `/bg <id>` reads output; `/bg stop <id>`
stops a job. IDs may be full or unique prefixes, not `bash://` or `task://` URIs.
These commands always address session chat, not the selected run. `background.rs`
uses the session-only `background` op with `action: list/output/stop` through
`DaemonSession`; results belong to the session-chat transcript.

List JSON contains `jobs` rows with `id`, `kind` (`bash` or `task`), `label`
(the command, or Task kind plus the first 80 prompt characters), `state`, and
numeric `duration_secs`. Both kinds can be `running` or `stopped`; Bash also
has `exit N` / `killed`, and Task has `done` / `failed`. The info-bar count
counts only `running` rows from an authoritative list; never increment/decrement
it from events. Refresh at startup, on `JobStarted`/`JobExited`,
and after clear/replacement.
Clear resets the count. Request generations keep stale lists from updating the
count without suppressing explicit `/bg` transcript replies for the current run.
Captured chat run identity rejects retired-run events/replies; replies during
reset must not mutate the new session's count or transcript.

Background lifecycle events are run-level and turnless; they do not directly
start model turns. Route them before
turn gating, only for the current chat run, even while another conversation is
selected. They add notices and request refreshes without changing active-turn
ownership or completing a turn. Current-run exits (except `stopped`) mark one coalesced wake due;
when session chat becomes idle the event loop submits `chat` with `wake: true`
through the shared enriched prompt path. Wakes never consume composer text or
history. The transcript shows the exact prompt `background jobs finished`,
not operator input sent to the daemon. `started: false` removes that label and
retires only the matching tentative UI turn back to idle, without touching
earlier transcript or drafts.
Interrupts hold automatic wakes until an explicit operator prompt; `/clear`
drops both due and held wake state. Session chat owns Bash and Task jobs;
headless and nested Task runtimes cannot start session-owned background jobs.

### Slash completion

Typing `/` automatically opens a panel of matching command and skill names with argument hints and descriptions. Tab cycles forward through names and highlights the current choice; Shift+Tab cycles backward. Preserve existing filepath completion. Once arguments are entered, retain the command or skill's argument tooltip.

Esc consumes only the panel dismissal: preserve the draft and do not interrupt execution. Keep the panel hidden until the first word changes; a second Esc follows normal handling.

### Controls

`/pause` pauses; `/step` and `/continue` single-step one turn. Bare `/resume-execution` resumes autonomous execution. Selected `/quit` also resumes; `/quit <reason>` and `/bail <reason>` bail with that reason. Outside a selected execution, `/quit` exits the TUI.

## Rendering

- `LiveArea` owns a typed scene and per-target render state. Conversation switches preserve transcripts, drafts, status, and model state.
- Main-screen rendering uses diff-driven double buffering. `invalidate()` forces a repaint. Fatal errors restore terminal and real stderr before reporting visibly and returning a nonzero result.
- The shared layout pipeline is `finalize → measure → allocate → drain overflow → paint`. Width travels down and desired height travels up. Type erasure is per-frame, not long-lived widget ownership.
- Chat layout is the main transcript, main reasoning band, then each invocation's `RenderTargetState` transcript and active reasoning band, followed by the finished invocation reasoning band that ended last (only when no invocation band is active), queued submissions, input bar, and info bar. The main and invocation transcript FIFOs all participate in layout and scrollback overflow. Reasoning bands participate in row allocation but never produce scrollback; queued rows, input and info bars stay pinned.
- The slash-completion panel and argument tooltip are painted over the transcript, not allocated layout rows. They never enter the transcript FIFO or cause scrollback; showing, cycling, and hiding them must not drain transcript content.
- Within each transcript, prompt, response, system, and committed tool blocks share one styled FIFO. Model text is sealed before a new tool appears, preserving arrival order.
- Transcript prompts use a gold `» ` glyph (`prompt_glyph`) and regular-weight `prompt_text` on a warm tinted background band. Later prompt lines have a two-cell indent without a repeated glyph or left-edge bar; Markdown retains its own styling. The band, including its trailing fill, survives wrapping and scrollback. Turn starts and finishes add no decorative separator rules; Markdown thematic breaks remain unchanged.
- Live tool titles reserve wrapped rows immediately, even without output: chrome gold `◆ ` and upright theme text. Routed call IDs own independent slots; Task progress updates that same title with stats. Live output is display-only, tail-anchored, capped, and ANSI-stripped.
- All tools use the same completed commit path, including title-only tools: `◇ ` and italic titles, danger-coloured when the required `ToolResult.status.is_unsuccessful()` is true, otherwise subtle grey, retaining a short body tail. Both session chat and selected execution pass the decoded typed status; never infer failure from output text or JSON fields. The committed FIFO and terminal scrollback retain this colour. Live styling never enters the FIFO or scrollback; finishing one call leaves active siblings unchanged.
- HOME turn blocks have one blank boundary row: prompt, prose sections, and completed tools with displayed bodies. Adjacent completed title-only calls share a compact block, including reconciled calls. Titles stay against their bodies; existing boundary whitespace counts toward separation, and paragraph/literal blanks remain intact. No outer padding or decorative turn rules are added.
- Each live call is a separate block, even before output. Live gaps are layout-only and disappear with their calls. Measurement, overflow, and painting share the row budget: gaps yield before FIFO content or live titles, preserving the FIFO floor and tool caps. Response boundary rows participate in drain accounting so reflow never replays them.
- Reasoning uses separate display-only bands above queued submissions and input. Neither their headers nor their bodies enter transcript FIFOs or terminal scrollback. Callers report timestamped events; the band owns activity, timers, animation, exact `TurnComplete.invocation_totals` and character-based estimates between model calls. Completion clears the body and freezes the header until the next turn starts. Explicit retirement resets the band to idle.
- Watch uses `Screen::Runs` / `RunsView` with an optional inline stream. It occludes the composer and never commits watch content to chat scrollback. The info bar still identifies the selected conversation, not the highlighted row.
- Historical Watch tool previews and `turn_complete` call titles use `widgets::completed_tool_line`: a `◇ ` prefix and italic title, both danger-coloured for unsuccessful `ToolResult` statuses and otherwise subtle grey. `turn_complete` titles have no result status and remain grey. Previews still show only the first output line; turn titles retain the full call text. Tool bodies and non-tool status glyphs are unchanged.

## Extending the TUI

### Slash commands

1. Describe the command once in the table in `commands.rs`: its name, forms, arguments, summaries, and when each form applies. Help, usage errors, and completion names come from that table.
2. Add/reuse a `CommandResult` variant and update `dispatch()` in `commands.rs`.
3. Handle it in `mod.rs` using `DaemonSession` for I/O, and update tests. Exact selected-execution controls are resolved before ordinary dispatch.

`/compact` immediately commits its command echo and `compacting…` before the
asynchronous session request. `format_socket_response` renders counts and
strategy, with a server-decision second line for local fallback. Keep no-op
responses separate from errors; do not display report JSON or signed blocks.

### Keybindings

1. Add a terminal-input match arm in `mod.rs`.
2. Respect history search, selected composer, and Chat/Runs screen gates.
3. Update help text and user-facing keybinding documentation.

### Chat events

1. Define the wire event and daemon forwarding behavior.
2. Convert it through the daemon client's `ChatEvent` presentation path.
3. Route it from `SessionEvent::Chat` and handle presentation in `session_chat_events.rs`.
4. Test identity/turn isolation without introducing UI-owned transport fixtures.

## Tests

Keep pure state and rendering coverage close to the implementation, including `identity_tests.rs`. The table-driven tool-result colour regression must route failed/succeeded records through session chat, selected execution, and inline Watch and inspect actual painted marker/title cells. Transport ordering, live-only reconnect, cancellation, and exact-input behavior belong in `daemon_client` tests. Persisted seed reconnect races and notice rendering belong in TUI tests. TUI end-to-end coverage exercises the single `SessionEvent` integration.

## Dependencies

- `ratatui` 0.30 and `crossterm` 0.29
- `pulldown-cmark` 0.13
- `tokio`, `serde_json`
- `gremlins` core configuration/executor types and `gremlins-magic-bus` event types
