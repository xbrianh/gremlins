# Gremlins — System Design

This document describes how the gremlins workflow system is put together: where
we use deterministic code, where we delegate to a model, how context flows (and
is deliberately *not* shared) between stages, and the cost model that follows
from those choices.

It is not a reference for individual modules — see the per-package `AGENTS.md`
files for that. It is the rationale you need to evaluate proposed changes
without re-deriving the trade-offs each time.

### The workflow language is unopinionated

Gremlins is an agentic *workflow language*, not a workflow. The Markdown gremlin definition (`.gremlin.md`)
is the program; the harness is only its runtime. The runtime supplies
mechanics — stage sequencing, resumption, worktrees, artifact plumbing, bail
bookkeeping, client construction — and keeps injected opinion to a minimum.
A stage's model sees the prompts the definition author declared, the artifacts
the definition passed through, and a thin harness system prompt that carries
essential tool/directory framing. Any major behavioral opinion (what to
re-check, how to communicate, when to bail) still belongs in the definition's
own prompt files — not the harness's.

> **Exception — current state:** The harness system prompt currently includes
> some opinionated guidance (e.g. delegation instructions). This is not ideal
> for a workflow language, but pragmatic for now. In the future, model-specific
> guidance will need to live in the harness system prompt; per-definition
> behavioral norms should move back into definition prompt files as the boundary
> firms up.

## 1. The shape of a gremlin

A gremlin is a sequence of **stages** executed by a thin orchestrator. The
sequence is described in a Markdown gremlin definition (`.gremlin.md`), such as
`.gremlins/local.gremlin.md` or `.gremlins/gh.gremlin.md`. Reusable stage
definitions live under `.gremlins/stages/`, for example
`.gremlins/stages/judged-implementation.gremlin.md`. Settings and provider configuration
remain YAML (`settings.yaml` and `providers.yaml`).

Markdown fits because prompts and commands make up most of a definition:
readers can write them without quoting or escaping, while headings expose the
stage structure.

Reusable recipes in `.gremlins/stages/` provide compile-time composition:
`# @use name` inserts their stages in place. Recipe headers declare typed
options. See `crates/gremlins/src/clients/mischief_dsl.md` for the full rules.

A typical definition looks like this:

```markdown
---
description: Plans and implements a change. Use for a scoped development task.
---

# @agent plan

Read the task and relevant code, then outline the implementation.

# @agent implement

Implement the change and run the relevant checks.
```

Each stage is one of two kinds:

- **Deterministic stages** are Rust code in the `stages/` module. They run shell
  commands, talk to `gh`, manage worktrees, parse JSON, wait on CI. They do not
  invoke a model. Examples: `exec`, `loop`, `parallel`, `sequence`.
- **Agentic stages** invoke the agent loop in `clients/agent_loop.rs` through a
  backend provider (`openai`, `chatgpt`, `xai`, `openrouter`, `anthropic`,
  `foundry`, `copilot`). They receive a prompt
  assembled from definition-declared prompt files, run to completion, and produce
  an artifact on disk (a markdown file, a commit, a PR comment). Examples:
  `plan`, `implement`, `judge`, `review-one`, `address-plan`,
  `github-reply-to-reviews`. Most
  agentic stages invoke the model exactly once; the two self-healing stages
  described in §2.2 are the exception.

The executor (the run loop in the `gremlins` crate) is responsible for
sequencing, `--resume-from <stage>` semantics, and SIGINT/SIGTERM reaping of
live agent subprocesses. It is *not* responsible for any decision the model
could plausibly make better.

## 2. Determinism and agency

Gremlins run unattended — sometimes overnight, sometimes in chains of a
dozen. The system has to be robust against model misbehavior, transient
infrastructure failures, and operator interruption. That shapes where we
allow agency and where we refuse to.

**Use deterministic code for:**

- The sequence itself. The Markdown definition is the contract; stages do not get
  to decide what runs next. This is what makes resumption,
  rescue-after-bail, and chained-boss workflows tractable — the operator
  always knows what stage a gremlin is in, and what comes after, by reading
  one file.
- Anything observed by another process. Stage names, bail classes, and the
  marker-protocol bail reasons are byte-stable strings. They are written to
  `state.json` and read by the launcher, the fleet manager, the rescue
  protocol, and shell hooks. A model rewording any of these would silently
  break cross-process consumers, so they live in byte-stable convention
  strings and structured definition configuration rather than in prompts.
- Filesystem and git mechanics. Worktree creation, branch handling, commit
  authorship, PR opening — these are deterministic helpers. The model writes
  *content* (a commit message, a plan, a code change) but does not run `git`
  itself.
- Bookkeeping. Stage info is projected from the execution cursor. Gremlin owns
  stage-error record policy in private `gremlin/stage_errors.rs`; state supplies
  physical storage operations only. Best-effort stage/bail bookkeeping must not
  crash a running gremlin; persisted records remain interpretable by rescue.

**Delegate to a model for:**

- Reading code and forming a plan from an issue or a free-text prompt.
- Making the code change.
- Reviewing a diff against a lens.
- Deciding which review findings are worth addressing and editing the code
  accordingly.
- Writing a commit message, a PR description, or a reply to a reviewer
  comment.
- Chain-step decisions: the handoff agent (invoked via the `handoff` recipe)
  decides whether a boss chain is done, and if not, what the next child
  should plan.

The dividing line is consistent: **the model produces content; deterministic
code moves it around.** A stage that needed a model to decide *whether to run*
would be a sign the definition was modeled wrong.

### 2.1 Why a Markdown definition rather than an agent loop

We could build this as a single long-lived agent that reads tools, makes
decisions, and produces a PR — and we considered it. We don't, for three
reasons:

1. **Resumability.** A definition with named stages and a `state.json` cursor
   can be resumed from any stage by an operator or a rescue script. A
   single agent loop has no equivalent — its "stage" is whatever its context
   says it is.
2. **Observability.** Stage transitions are logged events that downstream
   tools (`gremlins` status, `fleet/`, the session-summary hook) consume.
   An agent loop's progress is opaque without parsing its transcript.
3. **Cost predictability.** Each stage has a bounded prompt and a bounded
   workspace; per-stage cost is roughly stable for the one-shot stages
   (and bounded by `--test-max-attempts` for the self-healing two). An
   agent loop's cost is a function of how long it stays interested,
   which is not a property we want to discover in production.

The definition is the deterministic skeleton; agency is intentionally confined
to one stage at a time.

### 2.2 Self-healing stages

Two stages — `verify` and `wait-ci` — embed an agent retry loop inside the
stage body. They run a deterministic check (a test command, a CI status
poll), and on failure invoke a fixer agent against the failure output, then
re-run the check. Up to `--test-max-attempts` iterations per stage call.

This is a deliberate exception to the "one agent invocation per stage"
shape implied above. The justification is that the artifact these stages
produce is *the green check itself*: the loop's exit condition is a
deterministic re-run, the number of fix attempts isn't known up front, and
from the outside the stage still either produces its artifact or bails.
Splitting the loop across definition stages would require either loop
semantics in the Markdown definition or unrolled stages
that decide whether to skip — which §2 explicitly forbids.

The cost of this exception:

- §6's "per-stage cost is roughly stable" does not hold for these two.
  Cost scales with the number of fix attempts and the size of the
  accumulated check output. Per-attempt agent output is in the run log,
  with check output in the session directory (`verify-attempt-N.log`)
  so post-hoc cost analysis can resolve a loopy stage from a one-shot
  one; the per-stage token totals cannot.
- A self-healing stage is the one place where an agent invocation sees
  content the *same stage* produced earlier — the failing check output
  following its own fix. The isolation rules in §3 still hold across
  stages; they bend within these two.

We accept the exception because the alternatives are worse and the set
is closed: exactly two stages, both deterministic-check-plus-fixer, and
we don't expect a third.

### 2.3 Bail as a control-flow channel

A stage halts the definition by returning a bail error. Gremlin separately owns
persistent stage-error recording in private `gremlin/stage_errors.rs`, using
`bail_{attempt}.json` with `class`, `detail` and `ts`.

Detection and persistence serve different jobs:

- **Agent bail** is detected when the agent loop's output contains a
  `BAIL: <class>: <detail>` marker. The agent stage in
  `stages/agent.rs` parses this marker, extracts the `bail_class` (one of
  `reviewer_requested_changes`, `security`, `secrets`, `other`), and
  propagates the error up to halt the definition.
- **Gremlin's record policy** records a *structured*, *persistent* halt reason
  in `bail_{attempt}.json`. Both `class` and `detail` (a one-line human note)
  live in that file after the process exits. Exec stages can also trigger
  bail by writing to `artifact://bail`.

The persistence is the point. `bail_class` is read by the rescue
protocol (§5.3), the fleet manager, the boss recovery table, and shell
hooks — exactly the cross-process consumers §2 says we serve with
byte-stable strings rather than prose. A returned error tells a human; a
persisted structured record also tells a *script*. Recording does not itself
halt execution; the error does. The record outlives the error.

Current-attempt recording and status lookup check `state.json` presence, then
read a fresh checkpoint. A literal nonempty string or any JSON number (including
`0`) selects the suffix; missing, null, empty strings and other types select
nothing. Recording is best-effort, requires a nonempty class, and publishes only
if absent (first writer wins). Status reads are best-effort, treating storage or
decode failures as no record. Resume instead uses a strict read with the explicit
suffix selected from its planning snapshot: a missing record is allowed, while
storage and decode errors propagate. Records retain their JSON values without
coercing fields to strings.

Only confirmed publication of a reused stage-attempt transition authorizes
clearing that exact bail, once and before dispatch. Fresh attempts never clear
bails. Replacement and deletion are separate operations; cleanup remains
best-effort. Gremlin owns selection, record meaning and retirement policy;
state provides physical checkpoint/blob reads, first-writer publication and
idempotent deletion, not stage-error operations.

When a stage returns `RunError::Bail`, Gremlin's `run_announced_stage` emits
the bail event with the full reason and returns the error unchanged. Its
`execute_run` loop explicitly catches that bail before the generic error arm,
attempts to record class `other` with the reason truncated to at most 200 UTF-8
bytes, and returns `Ok(RunCompletion::Bail)` without dispatching another stage.
This best-effort recording neither replaces an earlier winner nor determines
the execution outcome: a collision or failed write still yields bail completion.
In parallel, a reported child that bailed counts as a stage failure for the
parent's error policy, not a bail to collect and re-raise; parallel group policy
determines whether that failure reaches the parent.

## 3. Context management

Context is the central design constraint. The cheapest, most reliable, and
most reproducible run is the one where each agent gets exactly the
information it needs and nothing else. We push hard on this.

### 3.1 Stages do not share an in-memory context

Every agentic stage starts a **fresh agent loop** with a **fresh model
context** via the backend trait. There is no shared context store, no in-memory
history threaded between stages, no rolling summary. When `address-code` runs
after `review-code`, it does not inherit anything from the review process —
it gets the same starting context any cold invocation would, plus the
artifacts the review wrote to disk.

This is a deliberate constraint, not an oversight:

- It bounds the per-stage prompt to something we can reason about.
- It makes stages independently testable — a stage's behavior is a function
  of its prompt and the worktree, not of a hidden history.
- It forces communication between stages to go through **artifacts** —
  files that are also useful to the operator: `plan.md`,
  `review-code-*.md`, the commit itself, the PR description.
- It makes `--resume-from <stage>` semantically clean. Resuming from
  `address-code` means re-running `address-code` with whatever artifacts
  exist on disk; there is no "but the previous run's reviewer was thinking
  about X" hidden state to recover.

### 3.2 Prompts are composed, not inherited

A stage's prompt is the concatenation of:

1. Prompt files declared in the Markdown definition (for example,
   `.gremlins/prompts/style_guide.md` and `.gremlins/prompts/plan.md`).
   These are pinned per-definition.
2. The artifacts produced by upstream stages, read from disk and embedded
   into the prompt by the stage body.
3. The minimum task framing the stage needs to do its job.

A reviewer does not see the planner's prompt. The implementer does not see
the reviewer's lens. Each stage is given its own job in its own words, and
upstream output crosses the boundary as data, not as context.

Beyond the definition's own prompts and artifacts, the harness injects a thin
system prompt carrying tool definitions, directory layout, and — currently —
some opinionated guidance (e.g. delegation policy). This is a compromise: the
ideal is zero harness opinion, but pragmatic model steering is needed today.
Over time model-specific guidance will stay in the system prompt while
definition-appropriate norms move back into definition files.

### 3.3 The worktree is the workspace

Every gremlin runs in its own git worktree. The agent inside a stage uses
its own tools (Read, Edit, Bash) to navigate that worktree; the orchestrator
does not pre-load files into the prompt. This keeps the prompt small even
for large codebases — the agent only loads what it actually needs — and it
means the same prompt scales from a 100-file repo to a 10,000-file repo
without modification.

The cost of this is a bit of redundant exploration: `implement` re-reads
files that `plan` already read. We accept that cost (see §6) because the
alternative — pre-loading the union of files plan touched — would couple
the stages together, defeat resumption, and bloat the prompt.

### 3.4 Across-gremlin context isolation

Different gremlins share nothing. Different `gremlin_id`s have different
worktrees, different `state.json` files, different log directories. A boss
chain coordinates child gremlins by reading their `state.json` files, not
by sharing context with them. This is what lets a boss recover from a child
bail without inheriting any of the child's confusion.

### 3.5 Parallel stages

An `# @parallel` heading in a Markdown definition runs N children concurrently.
At runtime the block materialises as **three stages**, keeping §2's
deterministic-vs-agentic line intact:

- **`<group>-fanout`** (deterministic). Creates per-child artifact
  subdirs and per-child git worktrees, each a detached checkout of the
  current branch tip. Runs `git worktree prune` first to clear leftovers
  from any previous interrupted run.
- **`<group>`** (agentic, N concurrent). Runs N agent invocations
  concurrently via the async runtime, each in its own forked gremlin with
  its own `state.json` and worktree. Children cannot see each other's
  state; each child's outcome (success or error) is collected by fan-in.
- **`<group>-fanin`** (deterministic). Collects child outcomes from the
  `JoinSet`, applies the block's `error_policy`, returns a bail error if
  warranted, merges artifacts from successful children, and tears down all
  per-child worktrees (best-effort). Cleanup runs after all children are
  collected; early-exit paths (cancellation, fork failure) may leave
  worktrees behind.

Each child runs in its own forked gremlin with its own `state.json`, so
bail state is naturally isolated per child. The parent collects outcomes
via the `JoinSet` and applies the error policy in memory — there is no
shared `parallel_bails` slot and no cross-child bail contamination.

State patching holds an exclusive file lock on a per-`state.json` lock
file for the duration of each read-modify-write. This prevents concurrent
state writes from racing within a single child's state file.

**Per-block knobs** (declared in the parallel heading's `config` fence):

- `cancel-on-error: false` (default). All children run to completion even if
  one bails. Right for review lenses where each lens is independent.
  Set to `true` for parallel implementers where a structural bail by one
  child makes the others irrelevant — on first bail a cancel flag is set
  and children that have not yet started are skipped.
- `error-policy: any` (default). Any bailing child causes the group to bail
  after fan-in. Set to `all` to require every child to bail before the
  group bails.

**Worktrees are always-on.** Every parallel child gets its own worktree,
regardless of whether it mutates. The cost — one full working-tree checkout
per child, with object storage shared via `.git/worktrees/` — is small
relative to gremlin runtime. Unconditional worktrees remove a flag and a
code path: read-only and mutating parallel are architecturally identical;
the only difference is what the children write and what fan-in does with it.

**The merge problem is unsolved.** Fan-in merges only registered artifacts
from children; worktree mutations outside bound artifacts are discarded.
Deciding what to do when N agents each produced a different diff — pick the
best, merge all, cherry-pick — requires a concrete use case before the
right shape is clear.
The current parallel use (review lenses) is read-only; it does not hit this
path.

**Resumability.** The three-stage decomposition makes resume targets
explicit:

- `--resume-from <group>-fanout`: re-create slots and run end-to-end.
- `--resume-from <group>`: rerun all children from cold worktrees (fan-out
  must have already run). Do not try to skip "already-completed" children —
  partial state from a prior run is the in-memory-context-leak §3 forbids.
- `--resume-from <group>-fanin`: re-aggregate whatever shards exist without
  rerunning workers. The clean win when workers finished but fan-in crashed.

## 4. The artifact registry

Artifacts are the only communication channel between stages (§3.1). Every
artifact lives in an **artifact registry** — a key-value store that maps
artifact URIs (`artifact://plan.md`) to filesystem paths or inline content.

### 4.1 Storage and artifact readers

The `StateStore` trait is the physical storage seam for checkpoint, blob and
artifact operations. The filesystem store is its only implementation, but the
trait is written for an object store too (an S3 backend is planned): keyed blobs,
conditional whole-object replacement, append streams and prefix listing. Nothing
outside `state/` may rely on paths, directories, renames, locks or file modes
behind it, and display strings are never used as locators. When a caller needs
more, the trait gains an S3-feasible operation. It observes owned base registry and raw checkpoint inputs,
without interpreting published outputs. Private `gremlin/artifact_reads.rs` owns
the shared output merge and `ArtifactReader`, borrowing only the retained backing
without write authority. Each read observes afresh; there is no cross-call cache or
snapshot promise. Forgiving lookup recovers base and checkpoint independently;
strict binding reads validate the base before the optional checkpoint.

Payload and metadata observations pair those inputs with separate borrows of the
same physical access. Only the reader consumes them, merges once and selects the
requested bindings. Payload reads are forgiving. Metadata always validates the
base and tolerates checkpoint failure. Storage owns physical bytes and metadata.
Live bindings are read on the retained backing.
Ordinary disk child seeding copies the artifact directory when present and relocates
only selected registry entries, not just selected files.

`ArtifactRead` is the narrow shared reader (`data_uri` and `content`), implemented
by `ArtifactReader` and independently by checkout, not by stores. Both use the same
UTF-8 and optional dotted JSON decoder. Byte export uses the reader's paired
`copy_bound_to`, without text conversion. Checkout is not a backend:
`executor/checkout.rs` owns private temporary files, key admission and actual local
registrations, without implementing `StateStore` or retaining its source reader.

Named blobs are whole values: `read_blob(name)` blocks and returns all bytes,
with a NotFound I/O error for a missing blob. `publish_blob_if_absent(name, bytes)`
atomically publishes a complete blob without replacing an existing name; an
existing name returns false. `delete_blob` removes a blob and `exists` checks
presence. Stores hand out no file-like blob handles. Definition reads use the
committed immutable revision rather than the editable `definition.json` file.

Append-only command logs use `StateStore::append_stream(name).await`, which
returns an owned `StreamWriter`, rather than a synchronous blob writer.
`write` may buffer bytes; once a writer holds at least one part (1 MiB) of
unflushed bytes, it flushes them before returning. Flushing early only makes
bytes visible sooner. `flush` publishes them for `read_stream(name, start..end)`
byte-range reads, and `close` flushes and releases the writer. Dropping a writer
keeps flushed bytes and releases the stream after any in-progress flush ends.
A stream only grows and has one live writer; reopening continues at its end.

Bash command output is stored in `command_logs/bash-<id>.log` in the run's
main store, separate from stage checkouts and registered pipeline artifacts.
A random ID is allocated and the stream opened before spawning. Stdout and
stderr share one pipe, preserving write order; the tool-owned pump persists
bytes and emits live lines, flushing whenever the pipe is drained. Storage
failures do not stop pipe draining and are reported as incomplete output.
Without background ownership, timeout kills the process group, reaps the shell,
and saves the bytes already
queued without waiting for an escaped descendant to close the pipe. Cancelling
a foreground tool drops its writer and kills its process group; no writer task is detached.
Results are read back from the stream. Oversized output gets a total-size line,
a capped head/tail preview, and a `bash://<id>` reference to the full output.
Without a background table, timeout results retain `[timeout]` and the output so far. Streams remain readable
through later chat turns and nested tasks for the rest of the run. Read and Grep recognize this
reference before filesystem resolution or sandbox containment, and use the
runtime's optional `CommandStreams` handle for a synchronous `0..u64::MAX`
read on the blocking pool. IDs are opaque and validated; missing, invalid, or
unavailable IDs return errors naming the ID, never a filesystem fallback.
Read preserves numbered lines, offset/limit pagination, and continuation
hints. Grep preserves context windows and match limits, using the literal
`bash://<id>` as the result path. Ordinary file paths retain both sandbox
checks.
Reads block and return the requested visible bytes plus the full visible length;
a missing stream is a NotFound I/O error, and a range beyond EOF is empty.
Filesystem writers hold a nonblocking exclusive flock on the actual log file,
and every append is tracked by the store's blocking-writer drain.

Session chat installs an optional shared `BackgroundCommands` table on the
gremlin, backend parameters, runtime, and run handle. Headless and nested
Task runtimes have no table; nested tasks retain command-output reads but
clear background ownership. `tool_definitions` advertises Bash's optional
boolean `run_in_background` only when the runtime has that table. Setting it
returns immediately with `[running in background]`, the stream URI and process
group ID. The operator can stop the group with `/bg stop <id>`; the agent can
use `kill -- -<pgid>`.
A chat command that reaches its foreground timeout is handed to the table
rather than killed. `RunningCommand` keeps the same persistent pump and
stream across handoff; background output is stored without emitting live tool
lines into a completed turn. Read and Grep can inspect the current visible
output with `bash://<id>` while the command runs.

The session-only `background` op accepts `action: "list"`, `"output"`, or
`"stop"`. Output and stop require `id`, a full command ID or unique prefix,
not a `bash://` URI. The owning session selects its current chat table; a
request-supplied `run_id` grants no authority. List returns `commands` rows
with `id`, `command`, `state` (`running`, `exit N`, `killed`, or `stopped`), and
numeric `duration_secs` (elapsed while running, fixed after completion).
Output returns `output`; stop returns `message`. Replies carry the captured
chat `run_id`, including an empty list before the first command.

`BackgroundStarted` and `BackgroundExited` are run-level, turnless bus events,
not output for the invocation that launched the command. They describe start
metadata or final state/duration; they do not wake the model. The TUI exposes
`/bg` (running commands only), `/bg all` (all commands), `/bg <id>`
(output), and `/bg stop <id>` (stop), always for session chat, regardless of
selection. When finished commands exist, `/bg` includes
`N finished; /bg all lists them`. Its running-command count comes only from an
authoritative list, not event arithmetic. Startup, lifecycle events, and
clear/replacement trigger list refreshes. Clear resets the count; retired-run
events and replies are ignored. Superseded list replies
cannot update the count, but explicit `/bg` replies for the current run still
print. Notices and command results belong to the session-chat transcript
without changing turn ownership.

At each new chat prompt, running IDs and unreported finished IDs are prepended
to the prompt. Finished notices are delivered once, with receipts restored if
the carrying turn is discarded. The TUI coalesces current-run completion events
(other than operator-stopped commands) into a due wake. Once session chat is idle
and not being replaced, it submits `chat` with `wake: true` instead of `text`,
using the same turn reservation and request enrichment as operator messages.
The daemon runs a turn with the preamble and notice block, without operator text.
If no finished notice is pending, it replies `{"type":"ok","started":false}`
without emitting turn events; the TUI removes its tentative turn and prompt.
An interrupted turn holds automatic wakes until the operator's next message,
which clears the hold and due flag and carries notices normally. `/clear` resets
both flags. Only completion events make a wake due: there is no polling or retry,
and wakes neither change the selected conversation nor consume composer drafts.
Normal turn completion and turn interruption preserve table-owned commands.
Session discard/replacement or run stop terminates them: unwind the active
producer, signal all command groups before awaiting any pump, join pumps,
flush accounting, drain store writers, close the run log, then publish terminal
state and the finished marker. A discarded chat never hands commands to its
replacement.

Exec, bootstrap, fork, clean, and parallel join commands retain their
`command_logs/` names and treat failure to open a log as nonfatal.
`run_logged_commands` owns one stream for the header, live output, and footer,
flushes output as it arrives, then awaits close before returning. This makes
partial output readable while a command is still running and preserves append
order across repeated invocations. Runs drain in-flight store writers before
publishing terminal completion; they must not detach log-writing tasks.

**Finished-marker guarantee.** If `FINISHED_MARKER` exists, the attempt is done: every blob publication has completed, every stream the run started is flushed and closed, and its terminal fields are set. This ordering applies to success, failure, stop and kill; it is not a promise of infallible persistence. A run owns every writer it starts and joins them before terminal publication. Stop and kill wait for the run task and its log writer too. Never detach a task that writes to the run's store; out-of-band writers are not covered.

`Gremlin` owns terminal-field meaning, error recording, persistence ordering and marker-collision policy. After interactive channels and the run log are installed, but before dispatch or parking, it transfers one non-cloneable `TerminalOwner` owner to registry membership. The owner retains the exact backing store, the shared lazy accounting `OnceLock` (not just an already-created collector), and the same run log. It survives worker abort; terminal cleanup needs no returned worker or writable-worker transport. The registry's separate store handle is for live inspection, not raw-store terminal publication.

Normal workers establish the accounting barrier before registry completion. The registry acquires the map write lock, removes the winning entry, consumes its owner through finish (drain writers, close/join the log, remove the run log-level override, publish terminal state), and resolves the launch receipt under that same continuous lock. Only after releasing it does the registry publish watch state and terminal events. Removal creates no observable inactive gap before persistence. Stop instead removes membership first and releases the map lock before aborting/joining the worker, joining admitted producers, and stopping/joining background commands. It then establishes an extra accounting cut through the retained lazy collector and consumes the owner through the same finish path. Never join producers under the map lock.

The public direct API is async `Gremlin::run(self, resume_from) -> DirectRunResult`: execution consumes the worker, including on failure. Before any direct setup or writes, it asserts that terminal authority has not transferred. Registered tasks instead use the guarded executor-internal driver, never public run. Both share a private borrowed execution body: preparation, execution, successful root cursor completion, worker accounting cut, finished event, client reap and final usage. The cut returns the adjusted exit and accounting result without draining, closing or publishing.

Direct completion moves the accounting slot and optional log into the same non-cloneable `TerminalOwner`. Its one consuming finish drains writers on the exact backing, releases the accounting slot, closes and joins its log, applies its concrete close obligation, and calls the private publisher exactly once. Registered logs are mandatory: close failure is logged externally and the log-level override is always removed; close failure alone does not alter the exit or fail publication. Direct close failure forces exit 1 and records its diagnostic only if accounting succeeded. A typed finish result retains publication failure separately from direct accounting/close errors, preserving direct error composition and the exact failure seen by registry receipts. Nothing writes after the marker.

`DirectRunResult` exposes borrowed `outcome()`, consuming `into_outcome()` and async `content()`. Its private resources are the exact retained backing and owned workdir, scratchpad and cached temporary scripts, retained for the result's lifetime even for ephemeral or failed runs. Artifact reads observe that same backing at call time, not an eager copy or frozen snapshot. No writable worker, definition, runtime configuration, collector, log or registration survives in the result; there is no conversion back to a worker. Dropping or consuming it naturally releases temporary resources, without explicit purge. Its original typed outcome is never inferred from persisted exit fields.

Preparation and root-cursor completion errors bypass the common worker cut in both drivers. Direct cleanup drains and closes started resources and returns the original error, chaining any close failure, without publishing. Registered lifecycle records the error, maps it to exit 1, runs its final accounting barrier, and hands completion back for the registry winner to attempt terminal publication. Dropping a pending execution future is not a request to publish success.

Gremlin's private terminal publisher uses the exact retained backing and validates that the checkpoint's string ID matches its owning run. It conditionally replaces the full checkpoint, guarding the original `attempt`, `status`, `exit_code`, `ended_at` and `active_invocations`, including missing versus null. Only an explicit version conflict triggers a fresh read and merge of unrelated sibling edits; guarded-field changes fail. It checks marker absence before each write and publishes the marker last, only after `Applied`, with `publish_blob_if_absent` requiring `true`. Read, decode, write and durability errors never retry, including uncertain durability and marker failures or `false` collisions. These separate writes are not atomic: failure can leave terminal fields committed, including `exit_code = 0`, without a marker. Pre-transfer setup failures use Gremlin's setup-failure path, not a public raw-store publisher. `StateStore` supplies backend primitives only, not terminal lifecycle policy. The registry owns diagnostic terminal events; Gremlin owns run-error recording and persistence.

Direct callers receive publication errors. Registry-managed runs produce a failed receipt, a stopped watch state and a single failure event on terminal-publication failure; they do not report success or promise a persisted failure rewrite. Clients check the marker, read once, and trust it; never add sleeps, retries or length checks. If a reader sees the marker with incomplete data, fix the writer-side ordering and add a case to `finished_marker_is_last_write`.

The store has two consumers with different needs:

- **Agent stages** must be constrained. An agent that can see every artifact
  in the registry can read files it was never meant to see. Section 3 says
  each agent gets exactly the information it needs and nothing else. To
  enforce this, agent stages receive a **checkout** — an executor-owned
  temporary workspace admitting only the stage's declared artifact keys.
- **Exec stages** also use a checkout. They run shell commands and need
  filesystem access to artifacts. The checkout gives them a scoped directory
  containing only their declared inputs.
- **Bootstrap and header bindings** populate the main store without stage
  publication. Header `bind.<argument>` declarations bind source artifacts.
  Bootstrap `outputs.<name>` declarations in its `config` fence substitute
  private temporary checkout slots, not persistent registry paths. The checkout
  stays alive through `launch` and `cmds`; only after both succeed are produced
  regular files imported into the main store, only where launch commands run,
  not in parallel children. Missing required outputs fail; absent optional outputs
  remain unregistered. Later consumers use artifact bindings, not saved slot
  paths. These are deterministic mechanical operations, not agentic stages.

### 4.2 Checkout as the canonical entry point for stages

`Checkout::new(&reader, &keys)` validates the entire request before allocating
files or exporting bytes. It rejects unsafe paths and prepares exact-key
slots using URI paths beneath its canonical private artifacts directory.
It borrows the committed reader without retaining it and calls its `copy_bound_to`
exactly once per distinct key.
Bound payloads are copied byte-for-byte; an unbound key leaves an admitted
output path but creates neither a placeholder file nor a binding. Missing
bound files and other export failures fail construction and drop the workspace.

Admission and registration are separate. `path_for_uri` returns an admitted
slot; `keys`, `data_uri` and `localized_file` expose only actual bindings.
Writing a slot does not register it. Local `commit` checks admission, accepts
an identical binding and rejects conflicting rebinding. `commit_agent` /
`commit_exec` verify outputs and return the exact produced-key list.

After successful local commit, the runner transfers checkout ownership to
`Gremlin::publish_primitive_outputs`. Gremlin resolves only that produced
list, preserving order and duplicates, and submits one publication combining
those outputs with cursor completion—even for an empty list. It does not
merge all checkout bindings or republish inputs. The registered storage job
retains the checkout through installation or early return, so caller
cancellation cannot remove queued or running source files prematurely.

Agent and exec artifact paths, including the agent's injected `artifact_dir`,
point into this private workspace rather than the main artifact directory.
Checkout admission restricts artifact lookup and registration; it is not an
OS sandbox for arbitrary shell commands.

### 4.3 Why checkout exists

The state store provides storage; it never needs to become a
stage workspace. Agents already have filesystem tools (Read, Write, Edit,
Bash), and exec stages run shell commands. Checkout gives both real private
files while leaving the main store authoritative and storage unaware of
stage admission or local registration.

Land preparation uses the same private checkout for command and filepath
substitution against committed inputs, but never publishes edits. Its
`LandPrepared` owner must stay alive through shell completion. Retained-input
resume seeding likewise keeps checkout ownership through the last copy into
the successor store; a localized path alone carries no workspace ownership.
Dropping the owner removes the transient files.

## 5. Boss gremlins and chained workflows

A single gremlin produces one PR from one plan. Many real tasks don't fit
that shape — they are sequences of related changes that have to land in
order, where each step's plan depends on what the previous step actually
did. The **boss gremlin** is the pattern for those.

A boss is itself a long-running process, but it is not a stage definition
in the §1 sense. It runs a loop:

    1. Decide what the next child should do (handoff agent).
    2. Launch a child gremlin with that plan.
    3. Wait for the child to finish.
    4. Land the child's PR (or recognize an externally-landed one).
    5. Goto 1, until the handoff agent says the chain is done.

The boss's own state lives in `boss_state.json`, separate from any child's
`state.json`. Children are ordinary `local` or `gh` gremlins — the boss
doesn't run them in-process; it spawns them through the same launcher an
operator would, with their own worktrees, their own logs, their own
lifecycles. From a child's perspective there is no boss; it just has a
plan and runs the definition.

Boss resumption is keyed off `boss_state.json`, not the definition stage
vocabulary. The shared launcher resume path still tracks `state.json.stage`
for fleet status, but it does not pass `--resume-from` when re-spawning a
boss. If a caller does provide `--resume-from`, the boss executor logs that
the flag is being ignored and resumes from the chain cursor in
`boss_state.json`.

### 5.1 Where the agency lives

The boss reuses the §2 dividing line, applied at a different scale:

- **Deterministic:** spawning children, polling for completion, landing
  PRs, writing `boss_state.json`, parsing children's `state.json`,
  deciding when the chain has structurally stalled.
- **Agentic, exactly once per step:** the **handoff agent** (invoked via
  the `handoff` recipe). It reads
  the rolling plan, the chain spec, and the diff accumulated on the branch,
  and produces one of three decisions: `next-plan` (here is the plan for
  child N+1), `chain-done` (we are finished), or `bail` (something is
  structurally wrong, stop and ask the operator).

Everything else in the boss loop is deterministic Rust code. Notably, the
boss does *not* use a model to decide whether a child succeeded — it reads
the child's `state.json`. This is the same byte-stable-strings discipline
from §2 applied across the parent/child boundary.

### 5.2 Context isolation across the chain

Children inherit nothing from each other in-memory. The chain accumulates
context the same way stages within a single gremlin do (§3): through
**artifacts** — landed commits on the shared branch, an updated rolling
plan file, the chain spec. The handoff agent reads those artifacts to
decide step N+1; child N+1 then runs cold against the post-step-N
worktree.

This is what makes the chain resumable. A boss can be killed and rescued
mid-chain. The operator can stop a child, edit its PR by hand, and tell
the boss to continue. None of that requires reconstructing in-memory
context, because there isn't any — every decision is a function of files
on disk and `state.json` cursors.

### 5.3 The child-bail recovery protocol

When a child bails, the boss halts and the operator decides what
happened. There are three operator commands, each writing one
unambiguous fact to the child's `state.json`:

- `gremlins resume <child-id>` — re-spawn the bailed child at its bail
  point. The child's work is still in flight; the operator pushed a fix
  or edited the worktree.
- `gremlins ack <child-id>` — assert the child's work is already in
  main. Writes `external_outcome=landed`. Used after a manual merge.
- `gremlins skip <child-id>` — give up on the child's plan. Writes
  `external_outcome=abandoned`. The handoff agent will plan something
  different.

The boss's rescue logic is then a deterministic table lookup on the
child's recorded state. If the operator hasn't recorded a decision, the
boss prints the three options and exits non-zero — it never silently
re-handoffs and spawns a near-duplicate child. This is a deliberate
design choice: ambiguity at the chain level is surfaced to the operator
rather than papered over by another model call.

### 5.4 Why a boss isn't just a longer definition

We could express boss workflows as a single longer Markdown definition with
many `plan → implement → review-code → ...` repetitions. We don't,
because:

- The number of steps isn't known up front. A real chain ends when the
  feature is done, not at a step count we picked yesterday.
- Each step's plan is a function of the previous step's diff. That's an
  agentic decision (the handoff agent), and putting it inside a stage
  definition would mean a stage that decides whether the next stage runs
  — which §2 forbids.
- Children need to be independently rescuable, landable, and abandonable
  by an operator. That works because each child is a separately
  launched gremlin with its own state file. A flattened definition would
  collapse them into one process and lose the granularity.

The boss is the right abstraction precisely because it stays out of the
child's definition and confines its own agency to one decision per step.

### 5.5 PR stacking in looped definitions

When a definition contains a `loop` stage and that loop body includes a
`github-open-pull-request` stage, every PR after the first is automatically
based on the previous PR's branch. No per-definition configuration is
required.

**The mechanism.** The `handoff` recipe reads the previous PR's branch from
`artifact://pr-branch.txt` and checks out that branch before running the
next iteration's work. The definition's `base_ref` sets the initial base.
Because all loop iterations share one `gremlin_id` and one artifact
registry, every iteration after the first finds the previous iteration's
PR branch recorded in the registry.

**The invariant.** The PR-opening stage returns an error if the implementation
branch is empty before appending a PR artifact, so every PR artifact in the
registry has a non-empty `branch` field.

**What this means in practice.** A boss definition (or any looped gh definition)
produces a stack of PRs by default. PR #1 targets `main` (or the
definition's `base_ref`). PR #2 targets PR #1's branch. PR #3 targets
PR #2's branch, and so on. The artifact registry is the authoritative record.

**The escape hatch.** Stacking is a consequence of loop iterations sharing
one `gremlin_id`. To produce side-by-side PRs based on a fixed ref, launch each
iteration as an independent gremlin rather than as loop iterations in a
single run — each gets its own `gremlin_id` and an empty artifact registry,
so the PR targets `main` (or whatever `base_ref` is in that gremlin's
definition).

Within a looped definition you can also set `base_ref` under the
`github-open-pull-request` stage's `options:` to control the first-iteration base and
the fallback when the artifact registry is empty, but this does not suppress
stacking once prior PR artifacts exist.

## 6. Cost model

Per-gremlin cost is dominated by two things:

- **Token volume per stage.** Driven by prompt size + how much the agent
  reads from the worktree. Bounded by §3 — small prompts, scoped agents.
- **Number of stages × per-stage volume.** Bounded by the Markdown definition.

Token usage accumulated in `state.json` is the unit we optimize against.

The cost knobs we *do* use:

- **Model selection per stage.** The definition's `clients` block lets a
  stage pick a smaller model. We default everything to Sonnet and would
  drop individual stages to Haiku only with a measured reason.
- **Prompt size discipline.** Prompt files are reviewed for length the same
  way code is. A bloated lens file is a regression.
- **Definition length.** Adding a stage is adding a fixed cost to every
  gremlin forever. We resist it.

The cost knobs we have *considered and are not using today*:

### 6.1 Why session-resumption caching is out for now

We did try this.

Session IDs used to be propagated across stages so a later stage could
resume the session. (Session IDs are still captured and used within a
single stage for timeout/error retry via `--resume`, but they no longer
cross stage boundaries.) The idea was straightforward: if two stages ran
back-to-back, the provider's prompt cache might make the second stage
cheaper because the first stage had already paid to build context.

What we learned is not "session continuation is fundamentally wrong."
What we learned is that this implementation sat in an awkward spot in
this design.

1. **Too few stage edges benefited.** The strongest candidate edge was
   `review-code → address-code`, where address could plausibly reuse
   review's reads and findings. Most other edges either do not run
   back-to-back (`verify`, `github-wait-copilot`, `github-wait-ci`, CI gates) or do
   not preserve enough useful context to matter (`implement → review-code`
   rereads a tree that implement just changed).

2. **The best-looking edge in theory is weak in practice.** The
   `plan → implement` handoff often happens minutes or hours later, with
   the plan authored interactively and then handed to the gremlin via
   `--plan` or an issue. That is usually outside the cache window, so the
   main tempting edge often does not cash out.

3. **The plumbing cost was permanent.** Supporting continuation meant
   carrying session IDs through the backend trait, stage context, and
   resume semantics while still keeping the cold-start path. That added
   ongoing complexity to infrastructure we want to stay boring.

4. **It weakened the stage boundary in exactly the way §3 tries to
   avoid.** A resumed session imports the prior stage's full message
   history. That is in-memory context sharing through a side door.
   Once a stage depends on inherited history, `--resume-from <stage>`
   becomes less clean, prompts stop being as bounded, and individual
   stages are less independently testable.

5. **It did not compose with the whole definition.** Sessions are linear.
   Some of our definitions are not. Parallel `review-code` stages and any
   future fan-out stages still need a cold-start path, because one
   session cannot be resumed into multiple concurrent children.

So the current position is: we removed cross-stage session ID propagation
and are not pursuing session-resumption caching in the current implementation. That is
a "not now" decision, not a permanent design taboo.

If we ever reopen it, the bar should be concrete:

1. Measured evidence that a specific stage edge is a real cost hot spot.
2. A continuation model that preserves the clean cold-start and
   `--resume-from` paths.
3. A clear answer for which edges may share history and which must stay
   isolated.
4. A story for parallel stages, or an explicit decision that the feature
   only applies to a narrow sequential subset.

Until then, the simpler rule wins: stages communicate through explicit
artifacts, not inherited session history.

### 6.2 What we'd do instead, if cost became a problem

Before reaching for session caching we would:

1. Profile per-stage cost on real gremlins and find the actual hot stage.
   It is almost always `implement`, occasionally `review-code` on large
   diffs.
2. Trim that stage's prompt or split it. Prompt size is the cheapest
   variable to move.
3. Drop non-critical stages to a smaller model. `github-reply-to-reviews` and the
   chain-step `handoff` agent are good candidates; they're constrained
   tasks that don't need Sonnet's headroom.
4. Only then consider structural changes to context flow.

The discipline is: cost work follows measurement, not intuition.

## 7. What this design is not good at

Worth stating, so future contributors don't try to bend the system into
shapes it resists:

- **Tight feedback loops between stages.** If you find yourself wanting
  `implement` to ask `plan` a clarifying question, the answer is to make
  the plan better, not to wire a back-channel.
- **Cross-gremlin learning.** Each gremlin is independent. If two
  gremlins are duplicating work, the fix is at the planning layer (one
  bigger plan, or a boss chain), not at the runtime layer.
- **Streaming partial output to operators.** Stages run to completion and
  produce artifacts. The log is tail-able, but no stage commits to
  emitting structured progress mid-flight.

These are non-goals on purpose. The system is designed to be boring,
resumable, and cheap to reason about, in roughly that order.

## 8. TUI

The TUI is a single fullscreen viewport (main screen, no alternate screen)
composed from **nested widgets**. Each widget owns its render state, reports
min/desired/max heights, and paints itself into the region assigned by a
shared recursive layout engine. `LiveArea` owns a typed `Scene` and a
diff-driven double-buffer engine; it no longer stores widgets in a
long-lived boxed-widget vec and never reifies concrete types.

### 8.1 The widget trait

Every region is a widget behind [`LiveAreaWidget`]. Width travels down as
arguments, height travels up:

- `min_height(width, ctx)` — the floor height.
- `desired_height(width, ctx)` — preferred height; defaults to `min_height`.
- `max_height(width, ctx)` — allocation cap (default `u16::MAX`).
- `flexible(ctx)` — whether the widget may absorb leftover rows.
- `finalize(width)` — mutate the buffer into its final frame state before
  measurement.
- `take_overflow(available_rows, width, ctx)` — drain head lines for
  terminal scrollback; the transcript FIFO is the only non-empty producer.
- `render(area, buf, ctx)` — paint only.

Widgets receive a shared read-only `RenderContext` (input text and cursor,
gremlin count, project name, followed log id, active-run table, completion
preview). `RenderContext` is width-free; parents pass their already-reduced
inner width to children in every width-taking method.

### 8.2 The widget scene

`LiveArea` owns a concrete `Scene` with typed fields:

- `transcript: TranscriptWidget`
- `reasoning: ReasoningBand` — owns the reasoning stream and its completion phase.
- `input_bar: InputBarWidget`
- `info_bar: InfoBarWidget`
- `screen_view: Option<ScreenView>` — the full-screen `Runs` watch body.
  Selected stage conversations use the shared chat scene, not another screen.

On each frame `compose` takes the scene out temporarily, builds an ordered
`Vec<&mut dyn LiveAreaWidget>` by borrowing the concrete fields, runs the shared
recursive layout engine, paints, and puts the scene back. Chat mounts the
transcript and reasoning band's private stream, followed by any selected
aggregate invocation transcripts and active reasoning streams. The single
retained aggregate completion follows all invocation transcripts. A per-frame
`QueuedWidget`, input bar, and info bar finish the slice. Runs instead mounts
its active `ScreenView` body and info bar. The renderer only calls trait methods.

The queued submissions, input and info bars are excluded from the chat terminal
scroll region; only info is reserved in Runs. The queued widget paints one dim
`queued: <first line>` row per pending submission for the selected conversation,
until consumed. These rows are pinned above input and info, never transcript
history or terminal scrollback.

**Nested transcript.** `TranscriptWidget` is a composite: one styled FIFO
(the only overflow producer) plus an embedded `StreamingWidget` child for
live tool output. The top-level reasoning band is a separate scene widget
positioned below the transcript, not a transcript child. The transcript
paints top-to-bottom the pre-tool FIFO head, FIFO tool-call events, live tool
output, then the streaming-response tail; the scene then places the live
reasoning band above the queued submissions and input bar.

**Streaming widgets.** `StreamingWidget` owns a `LineBuffer` of completed
styled lines plus a trailing partial, an optional title row supplied as a
function of `RenderContext`, a scroll anchor (`scrolled`/`last_width`), a
per-line styler, and a row cap. It tail-anchors, trims its own head, collapses
to zero when idle, and never returns overflow. The reasoning band owns a
configured stream with a four-space indent plus nickel italic text; the tool instance uses a `◆`
chrome title and four-space-indented, nickel italic, ANSI-stripped text. Tool
streams retain a sliding commit tail capped at the shared stream row count so
tool-result commits never depend on how short the live band was painted;
reasoning is display-only — neither its title nor its body ever enters the
transcript FIFO or terminal scrollback. The reasoning-specific band owns
completion: it converts the title once, clears only the reasoning body, and
retains the completed title and per-prompt counters until reset or a new turn.
Its labels show `clanking` while running and `clawnked` on completion; `↻N`
counts model turns in this prompt. The shared tool stream has no reasoning
lifecycle policy. Neither stream is the per-frame queued-submission widget.

### 8.3 Layout and rendering model

Each frame runs the same recursive engine over an ordered slice of `&mut dyn
LiveAreaWidget`:

1. **Finalize** every widget at the parent-supplied width.
2. **Measure** min/desired/max from finalized content.
3. **Allocate** with priority-aware shrink/expand, honoring each max.
4. **Drain overflow** and order it by `overflow_priority`.
5. **Paint** each widget into its allocated region; chat commits the
   transcript's overflow to terminal scrollback first.

A container's `size_priority` and `overflow_priority` are the minimum of its
children. After allocation, the container re-runs the allocate pass on its
children constrained to `H` rows, feeding them the already-reduced inner
width. Only the transcript FIFO may overflow to terminal scrollback;
`StreamingWidget` returns no overflow and self-trims. Full-screen views never
commit scrollback.

### 8.4 Visual states

Each diagram shows the terminal's main screen — the `╔═══╗` box is the
**viewport** (what's visible on screen). Content above the `─── viewport top ───`
marker has scrolled off into terminal scrollback (accessible via tmux copy-mode,
terminal scrollback, etc.). The reasoning band is separate from the transcript's
embedded live tool stream. Queued submissions are per-frame rows, not either
stream: they sit below the active band and above the composer. Queued rows,
input and info are pinned outside scrolling at the viewport bottom.

#### 8.4.1 Idle — several finished turns

```
                        ~~~ terminal scrollback ~~~
  » optimize query performance
  Added an index for the slow query.

  » refactor middleware chain
  Extracted the shared handler.
                     ─── viewport top ───
╔════════════════════════════════════════════════════════════════════════════╗
║  » plan implement review                                                   ║
║  The implementation is ready.                                              ║
║                                                                            ║
║  » fix the login bug                                                       ║
║  ◇ Read auth.rs                                                            ║
║  Login now handles expired sessions.                                       ║
║                                                                            ║
║  » add rate limiting                                                       ║
║  Added a token bucket in the middleware layer.                             ║
║                                                                            ║
║  ◈ clawnked · ↑400 · ↓50 · ∴10 · Cached input % 60% · Σ↑1.0k · ↻2          ║
║  > ▌                                                                       ║
║  gremlins tui · 0 gremlins · project: gremlins                             ║
╚════════════════════════════════════════════════════════════════════════════╝
                     ─── viewport bottom ───
```

Each finished turn retains its prompt, completed tools, and response, never
the reasoning band's title or body. Only the current completed reasoning header
remains live above the composer; old prompts and scrollback carry no usage rows.
Transcript prompts use a gold `» ` glyph and regular-weight prompt text on a
warm tinted background band; later prompt lines normally have a two-cell indent
without repeating the glyph or adding a left-edge bar. Markdown retains its
own styling. The band fills the row and survives wrapping and terminal
scrollback. There are no decorative turn-start or turn-finish rules. Content
blocks use one blank boundary row, while adjacent completed title-only tools
remain compact; Markdown thematic breaks are unchanged. Older turns scroll off
the top into terminal scrollback. The input bar waits for the next message.

#### 8.4.2 Active turn — streaming

```
                        ~~~ terminal scrollback ~~~
  » optimize query performance
  Added an index for the slow query.
                     ─── viewport top ───
╔════════════════════════════════════════════════════════════════════════════╗
║  » fix the login bug                                                       ║
║  Login now handles expired sessions.                                       ║
║                                                                            ║
║  » add rate limiting                                                       ║
║  ◇ Read auth.rs                                                            ║
║  ◇ Bash cargo test                                                         ║
║    running 42 tests…                                                       ║
║  Here is the rate limiting implementation:                                 ║
║  We will add a token bucket in the middleware layer.                       ║
║                                                                            ║
║  ◈ clanking · ↑400 · ↓50 · ∴10 · Cached input % 60% · Σ↑1.0k · ↻2          ║
║    Checking the remaining edge cases…                                      ║
║  queued: also cover burst traffic                                          ║
║  > ▌                                                                       ║
║  gremlins tui · 0 gremlins · project: gremlins                             ║
╚════════════════════════════════════════════════════════════════════════════╝
                     ─── viewport bottom ───
```

The transcript renders the prompt, tool-call lines, bounded live tool output,
and accumulating response in that order. Below it, the separate reasoning band
shows its current `◈ clanking` title and capped reasoning tail. As the transcript
grows, older finished turns overflow into terminal scrollback; the reasoning
band never does. Each dim queued row shows only the first line of a pending
submission for this conversation until consumed, below the reasoning band and
above input and info.

#### 8.4.3 Finished turn — retained live completion

```
                        ~~~ terminal scrollback ~~~
  » optimize query performance
  Added an index for the slow query.

  » update dependencies
  Updated the workspace dependencies.
                     ─── viewport top ───
╔════════════════════════════════════════════════════════════════════════════╗
║  » fix the login bug                                                       ║
║  Login now handles expired sessions.                                       ║
║                                                                            ║
║  » add rate limiting                                                       ║
║  ◇ Read auth.rs                                                            ║
║  ◇ Bash cargo test                                                         ║
║  Here is the rate limiting implementation:                                 ║
║  Added a token bucket in src/middleware/rate.rs.                           ║
║                                                                            ║
║  ◈ clawnked · ↑400 · ↓50 · ∴10 · Cached input % 60% · Σ↑1.0k · ↻2          ║
║  queued: also cover burst traffic                                          ║
║  > ▌                                                                       ║
║  gremlins tui · 0 gremlins · project: gremlins                             ║
╚════════════════════════════════════════════════════════════════════════════╝
                     ─── viewport bottom ───
```

When the turn finishes, only prompt, completed tools, and response remain in
the transcript FIFO. Completion clears only the reasoning body and retains the
`◈ clawnked` title with the same per-prompt counters (`↻N` is the number of model
turns in this prompt). Neither title nor body enters history or terminal
scrollback. Reset or a new turn clears the retained band; retirement, clear,
and new-chat paths discard it without committing it. Pending submissions remain
pinned until consumed, not appended to the completed turn.

#### 8.4.4 Gremlins watch (Runs screen)

`/watch` switches to the full-screen **Runs** view, replacing the chat scene
entirely — the transcript, reasoning band, queued rows and input bar are
occluded, not overlaid. The table has a selection marker separate from its
status glyph (`▲` running, `◆` done, `✖` failed, `■` stopped), followed by ID,
STAGE, DEF and the duration/usage columns. Running runs come first and each
group is sorted by ID; there are no inline status words.

```
╔════════════════════════════════════════════════════════════════════════════╗
║  g r e m l i n s                                                           ║
║      ID      STAGE       DEF     ◷      ↑    ↓   ∴   %    Σ↑    ↻          ║
║  ────────────────────────────────────────────────────────────────────────  ║
║  ▶ ▲ abc123  implement   local   1m12s  400  50  10  60%  1.0k  2          ║
║    ▲ def456  review-code local   42s    200  30  0   50%  400   1          ║
║    ◆ ghi789  —           other   3m4s   800  90  20  70%  2.7k  3          ║
║                                                                            ║
║  2 running · 3 total                                              ? legend ║
║  gremlins tui · 2 gremlins · project: gremlins                             ║
╚════════════════════════════════════════════════════════════════════════════╝
```

`Up`/`Down` move the highlight. A selected whole-run log preview appears beside
the list only when terminal width is at least twice the natural list width plus
three cells. The table keeps that natural width and the preview uses the rest;
at narrower widths only the list is shown. This passive preview does not open
tree follow or select a conversation. The session-chat row exists even before
registration, but its preview reader waits until the run is registered.

`Ctrl+O` or `Ctrl+W` opens **tree follow** for the highlighted run. The left pane
is now its execution tree, with `◷` heading its duration column; the right pane
shows cursor-scoped output: root means the whole run, while stage/invocation
rows restrict output to that scope. Both list preview and tree follow use a
brass `code_border` divider ` │ ` (one blank gutter on each side). Logs start
at row one of the pane without a heading, with only a pinned disconnect/error
footer when applicable.

```
╔════════════════════════════════════════════════════════════════════════════╗
║  Run / stage        ◷       │ log output begins here                       ║
║    ◈ abc123         1m12s   │ reading auth.rs…                             ║
║  ├─  ◇ plan         20s     │ running cargo test…                          ║
║  └─▶ ◇ implement    52s     │                                              ║
║                            │   ◆ disconnected: connection closed           ║
║  gremlins tui · 2 gremlins · project: gremlins                             ║
╚════════════════════════════════════════════════════════════════════════════╝
```

Tree rows use kind glyphs (`◈` run, `◇` agent) and branch connectors; status
is conveyed by styling, not the list's status glyphs. `▶` marks the selected
conversation's execution, while the log cursor is reverse-highlighted.

Pressing the same follow chord closes tree follow; `Esc` closes it and then
returns to chat. `Ctrl+W` also enters Runs from chat and exits back to chat when
there is no selection left to follow. Highlighting a row, previewing logs and
moving the tree cursor do not change the selected conversation; `Enter` does.

#### 8.4.5 Selected conversation

Watch `Enter` is the only conversation-selection path. A run row opens its
aggregate output; an invocation row selects that concrete invocation in the
shared chat scene. Neither pauses execution nor opens an input connection.
Moving the highlight or toggling inline logs does not select a conversation.
The session chat run row remains available before its first turn; select it
with Enter to return to session chat. `/exit` is not dispatched as a TUI command.
Wire `op: "attach"` is retired.

Tagged agent events enable the composer as a UI hint. Submission lazily binds
separate exact execution input; stale targets, unsupported backends, or another
controller can still reject it. Ordinary text corrects that execution through
its inbox. Exec stages remain read-only. Display `stage_type` describes the
invocation; it is not a writable capability.

Explicit run controls retain their names: `/stop <id>` and `/resume <id>`
(or `s`/`r` in watch). Switching through Watch Enter preserves per-target
composer drafts and cursor positions, along with transcript and streaming
render state. Leaving releases local input without resuming or cancelling the
execution. Session chat continues streaming in the background while another
conversation is selected. The inline watch pane remains on `Ctrl+W`, with
`Ctrl+O` as an alias.

### 8.5 Widget lifecycle

```
                  user submits message
                         │
                         ▼
              ┌─────────────────────┐
              │ transcript widget   │  prompt + tool lines + response;
              │ (streaming)         │  grows with content
              └─────────┬───────────┘
              ┌─────────────────────┐
              │ reasoning widget    │  live tail (dim italic); 5-row cap
              │ (streaming)         │
              └─────────┬───────────┘
                        │ Done / Ended
                        ▼
              ┌─────────────────────┐
              │ transcript widget   │  same layout; tool lines, prompt and
              │ (finished)          │  response committed as history;
              │                     │  reasoning never committed
              └─────────────────────┘
                        │
           session ends / cleared
                        │
                        ▼
                    discarded

              ┌─────────────────────┐
              │ reasoning widget    │  Error / Esc
              │ (streaming)         │
              └─────────┬───────────┘
                        │
              Esc / Error during an active turn
                        │
                        ▼
              ┌─────────────────────┐
              │ transcript widget   │  `clear_current_turn` truncates the FIFO
              │ (discarded)         │  back to the turn start: prompt, tool
              │                     │  lines, and in-flight response all dropped
              └─────────────────────┘

  The reasoning widget is display-only throughout its lifecycle. Neither its
  title nor its body enters the transcript FIFO or terminal scrollback,
  including on `Done`/`Ended`. Body clearing preserves its live title; explicit
  reset and retirement discard the title too.
  Tool-call lines are folded directly into the transcript FIFO between the
  prompt and the response as they complete, so they — like the prompt and
  response — survive across turns as ordinary scrollback history. Esc/Error
  discards the turn and its reasoning without committing it.

  system content (banner, events, command output) is pushed directly into the
  transcript widget. The full-screen watch view (`Runs`) exists outside this
  lifecycle — it replaces the chat scene while active and is dismissed by
  `Esc`.
```

### 8.6 Input routing

The input bar belongs to the chat screen. Full-screen views replace it with
their own controls (or none). Key routing rules:

| Screen / state | Input bar behavior |
|----------------|--------------------|
| Chat, idle (no active turn) | Accepts a new untargeted chat prompt and slash commands |
| Chat, active turn (streaming) | Corrections use separate exact execution input, not an untargeted prompt |
| Runs screen | No chat input; `Up`/`Down` move selection, `Ctrl+O` toggles the log pane |
| Selected agent invocation | Composer submits through lazy exact input; display alone does not authorize control |
| Selected exec stage | Read-only observation |

`Esc` in order of priority:

1. If the Runs screen's inline log pane is open, close the pane.
2. If the Runs view is active, exit back to chat.
3. Otherwise, dismiss the correction draft or clear the input without
   interrupting its execution. Navigation detaches rather than cancels.

Explicit session chat turn interruption uses `Ctrl+C`: soft interruption first, then hard
cancellation on a repeated press within one second. Outside an active request,
repeated `Ctrl+C` within one second exits the TUI.

### 8.7 Summary

The TUI has two layout modes: the selected chat scene, and the full-screen
watch view (`Runs`) that wholly replaces it while active. Within chat, the
transcript is the elastic, overflow-producing widget and owns its bounded live
tool stream. The separate scene-owned reasoning band owns its private stream:
its body is transient, but completion retains the per-prompt counters in a live
`◈ clawnked` header until reset or a new turn. Neither reasoning title nor body
enters history. A per-frame queued widget paints one dim `queued: <first line>`
row per pending submission for the selected conversation until consumed, pinned
above input and info outside scrolling. The user never scrolls within the TUI —
tmux and terminal features handle that. Widgets describe their own content and
lifecycle; `LiveArea` lays them out, commits transcript overflow to scrollback,
and diffs the result to the terminal.

## 9. Magic bus — runtime event routing

`gremlins-magic-bus` supplies a slim, domain-agnostic `Bus<P>` for live fan-out,
correlation matching, and per-subscriber delivery policies. It owns neither a
global singleton nor domain payloads. `gremlins::events` owns `EventKind`, usage
stats, and the process-wide `Bus<EventKind>` wiring that carries streaming data
from the agent loop to consumers. This replaces the pre-#2273 closure-aggregation
model, where the agent loop collected events into callbacks from the caller.

### 9.1 Design principles

These are the architectural rules that govern every bus interaction:

1. **The domain bus is a global singleton; the core is generic.**
   `gremlins::events` owns one `Bus<EventKind>` per process, never reset.
   Application callers use its free functions (`emit_corr_event`, `subscribe_all`,
   `subscribe_run_backpressured`, etc.). The generic crate supports independent
   `Bus<P>` instances and imposes no singleton policy.

2. **Messages are sent at their point of origin.** Each call site that
   produces an observable event emits it directly. No aggregation on the
   sender side — no closures, no re-emit, no message-handling logic. The
   only infrastructure a sender needs is a `CorrId` prefix to tag events
   with their run identity:

   ```rust
   // agent_loop.rs — tool result just arrived
   state.route.emit_async(EventKind::ToolResult { … }).await;

   // stream_consume.rs — text delta from the model
   state.route.emit_async(EventKind::StreamChunk { … }).await;

   // turn_flow.rs — turn completed
   state.route.emit_async(EventKind::TurnComplete { … }).await;
   ```

   Each emit is a single fire-and-forget (or fire-and-await) operation at
   the exact point where the event naturally occurs. The sender never
   collects events into a buffer for later delivery, never wraps emit
   calls in a helper that batches them, and never inspects the event after
   emitting it.

3. **All aggregation is performed on the receiver side.** Subscribers
   join, filter, buffer, and fold events according to their own needs.
   The sender should never batch, debounce, or collect events for a
   specific consumer — that is the subscriber's responsibility.

4. **All daemon events and logs, at every level, go through the bus.**
   Files such as a run's log and `executor.log` are bus subscribers, not
   producer-side sinks. Run accounting records reach the same single-owner
   `RunLog` stream through acknowledged durable appends, not a second bus write.
   Messages belonging to no gremlin use `d:<subsystem>`;
   `executor.log` receives only `d:` daemon-root records, while run logs receive only `r:` events; run-root records are excluded from `executor.log` at every level.
   The CLI/TUI is an explicit exception: its `env_logger` writes to stderr
   (redirected to `tui.log` in the TUI), without installing daemon subscribers.
   Early startup diagnostics are the other exception: direct `executor.log`
   output is allowed during bootstrap; records are buffered until the daemon
   root is known and can be flushed there.

### 9.2 What it carries

The bus carries `EventKind` variants that fall into three categories:

- **Stream events** — `StreamChunk`, `ReasoningChunk`, `ToolResult`,
  `ToolOutputChunk`, `TurnComplete`, `Done`, `Ended`, `StreamReset`,
  `TaskProgress`. These are the live, real-time events that the chat
  supervisor and TUI consume to render streaming turns.

- **Lifecycle events** — stage boundaries/transitions and run start/terminal
  events identify execution lifetimes for observers. Display and lifecycle
  frames can carry descriptive `stage_type`, never a writable capability.

- **Telemetry events** — `LogLine`, `TokenUsage`, `PromptRequest`,
  `TurnStats`. These are fire-and-forget records consumed by the log
  subsystem and the run auditor.

### 9.3 Delivery policies

Subscribers declare their tolerance for lag at subscription time:

| Policy | Channel | Producer behavior | Use case |
|---|---|---|---|
| `Lossless` | unbounded `mpsc` | never blocks, never drops | Log lines, token accounting |
| `Backpressured { bound }` | bounded `mpsc` | `emit` drops when full; `emit_async` awaits capacity | Internal consumers requiring bounded delivery |
| `LagTolerant { capacity }` | `broadcast` | drops on `Lagged`; receiver resyncs from folded state | Viewer watches, run-map status folding |

Internal event delivery is distinct from independent viewer watches. An
internal backpressured subscriber can make `emit_async` await capacity, but
viewer watches use lag-tolerant delivery. A stalled viewer lags and receives
explicit `lagged` records; it does not backpressure the producer. There is
no lossless front-end delivery guarantee.

### 9.4 Correlation ids

A `CorrId` has one of two mutually exclusive roots:

```text
r:<run>:s:<stage>:k:<task>:l:<launch>:t:<turn>:c:<tool>:x:<stage_run_id>:q:<turn_token>:y:<stage_type>
d:<subsystem>
```

The `d:` daemon root is exclusive with the run root and its descendants.
Daemon subsystem names are `chat`, `supervisor`, `executor`, `agent`, `client`,
`conversation`, `config`, `artifacts`, `proc`, `landscape`, and `other`.
Daemon events and logs without a run identity use this root, never an empty
correlation id. Run-scoped events carry their run identity at the producer.

The nine run-root segments render in the order shown above, omitting unset
fields. `CorrId::try_parse` requires this fixed order:
`r → s → k → l → t → c → x → q → y`, with each tag at most once;
unset fields may be omitted. `d:` is a separate, exclusive root, not a
tenth run segment.

| Tag | Meaning | Filter semantics |
|---|---|---|
| `r` | Run identity | Dot-boundary ancestor |
| `s` | Stage path | Dot-boundary ancestor |
| `k` | Task identity | Dot-boundary ancestor |
| `l` | Launch identity | Exact |
| `t` | Numeric turn | Exact |
| `c` | Tool identity | Exact |
| `x` | Opaque stage invocation ID | Exact |
| `q` | Turn token | Exact |
| `y` | Producer-supplied stage type | Exact |

`gremlins_magic_bus::HIERARCHY_SEPARATOR` is `'.'`, shared by run, stage,
and task hierarchies. Stage paths use dots: `inspect.plan` is the `plan` stage
under `inspect`. Individual stage names must not contain `.`. Parallel children
use run IDs `parent.group.try.child`; a parent run filter includes these child
runs. A child's `s` stage path is relative to its own run, not prefixed with the
parent's stage path; its ancestry is carried by `r`.

Matching is **segment-aware**. For `r`, `s`, and `k`, a set filter matches
itself or descendants at a `.` separator boundary: `r:ab` matches `r:ab.child`,
but not `r:abc` or `r:ab:child`. All other fields (including `d` and opaque
`x`) match exactly, even when their values contain dots. Every set filter
field must match; an unset (`None`) field is a wildcard for that field only,
including events where that field is absent.

A run prefix never matches daemon events. The empty `CorrId::new()` is an
all-events subscription prefix matching both roots, not a producer identity.

Use the CLI to filter stored log records:

```sh
# Whole run and its child runs (there is no exact-run-without-children filter):
gremlins log RUN --corr 'r:RUN'
# inspect subtree:
gremlins log RUN --corr 'r:RUN:s:inspect'
# inspect.plan stage path, including any nested stages:
gremlins log RUN --corr 'r:RUN:s:inspect.plan'
# One exact invocation of inspect.plan:
gremlins log RUN --corr 'r:RUN:s:inspect.plan:x:ID'
# Task subtree:
gremlins log RUN --corr 'r:RUN:k:TASK'
```

TUI `/log <id>` remains unfiltered; correlation filtering is a CLI option, not new slash-command behavior.

### Store-backed operational logs

Producers emit `LogLine { level, line }` events on the bus. `level` is required
when decoding and accepts only `error`, `warn`, `info`, or `debug`; missing,
null, and unknown levels are rejected. Text rendering remains severity-neutral.
A producer uses either its captured `EventRoute` or the `log` facade, not both
for the same record. Existing run log emitters use `info`, except run errors,
which use `error`.

The run owns a cloneable `RunLog` (`executor/run_log.rs`). Its worker lazily
opens and solely owns the `RUN_LOG_BLOB` append stream when a nonempty batch
arrives. It batches queued durable appends and nonusage bus display events as
stamped, newline-terminated records. Display-only batches flush for live readers;
batches containing durable appends sync once, then acknowledge all their callers
with the batch result. Usage bus events are skipped: accounting supplies accepted
records through `durable_append`, avoiding duplicate persistence.

Batch errors are nonsticky: the worker drops the writer and retries opening on
the next nonempty batch, without replaying the failed batch. It warns once per
failure streak, resetting warning suppression after a successful nonempty batch.
A failed batch's durable callers receive that error; close reports final stream
close failure, not earlier batch errors.

`AccountingCollector` (`executor/accounting.rs`) owns the lazily loaded
`NativeJournal`, separate from the log worker. It validates and prepares usage
records, sends accepted bytes through `durable_append`, then projects usage and
emits committed totals. Its flush barrier drains queued events and checkpoints
the journal. Only the collector retains the first accounting failure as sticky
for later barriers; it invalidates its cached journal on failure so subsequent
work reloads persisted state.

Close is shared and clone-safe: the first caller stops append admission and
queues shutdown after admitted appends; every caller awaits the same worker
completion. The worker unsubscribes, drains queued bus events, closes the
stream, and reports completion. Joining this completion before terminal
publication preserves the existing shutdown and finished-marker ordering.

On open, an existing unterminated tail is preserved, not truncated. Before
new records, the worker writes `!\n` to invalidate that tail for recovery.
The seal shares the batch's flush or sync; it is not synced separately.
A bare newline could incorrectly commit valid but unterminated JSON usage.
`LogRelay` still adds child prefixes, and the debug subscriber remains an
independent consumer. The store has no log-specific API.

Clients construct one `GremlinView::from(id)` per follow and use its typed
`open_log()`, `is_finished()` and `exit_code()` accessors; they never obtain a
store handle or name blobs. `open_log()` returns a `StreamReader` implementing
`Read + Seek` through `StateStore::read_stream`, without a file handle or cached
bytes. Seeking from the end uses the current visible length. Logs are created
only when the run first logs; before that, `open_log()` returns `NotFound`.
Deleting a run makes the next read fail and ends its follow. The CLI and
`daemon_client::LogFollow` share a byte-only `LineFollower` for tailing and
incremental reads. The TUI only renders the lines returned by `LogFollow`.
Missing logs are retried on the next tick; there is no socket fallback or
live log subscription. Session sockets do not forward `LogLine` events.

Completion relies on the finished-marker guarantee in the state-store section:
check `is_finished()`, perform the final read, and report `exit_code()`.
Following stays on the opened attempt; opening another follow selects the
latest attempt. The daemon has no log op. Explicit watch attachments are a
separate display path and are unchanged here.

### 9.5 How it is wired

Global wiring lives in `gremlins::events`
(`crates/gremlins/src/events/concrete.rs`), bridging the generic `Bus<P>` and
`EventKind`:

- `init_bus()` — one-time construction only. Emitters and subscription helpers
  never start background tasks.
- `emit_corr_event(prefix, EventKind)` — emits with the producer's captured
  run or daemon correlation identity; it does not infer routing from payloads.
- `emit_corr_event_async(prefix, EventKind).await` — awaits delivery with that
  identity. The `_with_context` variants also carry descriptive `EventContext`.
- The daemon bus logger converts `log` records at every level into `LogLine`
  events with only a `d:<subsystem>` identity. There is no
  `LogLine` → `log` forwarder: subscriber output must not feed the logger again.
- Daemon startup installs the bus logger and wires lossless daemon-root file
  subscribers when the root is available. Those subscribers write daemon files
  such as `executor.log`; per-run `RunLog` workers remain separate.
  Bootstrap buffering and CLI/TUI logging follow the exceptions in §9.1.
- `subscribe_run_backpressured(id, bound)` — a bounded per-run subscription
  for internal consumers, not the viewer-watch forwarding contract.
- `subscribe_all()` — lag-tolerant subscription matching both run and daemon
  roots; it is not the lossless daemon file-logging subscription.
- Viewer watches subscribe independently with lag-tolerant delivery; a stalled
  viewer does not backpressure the producer.

Socket connection helpers (`SharedWriter`, `ConnectionGuard`) live in
`crates/gremlins/src/executor/supervisor/connection.rs`; Unix-domain socket and
daemon-lock helpers live in `crates/gremlins/src/executor/socket.rs`, not the
bus crate.

### 9.6 Live-only passive watch and separate execution input

Watch uses `op: "watch"` on a dedicated connection and receives `watched`.
The optional `stage` and `stage_run_id` selectors filter native display and
stage lifecycle records; parent run-terminal events still close a selected
watch. Agent display, exec output, and log lines share this read-only path.
Watch is lag-tolerant: gaps are explicit `lagged` records, not producer
backpressure. Correlation and payload run ids are checked, and sibling output
does not consume a filtered watch's mailbox capacity. Watch never claims input
or pauses execution. Commands on a watch connection are rejected.

Wire `attach` is rejected on both global and verified session auxiliary routes,
including its old run/conversation scopes and debugger mode. Display does not
publish a writable flag or an attachment nonce. Descriptive `stage_type` and
invocation identity do not authorize input.

The server `stage_stream` operation/module and CLI legacy stage-stream client
are retired. The producer-side `executor/stage_boundary.rs` remains. The CLI
`follow_run` opens a live-only watch, validates `watched`, and displays subsequent
native events. Watch does not load prior output or fall back to persisted tails.
On reconnect, clients show `reconnecting` / `reconnected` and re-read persisted
active invocations rather than reconstructing lifecycle state from bus history.
History comes only from the run's StateStore blobs.
Operational log follow is separate: it reads the run's ordinary log blob through
`GremlinView::open_log()`.

Control uses separate `op: "input"`, resolving a live inbox once by run id and
`stage_run_id` (with optional stage validation). It acquires a supervisor-owned
exclusive claim on the canonical execution and acknowledges `input_bound`.
Only `message`, `pause`, `step`, `resume`, and `bail` enter the execution inbox;
`detach` only closes the transport. The binding cannot retarget a successor.
Dropping it releases the claim without synthesizing resume or any other command.
Receipts distinguish `queued` from `delivered`/`dropped`; a full or revoked inbox
rejects rather than silently redirecting input.

Targeted `chat` is a one-shot correction through the same exact inbox and
controller claim, not a debugger attachment or persistent prompt queue. Its
target nonce is a registration freshness check, not an attachment lease; the
claim is released after enqueue. Chat-gremlin input requires the verified owning
session, never a request-supplied ownership assertion. Untargeted `chat` is only
an idle new-turn prompt and is rejected while a turn is active or preparing.

See the [protocol reference](docs/attachment-protocol.md) for wire details.
These design notes make no test-suite or manual watch/debug verification claims.

### 9.7 Relationship to the chat backend

The bus is the transport layer that makes the chat backend (§10) thin. The
agent loop emits stream events at their origin; the chat supervisor
subscribes independently and forwards them to the front-end. The agent
loop has no knowledge that a chat subscriber exists — it emits events
whether or not anyone is listening. This is the same principle that lets
logs, telemetry, and the interactive debug session all consume the same
events through their own subscriptions.

## 10. Chat backend

A chat is a gremlin — a persistent one with an unbounded chain of Agent stages.
Each user message appends a new stage to the chain; each stage runs a fresh
agent loop (§3.1) to completion. The daemon owns all context management.
Front-ends are thin clients that send text into a gremlin and stream events
back out.

### 9.1 A chat is a gremlin owned by a session

A chat gremlin lives in the run map alongside pipeline gremlins, appears in
`gremlins ls`, and supports inspection and lifecycle operations such as `stop`,
`info`, and `log`. New prompts address the **session** that owns the gremlin;
active corrections instead name its exact execution and require that owning
session. The session dies (reaping the gremlin) when the front-end disconnects
or closes the session.

A chat gremlin's definition is built programmatically at creation time and
grows with every user message — each turn appends a new Agent stage to the
chain. The definition is never written to `.gremlins/`; it lives in the
ephemeral gremlin's state directory as an internal execution snapshot.

### 9.2 Daemon owns context; front-ends are thin

The TUI (or any front-end) first creates a session:

```json
{"op": "create_session"}
```

The daemon replies with a session id, session socket name, and reserved
`chat_run_id`. New conversation prompts are sent on that session socket only
when idle:

```json
{"op": "chat", "session_id": "sess-…", "text": "<user message>"}
```

New prompts carry no history, transcript, or tool records. The daemon owns
conversation context. The front-end uses `chat_run_id` to observe bus output and
exact invocation identity to submit active corrections through separate input.
Untargeted prompts are not a correction path or a queue for a busy turn. When a
session dies, its chat gremlin dies with it.

This makes the chat backend front-end-agnostic: the TUI, a CLI one-shot
(`gremlins chat <id> "message"`), a web dashboard, or an API all speak the
same protocol: create a session, then address it by session id.

### 9.3 Per-turn Agent stages with full context

Each turn is a complete Agent stage — a fresh agent loop with a fresh model
context, per §3.1. Context flows from one stage to the next through the
artifact registry, in the form of the full message array from the previous
stage.

After stage N completes:

1. The daemon serializes the agent loop's accumulated message array — system
   prompt, user messages, assistant responses, tool calls, and tool results —
   as a structured artifact (`artifact://conversation.json`).
2. Stage N+1 prepares its agent loop with this message array pre-populated.
   The new user prompt is appended as the next user message, and the loop
   proceeds from there.
3. The model sees the previous conversation with proper role attribution:
   its own assistant messages are in the assistant role, tool calls and
   results are in the tool/tool_result roles, not flattened into a system
   prompt transcript.

```
Stage N agent loop:                    Stage N+1 agent loop:
  [system]                                [system]
  [user: "fix the login bug"]             [user: "fix the login bug"]    ─┐
  [assistant: "I'll read auth.rs"]        [assistant: ...]               │
  [tool: Read auth.rs]                    [tool: Read auth.rs]           │ pre-populated
  [tool_result: (120 lines)]              [tool_result: ...]             │ from artifact
  [assistant: "The bug is in..."]         [assistant: ...]               │
  [tool: Edit auth.rs]                    [tool: Edit auth.rs]           │
  [tool_result: "ok"]                     [tool_result: "ok"]           ─┘
  [assistant: "Done."]                    [user: "add rate limiting"]    ← new
                                          [assistant: ...]               ← new turn
```

This is not API-level session resumption — there are no provider-specific
session IDs, no shared HTTP connections. It is content-level: the messages
from stage N are replayed as prefix messages in stage N+1's ChatCompletion
request. Every provider supports it, and prompt caching benefits naturally
from the stable prefix (system prompt + history).

### 9.4 Pause between stages

The chat task waits after each Agent stage completes for the next idle prompt.
When a new untargeted message arrives, the daemon appends a stage to the
definition and runs it. This prompt queue is distinct from an active execution's
input inbox; it is not an attachment or debugger pause mechanism.

From the gremlin's perspective it is one continuous run — one `state.json`,
one stage cursor, one artifact registry, one worktree. It simply has an
unbounded definition that grows as the conversation progresses.

### 9.5 History rollback

Because each turn is a discrete stage, rolling back is truncating the stage
chain at any point. The daemon drops stages after the truncation point,
rewinds the artifact registry to the snapshot at that point, and sets the
stage cursor. The next user message resumes from there. No message editing,
no partial rewrites — the boundary is the stage boundary.

`/clear` (or `/new`) closes the session and opens a fresh one. The old
session's chat gremlin is torn down immediately — cancelled, reaped, and
removed from the run map — rather than remaining inspectable.

### 9.6 Relationship to the TUI

The TUI (§8) is one front-end for the chat backend. It creates a session,
sends `{"op": "chat", "session_id": "sess-…", "text": "..."}` on that
session socket when idle. HOME, whether selected or parked, shows eligible
records from its own run's log in order from the start of the run: reasoning
chunks, tool results, response text, and turn completion become transcript
widgets. The daemon client installs one reader before sending a prompt or
background wake and reuses it across turns. If an authoritative acknowledgment
changes the run identity, it stops the old reader before publishing the new
identity, then reads the new run from byte zero. Clear, retirement, and close
stop delivery promptly. Active corrections lazily bind exact input instead of
sending another untargeted prompt. The daemon remains the authority for
conversation context; the TUI retains display state, not model history.

### 9.7 Stream delivery contract

HOME delivery is log-backed and lossless under display backpressure. The run's
sole log writer receives lossless bus events and retains failed display batches
for retry, including partially written batches. The daemon client's HOME reader
reads complete records in bounded batches on blocking threads and awaits room
on the one session event channel before reading more. A stalled display does
not slow the agent or drop transcript records. Identical consecutive records
remain distinct; child-run records are excluded. Incomplete lines wait for more
bytes; undecodable lines are logged and skipped without transcript notices.
The reader polls every 50 ms, both during turns and while idle, retrying missing
runs/logs and transient read failures without losing its position. No live
fallback is used: if log writes never recover, HOME cannot show the turn's end,
and reset remains the way out.

Internal live stream producers await bounded-channel capacity rather than
dropping events; slow lossless internal subscribers can therefore slow the
agent loop. Cancellation races awaited producer sends so they unwind promptly.
Watch is separate from HOME: its passive live subscriptions are lag-tolerant,
may skip events, and report delivery gaps. The Watch tree and inline log pane,
other selected conversations, CLI watch, and replay retain their own delivery
contracts. HOME has no persisted cursor or transcript restoration across TUI
launches.
