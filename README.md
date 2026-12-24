# gremlins

Background coding-agent gremlin definitions that plan, implement, review, and land work
end-to-end. Given a goal or GitHub issue, a gremlin runs the full
plan → implement → review-code → address-code cycle unattended, writing
artifacts to the per-user state directory and optionally opening a pull
request. A fleet manager tracks running, stalled, and finished gremlins and
provides stop / land / close operations.

**Status: brand-new and a bit janky.** This is a fresh project, actively
shaped by daily use. Expect rough edges — stream timeouts, the occasional
merge conflict from parallel gremlins, a few stages still finding their
final shape. Bug reports, ideas, and PRs are all welcome.

---

## Using gremlins across multiple repos

When you run `gremlins launch`, the launcher captures the current working
directory's repo root via `git rev-parse --show-toplevel` and stores it as
`project_root` in the gremlin's `state.json`. That value pins the worktree
base, child process cwd, and definition discovery for that gremlin's lifetime.

**To work on a different repo: `cd` there, then `gremlins launch`.** There is
no `--project-root` flag; the cwd at launch time is the contract.

**Fleet view** (`gremlins`) shows gremlins from all repos by default.
Pass `--here` to filter to the current repo's `project_root`.

**Definition discovery** walks from the launching cwd, so `.gremlins/`
overrides in each repo apply to gremlins launched from that repo.

**Queue caveat**: there is one global queue and the runner's cwd is frozen at
`gremlins queue run --detach` time. To queue work against a different repo,
prefix the command with `cd`:

```sh
gremlins queue add "cd /path/to/other-repo && gremlins launch gh --plan '#42' --wait"
gremlins queue add "cd /path/to/other-repo && gremlins land <id>"
```

**State isolation**: each gremlin's state lives under its own directory
under the per-user state root, so two repos
can have running gremlins simultaneously without interference.

---

## Runtime CLI prerequisites

- `gh` — [GitHub CLI](https://github.com/cli/cli#installation)
- `git` — [Git](https://git-scm.com/downloads) (pre-installed on most systems)

Hosted providers require credentials. For example, `openai`, `xai`, and `openrouter`
read `OPENAI_API_KEY`, `XAI_API_KEY`, and `OPENROUTER_API_KEY`, respectively.

**ChatGPT subscription:** Set `model: chatgpt/gpt-5.4` and supply a ChatGPT access
token via `CHATGPT_ACCESS_TOKEN` or the `chatgpt.token` field in `providers.yaml`.
The environment variable takes precedence. These static tokens are not refreshed.
OpenAI API keys are not accepted.

**ChatGPT sign-in and sign-out:**

- `gremlins auth chatgpt login` signs in through the browser; add `--device-code`
  to force device login (also used when no browser is available). The record is
  stored per user under `<user config root>/credentials/chatgpt.json`.
- Static credentials win: `CHATGPT_ACCESS_TOKEN`, then `chatgpt.token` in
  `providers.yaml`, then the stored sign-in. Login refuses while a static one is set.
- Runs and delegated Tasks check the stored sign-in before each model request
  and refresh it when needed. They never prompt for login.
- `gremlins auth chatgpt status` shows the selected source and local record
  (account, access-token expiry) without contacting the provider. An expired token
  may still refresh; an unexpired one does not prove a live subscription.
  Unreadable records exit nonzero.
- `gremlins list-models chatgpt` prints the models your subscription offers, one
  `model://chatgpt/<slug>` per line. `gremlins list-models copilot` prints the
  Copilot chat catalog IDs as `model://copilot/<id>` URIs. These are catalog
  entries, not a guarantee that your account can use every model. Both commands
  print copyable URIs without headings:

  ```
  gremlins list-models chatgpt
  gremlins list-models copilot
  ```

- `gremlins auth chatgpt logout` revokes and removes the stored sign-in only. It
  exits nonzero if revocation is unconfirmed (the record is still removed) or the
  store fails. It leaves static credentials and in-flight requests alone. After
  removal, the next request using stored OAuth needs a new sign-in.

Manual smoke check (consenting operator, isolated config root): log in with the
browser, complete a ChatGPT run, run `status`, then `logout`; repeat with
`login --device-code`. With no static credentials, a fresh run after logout should
say to run `gremlins auth chatgpt login`. This is not an automated test.

### Microsoft Foundry

```sh
gremlins auth foundry login
```

Configure one Microsoft Foundry resource for Claude and GPT deployments through
Entra ID with this interactive setup command.

Setup uses Azure CLI to discover subscriptions, resources, and deployments.
Discovery offers only deployments with chat completion and lists the others as
not offered, with their enabled capabilities. Pickers accept names or numbers;
subscriptions also accept IDs, and deployments accept a comma-separated mix or
`all`. If needed, setup offers to run `az login`. Discovery requires permission to **list**
those Azure resources; inference permission alone may not allow discovery. Without
Azure CLI or listing access, enter the endpoint, deployment names, protocols, and
authentication mode manually using the Azure / Microsoft Foundry portal. Manual
setup needs only invoke permission, not listing permission.

Setup runs only when invoked; normal execution never prompts for setup or runs
`az login`. It writes only after setup is complete and asks before replacing an
existing Foundry connection. Replacement changes the Foundry connection in
`providers.yaml`, preserving other providers. It does not test inference or store
API keys or pasted tokens. Use `gremlins auth foundry test` to verify access
(with billable requests).

For noninteractive use, hand-write the connection in
`~/.config/gremlins/providers.yaml` instead:

```yaml
foundry:
  resource: my-resource        # or endpoint: https://... (exactly one)
  auth: cli                    # cli | client-secret | managed-identity | default
  deployments:
    claude-sonnet: anthropic-messages
    gpt-5: openai-responses
```

`auth` selects Entra ID authentication: `cli` uses Azure CLI credentials,
`client-secret` uses service-principal credentials, `managed-identity` uses a
managed identity, and `default` uses the default credential chain. Omitting
`auth` selects `default`. Foundry supports Entra ID only, not API keys or pasted
tokens. There are no Foundry environment-variable overrides; the selected
credential provider may read its usual environment, such as `AZURE_CLIENT_ID`.

Supply exactly one of `resource` or `endpoint`. A resource name expands to
`https://<resource>.services.ai.azure.com`; an endpoint URL is normalized to its
origin. The connection derives the Messages and Responses routes from it.

Reference deployments as `foundry/<deployment>` (or
`model://foundry/<deployment>`). Deployment names are arbitrary: each one must be
mapped explicitly under `deployments` to either `anthropic-messages` or
`openai-responses`. The deployment name never determines its protocol.

```sh
gremlins list-models foundry
```

This lists the configured deployment names in sorted order without contacting
the resource. Parsing and validating pipeline model references requires neither
this configuration nor Azure credentials; the connection is loaded when a backend
is built for execution.

#### Check sign-in and deployment access

```sh
gremlins auth foundry status
gremlins auth foundry test
gremlins auth foundry test claude-sonnet
gremlins auth foundry test gpt-5 --yes
```

- `status` is local-only: it shows the configuration path, normalized endpoint,
  selected authentication mode, relevant environment-variable names as set/unset
  (never their values), and configured deployment model references, protocols,
  and inference URLs. There are no environment overrides for the configuration.
  It makes no network requests, exposes no secrets, and attempts no sign-in or
  inference. `gremlins auth foundry test` verifies access.
- `test [DEPLOYMENT] [--yes]` tests the named configured deployment, or **all**
  configured deployments when omitted, without interactive selection. An unknown
  name is rejected with a list of configured names. Each selected deployment
  receives one small **billable inference request** using its configured protocol.
  A warning and confirmation (`y`, or `--yes`) come before any sign-in attempt.
  Nonterminal stdin is refused unless `--yes` is supplied; rerun with `--yes`.
  After confirmation, the command checks Entra ID sign-in once, then tests each
  deployment sequentially, printing `✓ name` or `✗ name: kind: detail` and a
  suggested next step. Any failure causes a nonzero exit.
  It does not launch an Azure login flow, store a pasted token, or change
  `providers.yaml`. For `auth: cli`, sign in first with `az login`.

Failed sign-in checks and deployment tests report a failure kind, detail, and
suggested next step. The kinds are:

| Kind | Meaning / next step |
|---|---|
| `SignIn` | Credentials could not be acquired or accepted; check the selected authentication mode and sign in again. |
| `Permission` | The identity lacks access; check the resource's inference permissions and role assignments. |
| `UnknownDeployment` | The deployment is not configured or cannot be found; check its name and deployment mapping. |
| `UnsupportedApi` | The configured API is unsupported; check the deployment's protocol mapping and service support. |
| `Throttled` | Rate or quota limits were reached; wait or check available quota before retrying. |
| `Connectivity` | The endpoint could not be reached; check endpoint, DNS, network, and firewall settings. |
| `Other` | Another error occurred; use the reported detail and next step to investigate. |

No Foundry logout command is provided: credentials remain owned by Azure CLI,
service-principal configuration, managed identity, or the default credential
chain, rather than a Gremlins sign-in store.

## Dev install

```sh
cargo build
```

## Make targets

| Target | What it runs |
|---|---|
| `make test` | All workspace Rust tests with all features + bats tests in `.gremlins/bin/tests/` |
| `make test-rust` | `cargo nextest run --workspace --all-features` |
| `make test-overlay-tools` | `bats .gremlins/bin/tests/` |
| `make fmt` | `cargo fmt --all` |
| `make fmt-check` | `cargo fmt --all -- --check` |
| `make clippy` | `cargo clippy -q --workspace --all-targets --all-features -- -D warnings -A deprecated` |
| `make check` | fmt-check + clippy + cargo check |

Rust tests require [cargo-nextest](https://nexte.st/docs/installation/)
(`brew install cargo-nextest` on macOS).
Overlay script tests require [bats-core](https://github.com/bats-core/bats-core).
Install it with `sudo apt-get install bats` (Debian/Ubuntu) or
`brew install bats-core` (macOS) before running `make test`.

## TUI selected conversation

In `/watch`, move with `j`/`k` or the arrow keys and press `Enter` to
select a conversation. Watch Enter is the only selection path: the overview
shows one row per run, and Enter opens its aggregate output. In an expanded
stage tree, the root opens the aggregate; an agent or exec stage with exactly
one recorded execution selects that invocation. Multiple executions have
individually selectable numbered rows; their parent stage is inert. Stages
without executions, other stage types, Task rows, and child rows are inert.
Selection does not pause execution or open input. Select the
session chat run row to return to session chat; it is available even before
its first turn. The CLI `gremlins debug` command below is separate: it sends
exact invocation input, not TUI selection.

Ordinary text in the selected chat corrects the **same execution** through exact
input; it does not implicitly resume, launch a replacement, or start a separate
chat turn. Explicit run
controls remain `/stop <id>` and `/resume <id>` (or `s`/`r` in watch).
Switch conversations through Watch Enter; composer drafts and cursor positions
are preserved per target. Leaving releases local input, not the execution:
it neither resumes nor cancels it. Session chat continues streaming in the
background while another conversation is selected. `/exit` is not a TUI
command; return through the session chat row in Watch.

An exact agent invocation enables the composer as a UI hint. Input binds lazily
on submission and can still reject stale targets, unsupported backends, or a
competing controller. Exec stages are read-only.

The inline watch log pane remains separate: `Ctrl+W` (or `Ctrl+O`) toggles it
inside `/watch`; `Ctrl+W` from chat enters watch. `Esc` closes the pane first,
then returns to chat. The stage tree comes only from the run's saved
`definition.json`. While it loads, only the root is shown; a load failure
keeps that root and displays an error. Live invocations outside the saved
structure do not create synthetic leaves. Discovered owned children wait for
their run listing; only truly unowned live sources appear as temporary run
aggregates.

## CLI observation and debug input

Use Bash to inspect a run and discover concrete invocation IDs:

```sh
gremlins info RUN
gremlins watch RUN --snapshot
```

`watch` emits JSONL, not a TUI. It is live and read-only: it takes no input
lease and accepts no input commands. `--stage PATH` filters by dot-separated
stage path and its subtree: `inspect` includes `inspect.plan`, not `inspection`.
`--stage-run-id ID` filters by exact invocation (the filters can be combined).
Without `--snapshot`, watch follows live output. With `--snapshot`, it replays
retained history and exits at `replay_checkpoint`, even while the run stays live.

The stream starts with `watched`. Retained event frames include `run_started`,
`stage_boundary`, `stage_transition`, display/output events, and run lifecycle
frames `run_completed`, `run_failed`, and `run_stopped`. Events carry `sequence`
and `run_id`, plus `stage_run_id` and stage metadata when available. A
`stage_boundary` carries `stage`, `stage_type`, and `active`.
`history_gap` with reason `history_incomplete` and a checkpoint with
`complete: false` mean replay is incomplete, **not that the run or stage is
empty**. Check `through_sequence` and `evicted_through_sequence`; live lag is
reported as `lagged` with `skipped`. Do not treat retained replay as a full transcript.

For input, choose a `stage_boundary` with `active: true` and
`stage_type: "agent"`, whose invocation is not known to have ended (for example,
a later boundary with `active: false`). Copy that frame's exact `run_id` as
`SOURCE` and `stage_run_id` as `INVOCATION`; do not substitute the requested
parent run, a stage name, a run prefix, or an inferred current stage.
`stage_type` is descriptive metadata, not a writable capability, input
authorization, or guarantee of backend support or continued liveness. There is no
writable display flag: only an exact live input bind can establish input support.

```sh
printf '%s\n' 'message' | gremlins debug SOURCE INVOCATION
gremlins watch SOURCE --stage-run-id INVOCATION
# Optional bounded read:
gremlins watch SOURCE --stage-run-id INVOCATION --snapshot
```

Debug is input-only: it does not stream agent output or create an output
subscription. Read output separately with `watch` as above. If input is rejected
because the backend is unsupported or the invocation has ended, report the exact
rejection. Never retry against a replacement invocation or launch a replacement
execution to deliver the message.

Each plain text line sends a message; it does not implicitly resume execution.
The debug input commands are:

| Input | Effect |
|---|---|
| `/pause` | Pause execution |
| `/step` | Advance one step |
| `/continue` | Explicitly resume execution |
| `/quit [reason]` | Bail, with an optional reason |
| `/exit` or EOF | Close local input only; do not resume or bail |

On local close, debug waits for the final receipt for submitted input. A
`queued` receipt means accepted into the queue, not delivered to the agent.
These commands belong to CLI debug stdin, not agent tools or TUI slash commands.

Input binding takes the supervisor's exclusive controller claim for that exact
invocation. Competing input or targeted chat receives `controller_busy`; watchers
never contend. Closing input releases only that claim, without resuming or
cancelling the execution. A paused invocation stays paused. Targeted chat shares
the same inbox and short-lived claim; untargeted session chat is a new prompt only
while idle, and is rejected while a turn is in progress.

The old daemon wire `attach` operation is rejected on both global and verified
session auxiliary sockets. Watch selection does not restore legacy debugger
attachment. See the
[protocol reference](docs/attachment-protocol.md) and
[code-size/ownership audit](docs/plan11-code-audit.md).

### Live log levels and launch-time capture

`RUN` is a gremlin ID; `DEFINITION` is a pipeline name. Use Bash:

```sh
gremlins log-level                              # Query the daemon level
gremlins log-level debug                        # Change it without restarting
gremlins log-level --id RUN                     # Query a live run's effective level
gremlins log-level --id RUN debug               # Change that run without restarting
gremlins launch --log-level debug DEFINITION    # Capture debug lines from the start
```

Daemon control, live run control, and the launch flag accept exactly the lowercase
values `off`, `error`, `warn`, `info`, `debug`. Omitting the positional level from
`log-level` queries the selected target; it does not reset it. Run queries and
updates require a running gremlin.

The scopes are independent:

- **Daemon:** governs daemon diagnostics, including `executor.log`. A live change
  lasts for that daemon process. Startup reads `GREMLINS_LOG_LEVEL`, defaulting to
  `info`; `RUST_LOG` does not take precedence. This does not initialize run levels.
- **Run:** uses its explicit level, otherwise the nearest explicit ancestor run
  level, otherwise `info`. Thus a new root run without an override is at `info`
  even when the daemon is at `debug`. An explicit launch or live setting is saved
  with the run and reapplied on resume.

The run threshold filters future `LogLine` events by severity. Even `off` does
not suppress lifecycle or streaming events. Turning on debug partway through a
run only captures future debug lines; use the launch flag to capture them from
the start. Raising verbosity cannot recover filtered history.
`gremlins log RUN --corr PREFIX` selects already recorded history, not what gets
recorded. For a temporary diagnostic change, query first, then restore the
previous level on the same target afterward. For a run that inherited its level,
restoring that effective value saves an explicit override; it does not restore
inheritance. Avoid overriding the run level if inheritance must be preserved.

## CLI subcommands

Invoked as `gremlins <subcommand>`. The authoritative list and per-subcommand
description lives in the CLI dispatch table.

| Subcommand | Purpose |
|---|---|
| `launch <name>` | Launch a Markdown pipeline by definition name (`gremlins launch --list` to see available) |
| `validate <name>` | Validate a definition and print its expanded stage tree |
| `bundle <name>` | Print the expanded definition as JSON |
| `resume` | Re-spawn an existing gremlin from its recorded stage |
| `stop` | Send SIGTERM to a running gremlin and wait for it to exit |
| `land` | Execute a committed land block from the caller's directory |
| `rm` | Ask the daemon to remove a gremlin's workspace and scratchpad; `--purge` also best-effort deletes confirmed state attempts |
| `close` | Mark a gremlin as closed (hidden from default view) |
| `log RUN [--corr PREFIX]` | Read recorded log history with optional correlation filtering; does not change capture verbosity |
| `log-level [LEVEL]` | Query the daemon level, or set it to `off`, `error`, `warn`, `info`, `debug` without restarting |
| `log-level --id RUN [LEVEL]` | Query a live run's effective level, or save and apply `off`, `error`, `warn`, `info`, `debug` for that gremlin ID |
| `info <run>` | Show run details |
| `watch <run> [--stage PATH] [--stage-run-id ID] [--snapshot]` | Read-only JSONL observation; stage filter includes the path's subtree; snapshot exits at replay checkpoint |
| `debug <run-id> <stage-run-id>` | Send stdin input to an exact agent invocation |
| `ack` | Acknowledge a gremlin waiting for human input |
| `skip` | Skip a gremlin waiting for human input |
| `queue` | Manage the gremlin launch queue |
| `prompt-for-assistant` | Print the assistant setup prompt to stdout |
| `artifacts` | Inspect artifact keys and bindings |
| `clean` | Ask the daemon to remove a gremlin's filesystem assets; `--keep` preserves closed state |

`rm` and `clean` require a running daemon and refuse registered runs; stop the
run first. Both use the same daemon teardown operation, serialized against other
mutations for that run ID. Clean commands from the recorded definition run before
the workspace and scratchpad are removed. By default, `rm` retains state with a
`closed` marker, while `clean` purges state; use `rm --purge` or `clean --keep` to
change that choice. Purge removes only namespaces whose checkpoint unambiguously
confirms the requested ID. Ambiguous, unsafe, or changed entries are retained;
physical failures are best-effort and reported as warnings in the daemon log.
Cleanup commands are acquired only from a safely confirmed attempt. Connection
failures and unconfirmed replies are errors: neither
command cleans up locally or reports success without daemon confirmation.
`rm --all` continues past ineligible runs and individual removal errors.

For example, filter log history to a stage subtree:

```sh
gremlins log RUN --corr 'r:RUN:s:inspect'
```

Correlation fields `r` (run), `s` (stage path), and `k` (task) include
dot-boundary descendants: `inspect` matches `inspect.plan`, not `inspection`.
Other fields, including `x` (invocation), match exactly; omitted fields are
wildcards. A run filter includes child runs. Correlation filtering is CLI-only;
TUI `/log` remains unfiltered.

### `queue` sub-subcommands

| Sub-subcommand | Description |
|---|---|
| `add [--run] <command>` | Add a command to the queue; `--run` also starts the runner if idle |
| `list [--watch] [--json]` | List queued items |
| `run [--once] [--poll-interval SEC] [--detach]` | Start the queue runner |
| `requeue [--done]` | Move failed (and optionally done) items back to pending |
| `clear [--failed\|--done\|--pending\|--purge\|--item STEM]` | Remove items from the queue |
| `set-state <state> --item STEM` | Manually transition a queue item to a different state |
| `stop` | Stop the detached runner |

### Launch flags

#### Universal flags

These flags are accepted by every gremlin definition:

| Flag | Description |
|---|---|
| `--description <text>` | Human-readable description stored in state |
| `--gremlin-id <id>` | Use a specific gremlin id (must match `[A-Za-z0-9_-]+`) |
| `--parent <id>` | Parent gremlin ID (used by boss to track child ownership) |
| `--print-id` | Print the gremlin ID to stdout after launch |
| `--print-id-only` | Print only the gremlin id on stdout; suppress the launch banner |
| `--wait` | Wait for this launched pipeline's first outcome; accepts placement before the definition or after definition arguments. Prints and flushes the run ID immediately, with no further stdout. |
| `--base-ref <ref>` | Git ref to branch the worktree from; defaults to `"HEAD"` (current branch). When the definition declares an `arguments.base_ref` header setting, this flag overrides it. |
| `--model <spec>` | `provider/model` string supplying the definition default only when the Markdown header has no `model` |
| `--telemetry` / `-v` | Enable per-turn telemetry (TTFT, token counts, cache hit ratio) in the gremlin log |
| `--log-level LEVEL` | Reserved launch option, not a pipeline argument: save the run threshold from launch (`off`, `error`, `warn`, `info`, `debug`, exact lowercase). Example: `gremlins launch --log-level debug DEFINITION`, where `DEFINITION` is a pipeline name. |

With `--wait`, stdout contains only the immediately flushed run ID; diagnostics
use stderr. The command waits for this launch's first pipeline outcome, including
for ephemeral runs, not for a child or a later resume. Shell exit codes are:

| Code | Meaning |
|---|---|
| `0` | Confirmed pipeline success |
| `1` | Confirmed run failure (not the stage's exit code) |
| `2` | Invalid invocation, including invalid definition arguments |
| `3` | Bail |
| `4` | Explicit stop |
| `5` | Launch failed or outcome cannot be confirmed, including a lost connection |
| `130` | Ctrl-C while waiting; the run continues unchanged |

An accepted launch alone is not success. Bail and stop end this wait even if the
same ID is immediately resumed. Without `--wait`, launches remain detached.

#### Per-definition flags

Additional flags are generated from the header's `arguments.<name>` settings.
Each argument becomes a `--<name>` flag, with optionality and defaults declared
in its type expression. For example, `gh` declares `plan` and `instructions`, so
`gremlins launch gh --help` shows `--plan` and `--instructions`. Run
`gremlins launch <name> --help` to see the full list for a given definition.

## Definition configuration

Gremlins are Markdown documents: prompts and commands are written directly,
while headings show the stage tree. For the complete syntax and runtime binding
rules, see the [Gremlin Definition Reference](crates/gremlins/src/clients/mischief_dsl.md).

### Project guidance

Agent stages automatically load `AGENTS.md` from the working-directory root,
using `CLAUDE.md` only when `AGENTS.md` is missing, empty, unreadable, or
ineligible. Only regular files whose canonical paths stay within that root are
eligible; parent and nested directories are not searched. Guidance is
capped at `max_tool_output_bytes` (`max-tool-output-bytes` in settings, default
64,000 bytes), with oversized content truncated. Pipeline agent stages load it
for each stage; chat loads it only on the first turn.

### Write your first gremlin

Create `.gremlins/summarize.gremlin.md`:

````markdown
---
description: Summarizes the latest commit for a reviewer. Use to explain what just changed.
---

# @bootstrap

```launch
git -C "$GREMLINS_PROJECT_ROOT" worktree add --detach "$GREMLIN_WORKDIR" HEAD
```

# @agent summarize

```config
outputs.summary: artifact://summary.md
```

Read the latest commit and write a plain-language summary for a reviewer to
{summary}.

# @land

```clean
git -C "$GREMLINS_PROJECT_ROOT" worktree remove --force "$GREMLIN_WORKDIR"
```
````

Then inspect the definition before launching it:

```sh
gremlins validate summarize
gremlins launch summarize                          # prints the run id
gremlins artifact <id> artifact://summary.md       # read the result
gremlins rm <id>                                   # runs the clean fence
```

`gremlins validate` prints the resulting stage tree. A run starts in an empty
directory, `$GREMLIN_WORKDIR`; the `launch` command checks the project out there.
A gremlin that does not need the project can omit the bootstrap. A body with no
stage markers is a single agent stage named `agent`. Once you add a marker, prose
before the first marker becomes documentation that no model sees.

### Files and discovery

```text
.gremlins/
  local.gremlin.md              # pipeline: gremlins launch local
  stages/
    review-change.gremlin.md    # recipe: invoked with @use
  prompts/                       # shared prompt files
  bin/                           # supporting scripts, captured with the definition
```

The part before `.gremlin.md` is the definition name. Discovery searches the
selected overlay before the project's `.gremlins/`; other files in those
locations are not definitions. Agents see each pipeline as `name — description`.
`@use` resolves recipes under `stages/` and splices their stages into the
current tree. It does not resolve pipelines or fall back to built-in stage
kinds. A definition can also be launched by path.

`gremlins bundle` prints expanded JSON, and a run stores that expanded snapshot
as `definition.json`. A `.json` file can also be launched by path; expanded JSON
is machine output, not the authoring format. Like prompt files, scripts under
the overlay's `bin/` are saved at launch. Each execution materializes the saved
scripts into a temporary directory exposed as `${GREMLINS_BIN}`. Use that
variable instead of a project or state-directory path; the directory is removed
when the last run handle is dropped. Resume and `gremlins land` use the run's
own saved copy, not later edits to the overlay's `bin/`. To fix a script in a
stopped run, edit the file under `bin/` in that run's state directory, then
resume. The project's scripts are unaffected.

### Project settings

Commit `settings.yaml` beside your gremlin definitions in the project's overlay
(normally `.gremlins/settings.yaml`). It configures models and limits for that
project's runs and chat, layered over `~/.config/gremlins/settings.yaml`.
Use `/config` in the TUI to show the models chat and runs resolve to, the other
settings in effect for the current project, and the files read. Under `runs`,
`model-by-stage` beats `default-model-by-stage`; a definition or `--model` can
choose other models.

The project file accepts `default-model`, `tui-model`, `default-model-by-stage`,
`default-task-models`, `model-profiles`, `skill-overrides`, `max-tool-output-bytes`,
`max-prompt-bytes`, `compaction`, `done-nudge`, `landscape`, `read`, `backoff`, `hooks`, and `scratchpad`.
Unknown keys are errors. `paths` configures the daemon and is an error in a project file, with
any value; set it only in the user's `~/.config/gremlins/settings.yaml`.

For each setting, precedence is project file, user file, environment variable,
then built-in default, with these merge rules:

- `default-model-by-stage`, `default-task-models`, and `skill-overrides` merge
  entry by entry; project entries win.
- `model-profiles` merge by name. A project profile replaces the entire user
  profile of that name, rather than inheriting its fields. A project can refer
  to a profile defined only in the user file.
- `hooks.pre-tool-use`, `hooks.post-tool-use`, and `hooks.stop` append separately:
  user hooks run first, followed by project hooks in declaration order. Empty
  project lists do not remove user hooks.
- `backoff.turn-retry` and `backoff.timeout-retry` merge separately. Each
  project's list replaces the corresponding user's list.
- `compaction.threshold-tokens`, `compaction.chat-threshold-tokens`,
  `landscape.max-tool-tokens`, `read.max-tokens`, and each
  `scratchpad` key are individual values; a project's value wins, and an omitted
  project key inherits the user value. The two compaction keys are independent
  and both default to `150000`; `0` disables automatic compaction for that scope
  in either settings file.
- Empty `default-model` and `tui-model` values count as unset, so the user's
  value still applies. `paths` always comes from the user file.
- Pipeline config loading applies a valid `GREMLINS_COMPACTION_THRESHOLD_TOKENS`
  override to the merged pipeline value; pipeline execution retains its stage
  override. Chat resolves this variable separately from each submission's
  environment, as described below. For either scope, a valid environment value
  of `0` disables automatic compaction.

`done-nudge.pipeline` defaults to `true`; `done-nudge.chat` defaults to `false`.
When a stage declares outputs and every output is required, a text-only answer
finishes through the same required-output, custom-check and stop-hook checks as
`Done`. With any optional output or no declared outputs, a text-only answer
instead gets a nudge to call `Done` when the run's setting is `true`; with `false`,
it finishes through those same checks. Task and Fork children follow their run's
value. The two boolean keys merge independently: a project value wins, and an
omitted project key inherits the user value.

Settings are read once at launch, again at resume, and on every chat turn.
Runs read the file from the overlay their definition comes from, never from
the run's worktree. Chat uses the requesting project's overlay. A missing
project file leaves the user's settings unchanged. Validation also reads the
file; invalid project settings prevent launch or resume, and fail the current
chat turn without preventing a later turn from rereading the corrected file.

Definition settings and `--model` keep their existing precedence over these
settings. `/model` saves a choice per project in `tui.json` in the user config
directory. That choice overrides both files' `tui-model` for that project.
Compaction has two independent scopes: `compaction.threshold-tokens` controls
pipelines, while `compaction.chat-threshold-tokens` controls session chat and
all its subagents. Both accept unsigned token counts and default to `150000`.
Neither key inherits the other scope's value. Omitting a project key inherits
the user value; setting either key to `0` in either settings file explicitly
disables automatic compaction for that scope, even when the user enables it.
For each chat submission, a supplied environment map replaces the captured daemon
baseline, even when the map is empty. Only an omitted map uses that baseline.
A valid `GREMLINS_COMPACTION_THRESHOLD_TOKENS` in the resolved map overrides the
merged chat setting; `0` disables chat compaction. There is no second lookup in
the daemon's environment. An invalid value is ignored.
`/config` shows the merged file value for chat
(`0` when disabled), not an environment override of that value.

For example, with user settings:

```yaml
compaction:
  threshold-tokens: 150000
  chat-threshold-tokens: 100000
```

this project overrides only chat, leaving the pipeline threshold at `150000`:

```yaml
compaction:
  chat-threshold-tokens: 200000
```

Inspection and control commands (`ls`, `info`, `log`, `stop`, `clean`, `land`,
and `/watch`) and opening the TUI do not read the project file, so broken
settings do not prevent inspecting or stopping runs. `drag` continues to use
only the user's settings.

### Header and settings

Every pipeline starts with a `---` header containing a required `description`
(at most 1,024 characters). Describe what it does and when to use it. Names use
lowercase letters, digits and single hyphens, at most 64 characters, with no
leading or trailing hyphen. Optional `name` must match the filename. Other header
keys include:

- `model` and `task-models.<task>`: default model and task-specific models.
- `arguments.<name>`: launch arguments, for example `arguments.plan: filepath?`
  or `arguments.base_ref: string = HEAD`. Types are `string`, `filepath`, or
  `filepath, string`; `?` makes an argument optional, and a default also permits
  omission. `require-one-of[]` declares a comma-separated group in which at
  least one argument must be supplied.
- `bind.<argument>`: bind a declared launch argument to an artifact, for example
  `bind.plan: artifact://plan.md` after `arguments.plan: filepath?`.
- `disable-model-invocation: true`: hide the pipeline from agents' list without
  preventing people from launching it.
- `license`, `compatibility` and `metadata.<key>`: descriptive information for
  readers and tools; compatibility requirements are not enforced.

The header and stage `config` fences use flat settings, not nested blocks.
Each line is `key: value`, split at the first colon followed by a space.
Groups use dots (`inputs.brief`); lists append one item per `key[]` line.
Blank lines and whole-line `#` comments are ignored. Do not indent settings,
repeat a scalar key, mix scalar and list forms, or leave a value empty.
Values need no quoting or escaping. A complete JSON string literal can express
an empty string, surrounding spaces, or text such as `"false"` that must not be
interpreted as a boolean. Types follow the key; recipe call options follow the
types declared in the recipe header.
Harness keys are hyphenated, with no aliases; author-chosen binding and option
names may use either naming style.

### Stage tree and configuration

An unindented heading such as `# @agent review` opens a stage. Composite
children use headings exactly one level deeper, up to level four. Stage names
are optional, cannot contain dots, and must be unique among authored sibling
stages. The required word after `@use` selects a recipe, not a stage name:
repeated calls and calls beside a same-named stage are allowed.
Unnamed stages receive their kind as a name; after
recipe expansion, remaining sibling collisions gain `-2`, `-3`, and so on.
Give important stages explicit names to keep their paths recognizable.

| Kind | Purpose | Configuration |
|---|---|---|
| `agent` | Run a model with a prompt | `prompt-files[]`, `inputs.*`, `outputs.*`, `idle-timeout`, `done-check`, `capture-events`, `skip-if-exists` |
| `exec` | Run shell commands | `inputs.*`, `outputs.*`, `timeout`, `skip-if-exists` |
| `sequence` | Run children in order, optionally repeatedly | `max-iterations`, `interval`, `skip-if-exists` |
| `parallel` | Run children concurrently | `max-concurrent`, `cancel-on-error`, `error-policy`, `skip-if-exists` |
| `use` | Splice a recipe named by the heading | `prompt-files[]`, `options.*`, `skip-if-exists` only for exactly one expanded stage |

Stages and recipe calls also accept `model` and `task-models.<task>` overrides.
The optional `config` fence must be the first nonblank content after a marker.
Built-in settings such as `timeout` belong directly in it.
Prose under a sequence or parallel marker documents the structure and is not
sent to a model. Prose under an agent marker is its prompt, including ordinary
Markdown headings. Mistyped stage markers are errors, not prompt text.

### Prompts, commands and artifacts

Prefer inline prompts. Use `prompt-files[]: review.md` for shared or lengthy
text, always relative to `.gremlins/prompts/`. Files are joined in list order,
then the inline body is appended. As with skills, about 500 lines is a useful
ceiling for a definition. A single `prompt` fence can hold a verbatim body that
would otherwise look like structure; it must be the entire body after config.

Exec stages use `run` fences. Each fence is one command entry, entries share a
shell session, and a nonzero entry stops the stage. Prefer one fence per command:
within a multi-command fence, only the last command's status counts unless you
handle intermediate failures explicitly. Multiline constructs such as heredocs
remain in one fence. A `run` fence in an agent prompt is only an example.

Declare named bindings with `inputs.<name>` and `outputs.<name>`, then reference
them as `{name}` in prompts or commands. `artifact://report.md` names a run
artifact; `filepath://` is available for file inputs. An input such as
`content("artifact://report.md")` substitutes its contents rather than its path.
Append `?` to an input URI/content expression or an output binding name to make
it optional. Missing optional inputs substitute empty text. Required outputs
must be produced. Options in Rust-built definitions and expanded JSON also
substitute as `{name}`; Markdown agent and exec blocks use named bindings.
Unknown inline tokens are errors; unknown tokens in prompt files are warnings.
`${name}` is shell syntax, not a binding token.

Repeating sequences can use `artifact://{loop_iter}/report.md` to keep separate
artifacts per pass. Optional inputs may refer back with `{loop_iter - 1}` (or
another positive integer); outputs and skip conditions cannot target earlier
passes. See the reference for nested-loop binding and validation warnings.

### Stage tool hooks

The pipeline header and `config` fences on `agent`, `sequence`, `parallel`, and
`use` blocks accept ordered pre-tool hooks:

```text
hooks.pre-tool-use.Bash[]: $GREMLINS_BIN/guard-bash
hooks.pre-tool-use[]: $GREMLINS_BIN/log-tool
```

The first form selects an exact tool name; the second selects every tool.
Unknown tools, `Done`, blank commands, other events, and hooks on other blocks
(including recipe headers) are errors. A scope declaring hooks must contain an
agent. Hooks run header first, then enclosing scopes from outermost to innermost,
then the agent's own hooks. Within a block, line order is preserved across both
forms. Inner scopes add hooks; they cannot remove or replace outer hooks.

Commands are passed as written, without binding or loop substitution, and do not
count as input/output uses. Recipe `{{options.x}}` substitution still applies.
Hooks run with the existing JSON stdin interface described [below](#settingsyaml-tool-hooks),
with `GREMLINS_PROJECT_ROOT` set to the run's project root. `Task` workers run the
same stage hooks. Exit 0 allows the call; exit 2 blocks it and sends stderr (or a
default reason) to the model. Any other exit, signal, timeout, or launch failure
stops the agent and fails the stage without retry, including failures inside
nested workers; other calls in the turn are cancelled. The error identifies the
event, command, and failure.

Expanded JSON stores hooks on agents only; saved definitions retain them for
resumes and parallel children. `gremlins validate` shows each agent's hooks in run
order. A run uses only its definition's hooks, never hooks from `settings.yaml`,
even when launched from chat.

### Bootstrap and land

Root-only `# @bootstrap` and `# @land` blocks are optional, unnamed and unique.
They are not stages. Bootstrap accepts a `config` fence containing only
`outputs.<name>: <artifact URI>` declarations. Launch arguments,
`require-one-of[]` and `bind.<argument>` artifact bindings stay in the header.
It accepts shell-only `launch` fences, run once at launch to check out the
project or perform other setup; `cmds` fences, run in the worktree at
launch and again for each parallel child; and at most one `env` fence for exports. For
example, this is a bootstrap block fragment:

````markdown
# @bootstrap

```config
outputs.base_sha: artifact://base_sha
outputs.report?: artifact://report.txt
```

```launch
git -C "$GREMLINS_PROJECT_ROOT" rev-parse HEAD > {base_sha}
```

```env
export PATH="${GREMLINS_BIN}:${PATH}"
```
````

In `launch`, `{base_sha}` is an absolute path in a private temporary artifact
checkout, shell-quoted just like an argument value; do not add quotes around the
token. Its parent directory exists before the command runs.
Hyphens and underscores in binding names are
equivalent, so `outputs.base-sha` also supplies `{base_sha}`. An output name
cannot repeat a declared argument name under that normalization; definitions
with a conflict fail to load.

The checkout stays alive through `launch` and `cmds`. Only after both succeed
are produced regular files imported into the artifact store, only in the worktree
where `launch` runs, not in parallel children. These paths have no persistence
guarantee; later stages must use artifact bindings, not saved output paths.
A missing required output fails bootstrap and names the output.
A trailing `?` makes an output optional:
`outputs.report?` supplies `{report}`, and is left unregistered if no file is
written. Declarations do not write files themselves. `cmds` and `env` fences
receive no argument or output-token substitution.

Land accepts `inputs.*`, `outputs.*`, `model` and `timeout` in config, `run`
fences for landing commands, and `clean` fences for cleanup. `gremlins land`
executes the committed land commands from the caller's directory without opening
a writable run or initializing its runtime. A land block with no commands
succeeds as a no-op without running cleanup commands. Filepath substitutions
refer to temporary artifact copies, not writable persisted artifacts; changes
and outputs are never copied back. Copies and saved
scripts remain available through shell completion and are then removed. Cleanup
hooks run when the gremlin is removed. Neither block accepts prose. See the
reference for launch bindings and the environment variables available to commands.

### Parallel groups

A parallel block's child stages run concurrently. Optional `fork` and `join`
command fences belong before its children. Fork runs once per child and can
prepare an isolated worktree; join runs best-effort for each retained child
workspace, including failed children, and can merge its results. Fork receives
`{child_key}`, `{child_name}`, `{child_id}`, `{parent_id}` and `{group_name}`,
plus `GREMLIN_WORKDIR` and
`GREMLIN_FORK_WORKDIR`. Join receives no substitution placeholders.
`cancel-on-error` controls sibling cancellation, and `error-policy` controls
whether a failing child fails the group. A recipe with several expanded stages
becomes one sequence child when called directly under a parallel block.

A child can be resumed independently while its parent waits for siblings. That
ownership transfer revokes the old parent's workspace authority, even after the
resumed execution finishes: stale joins warn and skip that child without changing
the group outcome. After successful durable group finalization, cleanup obtains
fresh authorization for each retained child; a successful join does not authorize
later cleanup. Stale cleanup skips all teardown, including the closed marker and
cleanup commands. Failed groups and failed finalization never clean children.
During an authorized join or cleanup, any caller targeting that child through
the daemon with snapshot, stop, resume (including stage resume), rm (including
purge), or artifact put can receive `gremlin {id} is busy with child workspace
commands`, rather than waiting for the command to finish. This includes the hook
itself; unrelated child IDs remain independent. Ordinary internal waiters still
queue on the child's gate. This protection is local to the shared run registry,
not cross-process coordination; launch-bound stop authority is separate from
workspace authority.

### Reusable stages

A recipe is `.gremlins/stages/<name>.gremlin.md` with a header and a stage tree.
It cannot contain bootstrap or land. `# @use review-change` selects that recipe;
the heading must name it. `required-prompt: true` requires a caller prompt.
Expansion inserts the recipe's stages directly, preserving their names. To give
the call a named scope, loop, or whole-call skip guard, write an explicit
sequence around it. Recipe headers accept only `name`, `description`,
`metadata.*`, `required-prompt`, and option declarations. Headers are literal:
placeholders are not substituted in them. A call-site `skip-if-exists` requires
exactly one expanded stage and replaces that stage's guard. Call-site `model`
and `task-models` are independent defaults: each applies to every expanded
top-level stage that does not already set that field. Under parallel, a
multi-stage call is kept together as one sequence child named after the recipe;
a single-stage call inserts that stage as it is. Repeated calls and generated
groups use the usual `-2`, `-3` collision suffixes, without renaming stages in
the recipe.

Declare every option in the recipe header:

```text
options.artifact_ns: string = ""
options.diff_base: string = artifact://base_sha
options.verify_cmds[]: string
options.max_iterations: integer = 7
```

Types are `string`, `integer`, `number` and `boolean`; `[]` declares a list of
that type. An option without a default is required. Lists cannot have defaults.
Defaults are literal values of the declared type; JSON string literals are
decoded, including `""` for empty text. Defaults cannot contain `{{` or
`{loop_iter`. Invalid declarations fail validation at their line.

Calls pass `options.<name>` or repeated `options.<name>[]` items. Literal values
are read as the declared type: `5` is text for a string and a number for an
integer. A whole-value placeholder preserves the caller's type; an integer also
satisfies `number`. Lists require `[]`, and scalar options must not use it.
`gremlins validate` rejects undeclared, missing required and mistyped options at
the call's file and line, naming the option and listing the declared options.
A recipe placeholder referring to an undeclared option fails at its line; a
declaration never used in settings, commands or prompt bodies fails at its line.
Forwarding an option to another recipe counts as a use. Omitted optional options
receive their defaults.

Recipe text uses `{{options.name}}` for declared options. Only recipe-authored
config, commands and inline bodies are substituted, never prompt files or
substituted values. Spaces inside the braces are optional.
`{{prompt}}` is valid only as a `prompt-files[]` item and preserves the caller's
ordered prompt entries. Lists can splice into list settings; a command list
alone on a line in a command fence expands with a failure check after each
entry. Pass separate commands as separate `options.cmds[]` items, not one
string joined with `&&`.

### Worked example: project-local pipeline

Create `.gremlins/commit-review.gremlin.md`. This pipeline checks out the current
committed `HEAD` in its own worktree, collects that commit's diff, then calls a
reusable review recipe. It does not review uncommitted changes:

````markdown
---
description: Reviews the latest commit. Use for a local correctness and test review.
---

# @bootstrap

```launch
git -C "$GREMLINS_PROJECT_ROOT" worktree add --detach "$GREMLIN_WORKDIR" HEAD
```

# @exec collect

```config
outputs.diff: artifact://diff.txt
```
```run
git show --format=fuller --patch HEAD > "{diff}"
```

# @use review-change

```config
options.focus: correctness and missing tests
```

# @land

```run
printf '%s\n' 'Review only: no code to land.'
```

```clean
git -C "$GREMLINS_PROJECT_ROOT" worktree remove --force "$GREMLIN_WORKDIR"
```
````

Its complete recipe, `.gremlins/stages/review-change.gremlin.md`, is:

````markdown
---
description: Reviews the collected diff with the caller's focus.
options.focus: string
---

# @agent review

```config
inputs.diff: artifact://diff.txt
outputs.report: artifact://review.md
```

Read {diff}. Review for {{options.focus}} and write your findings (or an
explicit no-findings report) to {report}. Do not modify the checkout or create
commits.
````

Run `gremlins validate commit-review`, then `gremlins launch commit-review`. Neither file needs
a supporting prompt file. The artifact connects the exec stage to the recipe's
agent without embedding the diff in the definition.

### Worked example: parallel reviewers

Create `.gremlins/parallel-review.gremlin.md`. This self-contained pipeline
reviews the latest committed change, not uncommitted edits. The reviewers only
read the same worktree and write separate artifacts, so they can safely share it:

````markdown
---
description: Reviews the latest commit for security and test gaps in parallel. Use for independent review perspectives.
---

# @bootstrap

```launch
git -C "$GREMLINS_PROJECT_ROOT" worktree add --detach "$GREMLIN_WORKDIR" HEAD
```

# @parallel review

```config
max-concurrent: 2
cancel-on-error: true
```

## @agent security

```config
outputs.report: artifact://security.md
```

Review `git show HEAD` for security issues. Do not modify the checkout or create
commits. Write findings (or an explicit no-findings report) to {report}.

## @agent tests

```config
outputs.report: artifact://tests.md
```

Review `git show HEAD` for missing tests. Do not modify the checkout or create
commits. Write findings (or an explicit no-findings report) to {report}.

# @agent summarize

```config
inputs.security: artifact://security.md
inputs.tests: artifact://tests.md
outputs.summary: artifact://summary.md
```

Read {security} and {tests}. Write a consolidated review to {summary}.
Do not modify the checkout or create commits.

# @land

```run
printf '%s\n' 'Review only: no code to land.'
```

```clean
git -C "$GREMLINS_PROJECT_ROOT" worktree remove --force "$GREMLIN_WORKDIR"
```
````

Run `gremlins validate parallel-review` to inspect the parallel children and the
following summary stage, then `gremlins launch parallel-review`. No supporting
files are needed. For parallel stages that modify code, use fork/join commands
to isolate worktrees rather than letting agents edit the same checkout.

### Model specifiers

Model selections accept `model://provider/model` or `provider/model`, with
optional `?key=value,...` parameters. Use `profile/<name>` for a settings profile.
Supported providers include `openai`, `chatgpt`, `xai`, `openrouter`, `anthropic`,
`foundry`, and `copilot`.

At launch, model precedence is: per-stage model, enclosing composite's explicit
model, selected default profile's `model-by-stage`, settings
`default-model-by-stage`, then the definition default. Maps prefer exact matches,
then the longest matching prefix. The header's `model` supplies the definition
default; launch `--model` or settings `default-model` fills it only when absent.
Resume `--model` replaces selection pins for remaining or rerun work instead.

#### Model profile example

In `~/.config/gremlins/settings.yaml` or [project settings](#project-settings):

```yaml
model-profiles:
  recovery:
    model: model://openai/gpt-4o
    model-by-stage:
      "review*": model://anthropic/claude-sonnet-4
      review/security: model://openai/o3
      "review/security*": model://openai/o3
    task-models:
      Scout: model://openai/gpt-4o-mini
```

```sh
gremlins resume <id> --model profile/recovery
gremlins resume <id> --stage review --model model://openai/gpt-4o
```

With `profile/recovery`, `review/security` matches exactly; descendants of
`review/security` match `review/security*`, the longest prefix, rather than
`review*`. Prefix rules require a trailing `*`; keys without it match exactly.
Other review stages match `review*`, and unmatched stages use the profile's `model`.
New Scout tasks use the profile's task mapping; unmapped task kinds use the
effective model of their stage, not an old task-model pin.

#### Copilot endpoint routing

Copilot stages and Task overrides automatically use the HTTP endpoint advertised
by the authenticated account's `/models` catalog for the exact model ID. For example,
in [`settings.yaml`](#project-settings):

```yaml
model-profiles:
  copilot:
    model: model://copilot/gpt-6.2-astra
    task-models:
      Scout: model://copilot/gpt-6-luna
```

Discovery is lazy at runtime, not during definition validation. Catalogs (including
unavailable results) are cached for five minutes, shared across models for the same
credential/account and API base, with at most 64 entries. Responses-only models use
`/responses`; chat-only models use `/chat/completions`. Models advertising both keep
Rig's preference: Responses for IDs containing `codex` (case-insensitive), chat otherwise.
An explicit endpoint list supporting neither HTTP route is an error; `ws:/responses`
is not HTTP `/responses`.

If discovery is unavailable, the ID is unknown, or legacy metadata omits
`supported_endpoints`, Gremlins keeps Rig's preference and emits a debug fallback
diagnostic. To bypass discovery, explicitly select
`model://copilot/gpt-6.2-astra?route=responses` or
`model://copilot/gpt-6-luna?route=chat`. Only these two override values are accepted;
`route` is a Copilot client option and never enters the inference payload.
Responses tool continuations preserve structured reasoning; chat history behavior
is unchanged.

### Reference definitions

Working pipelines in this checkout include
[local](.gremlins/local.gremlin.md), [gh](.gremlins/gh.gremlin.md),
[qa](.gremlins/qa.gremlin.md) and [undrag](.gremlins/undrag.gremlin.md).
Their reusable stages live in [.gremlins/stages/](.gremlins/stages/), with shared
prompts in [.gremlins/prompts/](.gremlins/prompts/). For the complete authoring
reference, see [Gremlin Definition Reference](crates/gremlins/src/clients/mischief_dsl.md).

---

## Error handling and recovery

Gremlins can fail or get stuck during execution. Understanding how to recover is essential for running long-running definitions.

### Bail semantics

When a stage detects an unrecoverable condition (e.g., a code review requests changes, secrets are detected, or a merge conflict blocks progress), it raises a `Bail` exception with a detail string.

By convention, agent-based stages emit a `BAIL: <class>: <detail>` marker at the end of their output. The `<class>` token is conventionally one of:
- `reviewer_requested_changes` — code review found issues that must be addressed
- `security` — security review detected problems
- `secrets` — credentials or sensitive data detected in the code
- `other` — stage-specific or unknown failure condition

The bail detail is written to a per-attempt `bail_<attempt>.json` file in the gremlin's state directory and is visible in the fleet view. When a stage bails, the entire definition halts — subsequent stages do not run, but the gremlin's state is preserved for recovery.

### Recovering from gremlin failures

When a gremlin bails and halts, you have three recovery options:

**`gremlins resume <id>`** — Re-spawn the bailed gremlin from the stage where it
bailed. Use this when the cause has been fixed externally (e.g., a code review
fix has been merged, or a merge conflict has been resolved). The gremlin will
restart from the bailed stage with the current worktree state, but its captured
scripts are restored from the run's saved `bin/` blobs. To fix a script, edit
its file under `bin/` in the run's state directory, then resume; the project's
scripts are unaffected. After an explicit
`resume --model` replacement, resume without `--model` reuses that frozen model
selection, not current settings or changed profile definitions. Runs without an
explicit replacement retain existing launch-time resolution behavior.

**`gremlins resume <id> --model <selection>`** replaces all model-selection pins
for remaining or rerun work: the definition default, explicit stage and enclosing
composite models, stage maps, and old task-model mappings. A concrete model URI
selects that model throughout. A `profile/<name>` selects its exact stage match,
then longest matching stage prefix, then profile default. The new selection's
task mappings replace the old mappings; unmapped task kinds inherit the effective
stage model.

Completed history is immutable. Ordinary resume continues from its execution
cursor and keeps existing artifacts. `--stage <path>` creates a new attempt and
reruns from that stage onward without changing the source attempt or its children.
Paths are dot-separated and may cross sequences, repeats, and parallel branches:

```sh
gremlins resume <id> --stage implementation.review.fix
gremlins resume <id> --stage checks.backend.unit --model profile/recovery
```

A composite target restarts that composite. A nested target uses the recorded
iteration of each enclosing repeat (latest reached occurrence, or the first if
never entered). Bootstrap inputs, previous iterations, and earlier producer
outputs remain available; target and later outputs are excluded. The existing
worktree policy is unchanged. Stage structure and model revision history come
from the run's hermetic definition snapshot, not edited project definitions.
A model replacement affects only remaining or rerun work and never rewrites
completed history. Launch `--model` behavior is unchanged.

Resume requires a run recorded with execution cursors; pre-cursor runs are not
supported or migrated. Rewind additionally requires publication history recorded from attempt creation;
ordinary resume cannot make an older, incompletely tracked attempt rewindable.
`ls` and `info` report the nested position from the cursor, including after an
ordinary resume; completed attempts retain their final cursor. A parallel parent
reports the group position rather than choosing an arbitrary concurrent branch;
inspect the child runs for their nested stage positions. Resume responses expose
the dispatched root as `resume_from` and a dotted rewind request as
`requested_stage`.

**`gremlins ack <id>`** — Acknowledge the gremlin without re-running. Use this
when the bailed condition is acceptable (e.g., the review found minor style
issues that don't block landing, or external work was already completed). The
gremlin marks the bailed stage as complete and proceeds to subsequent stages.

**`gremlins skip <id>`** — Create a new sibling attempt with the same parameters
and a fresh ID, leaving the failed gremlin in place. Use this for transient
failures (timeouts, CI hangs) that won't self-resolve. Both attempts are visible
in the fleet; the new attempt begins from the start.

### Handling parallel group failures

When a child in a parallel group bails:
- The group halts after all currently-running children finish (not mid-run), unless `cancel-on-error: true`
- The bail reason is attributed to the child stage name
- `gremlins resume <parent-id>` re-spawns all children that haven't landed
- `gremlins resume <parent-id>--<group-name>--<child-key>` resumes only that child (use the full child ID from fleet view)

If the cause was a transient failure affecting multiple children, `skip` the entire
group and re-launch the definition to restart all children.

### Boss-chain recovery

When a boss gremlin spawns child gremlins (`gremlins launch ... --parent <boss-id>`),
the boss halts if a child bails. At this point:
- The child's gremlin ID is visible in the fleet view as a child of the boss
- Recover the child (`resume`, `ack`, or `skip`) independently
- Once the child lands or is abandoned, resume the boss (`gremlins resume <boss-id>`)

The boss resumes from its child-spawn stage and proceeds with the next iteration
(re-planning, re-implementing, or wrapping up, depending on the definition).

## Environment variables

### Runtime behaviour

| Variable | Default | Description |
|---|---|---|
| `GREMLINS_STREAM_IDLE_TIMEOUT` | `600` | Stream idle timeout in seconds for OpenAI-compatible backends. If the model produces no output for this duration the stream is cancelled and the call is retried. |
| `GREMLINS_AGENT_MAX_TURNS` | `1000` | Maximum agent loop turns. Guards against runaway tool-call loops. Falls back to `GREMLINS_OPENAI_AGENTS_MAX_TURNS` for backward compatibility. |
| `GREMLINS_LOG_LEVEL` | `info` | Daemon startup threshold for daemon diagnostics (including `executor.log`); `RUST_LOG` does not take precedence. Does not initialize run levels. Use `gremlins log-level` for live daemon control or `gremlins log-level --id RUN` for live run control; see [log levels](#live-log-levels-and-launch-time-capture). |
| `GREMLINS_TELEMETRY` | *(unset)* | Set to `1` or `true` to enable per-turn telemetry (TTFT, token counts, cache hit ratio) in the gremlin log. Equivalent to the `--telemetry` / `-v` CLI flag. |
| `GREMLINS_ARTIFACT_REMINDER_BUDGET` | `3` | How many times the agent loop will nudge the model when expected output artifacts have not been bound yet. |
| `GREMLINS_COMPLETION_NUDGE_BUDGET` | `11` | How many empty-turn nudges to inject before giving up on a stuck agent loop. |

### settings.yaml backoff schedules

Retry backoff schedules are configurable in `~/.config/gremlins/settings.yaml`
or [project settings](#project-settings) under a `backoff:` block. Each key is an
ordered list of delays in seconds;
the agent loop retries with `schedule[0]`, then `schedule[1]`, and so on
until the list is exhausted. `turn-retry` and `timeout-retry` are resolved
independently: a project list replaces the corresponding user list in full;
an omitted project key inherits
the user list. If neither file supplies a key, its built-in default applies.

Seven effective limits are snapshotted at launch, at resume start, and at the start
of every chat turn: the tool-output byte cap (`max-tool-output-bytes`), prompt
byte cap (`max-prompt-bytes`), compaction token threshold
(`compaction.threshold-tokens`, or `compaction.chat-threshold-tokens` for chat
turns), Landscape token budget
(`landscape.max-tool-tokens`), Read token cap (`read.max-tokens`), and both retry
schedules below. Agent loops, conversations, tools, and Task children use that
snapshot rather than rereading
global limits. Settings changes take effect at the next snapshot boundary, not
mid-run or mid-turn.

```yaml
backoff:
  turn-retry: [2.0, 5.0, 10.0, 60.0, 120.0]  # default
  timeout-retry: [5.0, 15.0, 30.0]            # default
```

| Key | Default | Description |
|---|---|---|
| `turn-retry` | `[2.0, 5.0, 10.0, 60.0, 120.0]` | Per-attempt backoff, in seconds, for retryable stream errors (429 / 5xx / no-HTTP-status) retried against the same turn. |
| `timeout-retry` | `[5.0, 15.0, 30.0]` | Per-attempt backoff, in seconds, for stream idle-timeout retries. |

### settings.yaml tool hooks

Configure tool and stop hooks in `~/.config/gremlins/settings.yaml` or
[project settings](#project-settings):

```yaml
hooks:
  pre-tool-use:
    - tool: Bash
      command: $GREMLINS_PROJECT_ROOT/.gremlins/bin/guard-bash
  post-tool-use:
    - command: ./notify
  stop:
    - command: make check
```

Each entry requires a nonblank string `command`. Stop entries accept only
`command`; any other field, including `tool`, is a settings error. For the two
tool lists, the optional `tool` selects one exact, case-sensitive registered tool
name (for example, `Bash` or `Read`),
not a glob or regular expression. Omit `tool` to match all eligible tools.
`Done` is not eligible and cannot be selected. Unknown fields, unknown tool
names, and blank commands are settings errors.

The event lists default to empty. User entries precede project entries in each
list; neither an omitted list nor an empty project list clears user hooks.
`/config` shows nonempty effective lists in execution order, including each
command and any tool selector. Project hooks are executable repository configuration;
review them before running agents in an unfamiliar project.

Settings tool hooks apply to chat and its `Task` workers. Settings stop hooks
apply only to the chat agent itself, never to workers. Pipeline runs use only
their definition's pre-tool hooks, never settings hooks, even when launched from
chat. Settings edits take effect on the next prompt.
Commands run with `sh -c` in the agent's working directory, with its Bash
environment plus `GREMLINS_PROJECT_ROOT` set to the chat's project root.
Each command has a 300-second limit and receives one JSON object on stdin:

- `hook_event_name`: `pre-tool-use`, `post-tool-use`, or `stop`.
- `cwd`, `run_id`, `stage`: agent working directory, run ID, and stage path.
- Tool hooks only: `tool_name`, `tool_input` are the tool name and repaired
  arguments as an object.
- Post-tool-use only: `tool_output` is the tool's result, before any hook
  feedback; `status` is `succeeded`, `failed`, `timed_out`, or `running` (a
  command that moved to the background; the hook doesn't run again when it ends).

Stop hooks receive only `hook_event_name`, `cwd`, `run_id`, and `stage`, never
the model's answer. They run after existing completion checks accept `Done`, or
when the agent is about to finish a text-only turn after its nudges run out.
They do not run for interrupted, cancelled, or failed turns, or for model calls
outside the agent's turn, such as compaction. Cancelling while a stop hook runs
kills its process group and ends the turn immediately.

Exit 0 allows the call or turn to finish. Exit 2 stops the remaining hooks:
before a tool call it rejects execution; after a tool call it appends feedback
without changing status. For a stop hook, it sends the agent back to work with
the reason, using the same rejection path as a failed completion check for
`Done`, or as the next prompt for a text-only turn. Each stop rejection spends
one unit of the shared reminder budget also used by completion checks and
required-output reminders. When that budget is exhausted, a blocking stop hook
logs a warning containing the reason and the turn ends normally.
The reason is stderr, or an event-and-command message when stderr is empty.
Other exits, signals, timeouts, and launch failures mean a broken hook:
in chat, a warning is emitted on the agent's route and execution continues.
Definition hooks instead fail the stage without retry. Tool hooks do
not run for `Done` or calls rejected by preflight; post hooks also do not run
for calls rejected by a pre hook.

### Skill arguments

Use `/<skill> [arguments]` to send a session-chat message and run a skill right away, or `/skill <name> [arguments]` to queue its instructions and wait for the next message. Builtin commands always win over skill names, including selected-execution controls outside a selection; use `/skill <name>` for a colliding name. Quote a skill name containing spaces, for example `/"my skill" "hello world"`. Both forms preserve raw argument quoting, backslashes, and internal spacing. The model's `LoadSkill` tool also accepts an optional `arguments` string.

Typing `/` automatically opens a completion panel with matching command and skill names, argument hints, and descriptions. `Tab` cycles forward through names and highlights the current choice; `Shift+Tab` cycles backward. Existing filepath completion still works. After entering arguments, the selected command or skill's argument tooltip remains visible. `Esc` hides the panel without clearing the draft or interrupting execution, and keeps it hidden until the first word changes; a second `Esc` performs its normal action.

In `SKILL.md`, `arguments` declares positional names as a space-separated string, comma-separated string, or YAML list (default: empty).

`argument-hint` is optional display text shown after the skill name in `/skills`. Strings are shown as written; YAML lists of strings are joined with `, ` and enclosed in brackets, so `[issue-number]` displays as `[issue-number]`. Other value types produce an empty hint without discarding the skill's other metadata. Hints do not affect argument expansion; use `arguments` to declare positional names.

Only the skill body expands these placeholders:

| Placeholder | Becomes |
|---|---|
| `$ARGUMENTS` | The raw argument string, without leading or trailing blanks |
| `$ARGUMENTS[N]`, `$N` | Argument N, counting from 0; unchanged if missing |
| `$name`, for a name in `arguments` | The argument at that name's position, or nothing if missing |
| `${GREMLINS_SKILL_DIR}`, `${CLAUDE_SKILL_DIR}` | The skill's directory |
| `${GREMLINS_PROJECT_ROOT}`, `${CLAUDE_PROJECT_DIR}` | The project root |
| `${GREMLINS_GREMLIN_ID}`, `${CLAUDE_SESSION_ID}` | The chat's run ID |

Arguments split with shell quoting, so `"hello world"` is one argument; unbalanced quotes split on blanks instead. `$10` means argument 10. Named placeholders and `$ARGUMENTS` match only when not followed by a letter, digit, or underscore.

One backslash escapes an argument placeholder and is removed: `\$1` becomes literal `$1`. Two backslashes remain and allow replacement. Other backslashes stay, including before `${...}`. Expansion makes one pass: inserted values are not expanded again. Unknown placeholders stay as written.

When arguments are supplied but no placeholder receives one, a blank line and `ARGUMENTS: <raw arguments>` are appended to the body. Descriptions, indexes, and bundled files are never expanded.

Retained skill renderings survive compaction and persistence in full. When the
compacted prompt cannot fit all instructions, it lists omitted skill names.
The model can retrieve the exact previously delivered instructions with
`LoadSkill {"name": "skill-name", "recall": true}` (no `arguments`). Recall
never reruns commands or changes invocation permissions or recency, and also
works for operator-provided instructions. An ordinary load still rerenders the
skill and executes its commands.

### Skill commands

Unlike prose substitution, command placeholders expand through separately bound shell variables: their contents are data, never shell source. Double-quote a placeholder (for example `printf '%s' "$0"`) to pass one literal argument, including spaces and punctuation. Unquoted expansion still follows ordinary shell word splitting and globbing; single quotes suppress expansion. Escaped placeholders remain literal.

Commands in the skill body run on every load, including repeated `LoadSkill` calls, before the instructions are returned and retained. Use inline `` !`command` `` syntax (at the start of a line or immediately after a space or tab), or a fenced block whose opening line is exactly three backticks followed by `!`:

````markdown
Current branch: !`git branch --show-current`

```!
printf '%s\n' "$ARGUMENTS"
git status --short
```
````

Commands run sequentially through Bash in the chat's working directory with its environment, stored-output previews, and default 120-second timeout, without live output. In chat, commands still running at that timeout continue in the background; the skill receives the background handle and preview, not their eventual output. Without background support, a timeout stops the command and fails the load.

A failed command stops the load; no partial skill is returned or retained. Exit 0 succeeds. Exit 1 is also accepted when the final nonblank line's last command is `grep`, `egrep`, `fgrep`, `rg`, `find`, `diff`, `cmp`, `test`, `[`, `git diff`, or `git grep`. Other failures need an explicit `|| true` when intentional. Signal termination is not an accepted exit 1.

Command output is inserted literally and is never expanded or executed again. Command-looking text in arguments is not parsed as a new skill command.

### settings.yaml skill overrides

A skill's `when_to_use` frontmatter is appended to its description in the model's skill index (up to 1,536 combined characters), but not in the operator's `/skills` list.
Skills with reserved names, invisible characters, unsafe whitespace, or angle brackets, and skills in a `synced` folder (case-insensitive), are skipped with a warning.

Use `skill-overrides:` in `~/.config/gremlins/settings.yaml` or
[project settings](#project-settings) to override individual skills by name:

```yaml
skill-overrides:
  code-review: on
  deploy: name-only
  release: user-invocable-only
  legacy: off
```

| Value | Model's skill index and `LoadSkill` | `/skills` and `/skill` |
|---|---|---|
| `on` | As the skill's own `SKILL.md` says | As `SKILL.md` says |
| `name-only` | Listed by name with no description; `LoadSkill` works | As `SKILL.md` says |
| `user-invocable-only` | Not listed; `LoadSkill` refuses it | As `SKILL.md` says |
| `off` | Not found | Not found |

`name-only` does not expose a skill whose `SKILL.md` disables model invocation.
`user-invocable-only` acts like `disable-model-invocation: true`. Other values
are errors. Skills remain a chat feature, unavailable to pipeline stages and
`Task` workers.

Omitted skills retain their declared behavior. Overrides merge by skill name:
project entries replace matching user entries; omitted project entries inherit
user overrides. A project can use `on` to restore a skill disabled by the user
file. An empty map does not clear inherited overrides. Unknown skill names have
no effect and produce no warning.

Overrides apply after project skills replace user skills of the same name, so
turning off a project skill does not reveal its user-global counterpart. Project
skills live in `skills/` under the configured overlay directory. `/skills` and
`/skill` reread the merged settings when typed; invalid settings report an error
without listing or activating a skill.

### settings.yaml landscape settings

The `landscape:` block in `~/.config/gremlins/settings.yaml` or
[project settings](#project-settings) groups landscape-related configuration:

```yaml
landscape:
  max-tool-tokens: 64000   # optional; default token budget for the Landscape tool
```

| Key | Default | Description |
|---|---|---|
| `max-tool-tokens` | *(unset)* | Default token budget for the runtime `Landscape` tool when the model omits `token_budget`. Unset means no cap. |

Deprecated keys (`max-tokens`, `signals`, `tool-ledger-pruning`, `stage-profiles`,
`diff-stat`) are still accepted and silently ignored, so an existing settings
file keeps loading.

### settings.yaml Read settings

The `read:` block in user or [project settings](#project-settings) caps each
`Read` result, including reads of stored Bash output:

```yaml
read:
  max-tokens: 25000   # default; must be a positive integer
```

| Key | Default | Meaning |
|---|---|---|
| `max-tokens` | `25000` | Maximum tokens in a numbered Read range; must be a positive integer. |

`read.max-tokens` defaults to `25000`; `0` is invalid, not an unlimited mode.
A project value overrides the user value; an omitted project key inherits it.
There is no environment-variable override. `/config` shows the effective cap.
The cap is captured with the other run limits at launch, resume, and each chat
turn; Task children use the same snapshot. It applies per Read call, not as a
shared per-turn budget. Oversized reads fail rather than silently truncating;
use `offset` and `limit` together to request a smaller line range.

### Scratchpad

`GREMLINS_SCRATCHPAD` points to a harness-managed directory outside the project
for disposable agent files. It is available to pipeline agents, chat, their
Task workers, and commands they run, not to bootstrap, exec, fork/join, or land
commands. It is not a stage binding or an artifact: use declared artifact
bindings to pass files between stages. Read, Write, Edit, Grep, Glob, Landscape,
and Bash can reach the scratchpad without changing the agent's project cwd.
Use an absolute scratchpad path for file tools; they do not expand shell variables.

Configure cleanup in user or [project settings](#project-settings):

```yaml
scratchpad:
  clear-after-chat-turn: false
  clear-after-pipeline-stage: true
```

These are the defaults. Chat retains scratch files across turns so an ongoing
conversation can reuse them. Pipelines clear by default because the definition
decides what stages share, through artifacts and what it puts in the workdir;
the harness must not add another channel between stages. Each project key independently
overrides the user value; an omitted key inherits it. Unknown keys are errors.
There is no environment-variable override. Disabling cleanup does not
make the scratchpad a supported handoff mechanism. `gremlins rm <id>` removes the
run's scratchpad along with its state, regardless of these settings.

### Structural landscape and token budgets

The `Landscape` tool is the primary discovery tool for every agent.  It
returns a structural outline of the workspace's recognized files
(Rust/Markdown/JSON/… items with 1-based line numbers) so the agent can
navigate without reading whole files first. Each item is rendered in the
compact `line\|kind\|name` format (e.g. `53|fn|scan`,
`125|struct|Visitor`).

The tool returns directory trees with headers ending in `/`, file headers
ending in `:`, and item lists on the same line. It accepts an optional
`token_budget` parameter that applies skeletonization and depth back-off when
the tree is too large; when `token_budget` is omitted the default comes from
`landscape.max-tool-tokens` in [`settings.yaml`](#project-settings) (unset by
default, meaning no cap). When the budget is exceeded the tool returns `Error: budget exceeded`
so the model can retry with a lower depth or narrower path.

- Directory traversal respects `.gitignore` via the `ignore` crate.
  `target/`, `.git/`, `node_modules/`, and `__pycache__/` are always
  skipped regardless of `.gitignore` status. Dot-directories are skipped
  unless they appear on an explicit allowlist (`.gremlins/`, `.github/`,
  and `.cargo-gremlin-target/`); other dot-directories — even tracked ones
  such as `.devcontainer/` — are never shown.
- The budget is an estimated **token** count (using the `o200k_base`
  tiktoken encoding), not a byte count.
- Agent stages carry a programmatic `landscape` flag (default `true`).
  It no longer changes the system prompt; the `Landscape` tool is always
  available and is served by the registry handler.
- Each build reparses every eligible recognized file from scratch; the
  computation is fast enough that caching is unnecessary.

### Task sub-loops

The `Task` tool fans out to a child agent loop and returns that child's prose
output as a tool result. Seeding differs by kind: `Fork` inherits a copy of
the parent conversation's history (minus the in-flight assistant turn) and
`Scout`/`Implement` start from a fresh, empty transcript.

A child's tool observations are **not** propagated back into the parent's
transcript — only its final prose result is. The parent sees what the child
concluded, not the files it read. Ask the child to quote the evidence it
relied on in its result when the parent needs it.

### Prompt size limits

Automatic conversation compaction runs before the next request when the
**previous request's prompt token count exceeds** the configured threshold.
Use `compaction.threshold-tokens` for pipelines and
`compaction.chat-threshold-tokens` for session chat and all its subagents in
[`settings.yaml`](#project-settings). Both keys default to `150000`. The project
file merges the two keys independently over the user file: an omitted project
key inherits the user value, and `0` in either settings file disables automatic
compaction for that scope. A valid `GREMLINS_COMPACTION_THRESHOLD_TOKENS` takes
precedence, with `0` disabling automatic compaction for either scope. Pipeline
execution retains its stage override over the loaded config value. For chat, a
supplied submission environment map replaces the captured daemon baseline—even an
empty map. An omitted map uses that baseline. A valid override in the resolved map
wins over the merged chat setting, with no second daemon-environment lookup.
`/config` remains file-only for the chat value. The last observed prompt count
carries across chat submissions, including while automatic compaction is disabled.

Use `/compact` in an idle TUI chat to compact manually, independently of the
automatic threshold. The command immediately echoes `/compact` and shows
`compacting…`, then reports `compacted <n> messages (<strategy>)`.
Local fallback adds a second line explaining the server decision
(skipped or failed, with its reason). A failed
local summary is an error, not `nothing to compact`; history remains unchanged.
Every attempt tries eligible server compaction first, with the original resolved
request context and the provider's default summary instructions. If it is skipped,
returns no block, or fails, a local handoff summarizes the same conversation.
Manual compaction replaces the whole committed history with only the summary,
even for a short chat. Automatic compaction includes pending tool results, then
keeps the current run's task verbatim after the summary and continues with pending
text and operator notes. Empty and summary-only chats have nothing to compact.
Automatic compaction is suppressed for the conversation after failure, when the
first post-compaction request still exceeds the threshold, or when a first
prompt with no history already exceeds it. Clones and subsequent submissions in
the same chat share suppression; independent children and forks do not. Changing
settings, including disabling and re-enabling compaction, does not lift
suppression. Manual compaction remains available when automatic compaction is
disabled or suppressed and does not reset suppression.

The separate hard `max-prompt-bytes` limit (default 1.5 MiB,
`GREMLINS_MAX_PROMPT_BYTES`) still applies. Exceeding it fails the request with
`PromptTooLarge` rather than silently dropping earlier turns. These limits use
the snapshot described under [backoff schedules](#settingsyaml-backoff-schedules).

### Model specifier syntax

Model specifiers follow the URI grammar: the canonical form
`model://provider/model?k=v,...`, or the scheme-omitted stub
`provider/model?k=v,...`.

```
model://provider/model?k1=v1,k2=v2,...
provider/model?k1=v1,k2=v2,...
```

**Examples:**

```
xai/grok-4?reasoning={"effort":"high","summary":"auto"}
openrouter/deepseek/deepseek-v4-pro?reasoning={"effort":"high","summary":"auto"},thinking=deepseek
openai/gpt-4o-mini?temperature=0.7
model://xai/grok-4?reasoning={"effort":"high","summary":"auto"}
```

`?` is the only params introducer. The provider is the first path segment; the
model is everything after it and before the first `?`, preserved verbatim — so
`openrouter/some/model:free` names the model `some/model:free`, and colon
suffixes like `:free`, `:online`, or `:nitro` stay inside the model.

Params after the `?` are resolved per backend. A key either sets a
**typed** request field — overriding that backend's default for the key — or
passes through to `additional_params` with JSON-coerced typing. Knowing which is which matters:
a typed key parses strictly, so `temperature=hot` fails the model build rather
than being forwarded as a string.

A value may be a JSON object or array, in which case commas inside balanced
braces/brackets or double-quoted strings do not split parameters. This is how a
JSON-shaped typed key such as `cache_control` carries more than one field:

```
anthropic/claude-sonnet-4?cache_control={"type":"ephemeral","ttl":"1h"},max_tokens=4096
```

**Typed keys** (accepted value shapes):

| Key | Shape | Backends |
|---|---|---|
| `temperature` | `f64` (e.g. `0.7`) | all native backends |
| `max_tokens` | `u64` (e.g. `4096`) | all native backends |
| `parallel_tool_calls` | `bool` (default `true`) | `openai`, `xai`, `openrouter`, `foundry` (`openai-responses`) |
| `cache_control` | JSON object (default `{"type":"ephemeral"}`; `null` disables) | `anthropic`, `openrouter`, `foundry` (`anthropic-messages`) |
| `intent` | `edits` / `panel` | `copilot` |
| `route` | `responses` / `chat` (default: automatic discovery) | `copilot` |
| `strict_tools` | `bool` | `copilot` |
| `tool_result_array_content` | `bool` | `copilot` |

`temperature` and `max_tokens` are emitted as typed top-level request fields
(never into `additional_params`). `max_tokens` defaults to `128_000` on
`anthropic` and `foundry` deployments mapped to `anthropic-messages`, and is
opt-in elsewhere. `temperature` is opt-in only — it is
emitted solely from a resolved `temperature`, with no default re-introduced.

**Override precedence:** a typed model-spec key overrides the backend or
harness default for that key; the default applies only when the key is omitted.
Passthrough keys are forwarded as supplied, with JSON-coerced typing.

On `openai`, `foundry` deployments mapped to `openai-responses`, `openrouter`,
and `xai`, `reasoning` is an ordinary passthrough key, not a typed key. Its value
is JSON-coerced into
`additional_params`: `reasoning={"effort":"high","summary":"auto"}` forwards
that object without adding fields or validating its shape or effort value.
Omitting `reasoning` leaves reasoning behavior to the provider; it does not
mean zero reasoning or zero reasoning-token cost.

**Malformed typed values are a model-build error** — for example, an invalid
Copilot `intent` fails the model build. Unknown keys (e.g. `foo=bar`) pass through
to `additional_params` with JSON-coerced typing.

Copilot's `route` option accepts only `responses` or `chat`; invalid values are
rejected before inference. It overrides endpoint discovery and is never sent in
the inference payload.

### Filesystem overrides

These are primarily for testing but can be used to redirect gremlins I/O.
The harness itself sets `GREMLINS_PROJECT_ROOT` for every stage and bootstrap
command, so definition authors can also rely on it at runtime — the override
path is for testing and redirection, not the only way it exists.

| Variable | Description |
|---|---|
| `GREMLINS_SANDBOX_ROOT` | Re-bases `state_root()`, `work_root()`, and `user_config_root()` under a single directory. When set, all gremlin state and worktrees live under this path. |
| `GREMLINS_PROJECT_ROOT` | Overrides the project root directory (normally the cwd at launch time). |

### Internal (set by gremlins itself)

These are set by the launcher or executor and should not be set manually:

| Variable | Set by | Description |
|---|---|---|
| `GREMLINS_GREMLIN_ID` | Launcher | The current gremlin's unique ID. Stages and state bookkeeping no-op without it. |
| `GREMLIN_WORKDIR` | Executor | The gremlin's workspace directory. Always created by the harness before any stage runs. Referenced in the agent stage's system prompt preamble. |
| `GREMLINS_BOOTSTRAP_CWD` | Launcher | The original cwd captured at launch time. |
| `GREMLINS_SCRATCHPAD` | Agent runtime | Harness-managed directory outside the project for disposable files, available to agents, chat, Task workers, and their commands only. Cleared according to the `scratchpad` settings and deleted by `gremlins rm`. See [Scratchpad](#scratchpad). |
| `GREMLINS_BIN` | Executor / land | Temporary directory containing the run's captured scripts. Available to bootstrap, stages, and land commands; do not persist this path. Use `export PATH="${GREMLINS_BIN}:${PATH}"` to invoke scripts by name. |

## What can a gremlin do to my machine?

Gremlins are restricted to an allowlist of tools (Read, Edit, Write, Bash,
Grep, Glob, Landscape). Their file tools and Bash commands can reach the gremlin's
git worktree and its scratchpad for temporary files.

| Tool | Description |
|---|---|
| `Read` | Read file contents with offset/limit pagination, capped by `read.max-tokens` (default `25000`) per call. Each returned line is prefixed with its 1-based line number. |
| `Write` | Create or overwrite a file; parent directories are created as needed. |
| `Edit` | Make one or more non-overlapping `old_string` → `new_string` replacements in a file. Each `old_string` must be unique. |
| `Bash` | Execute a shell command via `bash -c`. Scoped to the gremlin's worktree; direct path references outside it are blocked. |
| `Grep` | Search file contents using a Rust regex pattern. Returns `path:line:content` matches. Skips `target/`, `.git/`, and common build dirs. |
| `Glob` | Find files matching a glob pattern. Supports `**` for recursive matching. |
| `Landscape` | Show the structural outline of a file or directory. For a file, returns space-separated `line\|kind\|name` items on a single line. For a directory, returns a tree-formatted outline where directory headers end in `/` and file headers end in `:` followed by space-separated items. Accepts optional `depth` (directories only) and `token_budget` (directories only) parameters. |

Gremlins can read and modify files inside that worktree and block direct
path references outside it. This is a best-effort token check, not a full
sandbox — indirect references (heredocs, computed paths) may not be caught.

**Honest disclaimer**: The allowlist limits *reach* — what paths and tools the
agent can invoke. It does not limit *impact within reach*. A gremlin with
write access to your worktree can make any change inside it. Review landed
commits before merging.

For all providers, gremlins owns the tool layer and enforces worktree/cwd
containment directly.

Gremlin worktrees live under a stable, gremlins-scoped prefix in the system
temp directory. Discover it at runtime:

```sh
gremlins paths work-root
```

On Linux/macOS this is `/tmp/gremlins`; the OS reclaims orphaned worktrees
on reboot.

### Local environment overrides

If `.gremlins/env` exists in the project root, gremlins sources it through
`bash` at startup and merges any new or changed variables into the process
environment before any stage runs. All subprocesses (plan, implement, verify,
review) inherit the result automatically.

> **Security warning:** because `.gremlins/env` is executed as a bash script,
> it can run arbitrary code. Do not run gremlins in a repository unless you
> have reviewed the contents of `.gremlins/env` and trust them.

The file is sourced via `bash`, so it can use command substitution,
conditionals, and anything bash supports:

```sh
export RUST_BACKTRACE=1
export RUST_LOG=debug
export TEST_DATABASE_URL=postgresql://localhost/mydb_test
```

Add `.gremlins/env` to your `~/.gitignore_global` or project `.gitignore`.

## Internals docs

- [`crates/gremlins/`](crates/gremlins/) — main crate: executor, stages, clients, artifacts, CLI
- [`DESIGN.md`](DESIGN.md) — system design
- [`plans/`](plans/) — design notes and feature sketches