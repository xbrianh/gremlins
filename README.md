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
For `cmd/<command>`, the command must be on `PATH`.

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

**Azure OpenAI / Azure AI Foundry** uses `azure-openai/<deployment>` as the model
specifier. Set `GREMLINS_AZURE_OPENAI_ENDPOINT` (required) and one of
`GREMLINS_AZURE_OPENAI_TOKEN` (Entra ID bearer token) or `GREMLINS_AZURE_OPENAI_API_KEY`
(API key). Optionally set `GREMLINS_AZURE_OPENAI_API_VERSION` (defaults to
`2024-10-21`).

Alternatively, configure Azure in `~/.config/gremlins/providers.yaml` under an
`azure-openai` key:

```yaml
azure-openai:
  endpoint: "https://example.openai.azure.com"
  api-version: "2025-01-01"   # optional; defaults to "2024-10-21"
  token: "<entra-id-bearer-token>"
  api-key: "<api-key>"
```

Environment variables take precedence over the corresponding
`providers.yaml` values.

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
select a conversation. Watch Enter is the only selection path: a run row
opens aggregate run output, and an invocation row selects that concrete
invocation. Selection does not pause execution or open input. Select the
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
then returns to chat.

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
| `launch <name>` | Launch a background gremlin by definition name (`gremlins launch --list` to see available) |
| `resume` | Re-spawn an existing gremlin from its recorded stage |
| `stop` | Send SIGTERM to a running gremlin and wait for it to exit |
| `land` | Land a finished gremlin onto the current branch, then clean up |
| `rm` | Delete a gremlin's state directory and worktree |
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
| `clean` | Clean finished gremlin state directories |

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
| `--wait` | Block until the spawned gremlin exits; return its exit code |
| `--base-ref <ref>` | Git ref to branch the worktree from; defaults to `"HEAD"` (current branch). When the definition declares a `base_ref` bootstrap source, this flag overrides it. |
| `--model <spec>` | `provider/model` string supplying the definition default only when the YAML has no `default_model` |
| `--telemetry` / `-v` | Enable per-turn telemetry (TTFT, token counts, cache hit ratio) in the gremlin log |
| `--log-level LEVEL` | Reserved launch option, not a pipeline argument: save the run threshold from launch (`off`, `error`, `warn`, `info`, `debug`, exact lowercase). Example: `gremlins launch --log-level debug DEFINITION`, where `DEFINITION` is a pipeline name. |

#### Per-definition flags

Additional flags are generated from the definition's `bootstrap.source` block.
Each source key becomes a `--<key>` flag (required unless `optional: true`).
For example, the `gh` definition declares `plan` and `instructions` sources, so
`gremlins launch gh --help` shows `--plan` and `--instructions`. Run
`gremlins launch <name> --help` to see the full list for a given definition.

## Definition configuration

Gremlins runs a sequence of stages defined in a YAML file. The bundled
definitions work out of the box; a project-local YAML can override any of them.

### Discovery order

`--definition <name|path>` resolves as follows:

1. A value with a `.yaml` suffix or more than one path component is loaded
   directly as a filesystem path.
2. Otherwise `./.gremlins/<name>.yaml` is checked
   (project-local definition).

The definition name is the first non-flag argument to `gremlins launch`. Run `gremlins launch --list` to see all available definition names.

### Selecting a definition

```sh
gremlins launch local   # bundled local.yaml
gremlins launch gh      # bundled gh.yaml
```

### Schema reference

**Top-level keys:**

```yaml
default_model: xai/grok-4    # required; provider/model string

github_integration: true      # optional; enables gh CLI integration

bootstrap:                    # optional; CLI contract and setup commands
  source:
    plan:
      type: [filepath, string]
      optional: true
  launch_cmds:
    - gremlins:bind_artifact("artifact://plan.md", plan)
  cmds:
    - "cargo build"
  code-style: code_style.md

prompt_dir: ../prompts        # optional; relative to YAML, defaults to the YAML's directory

stage-definitions:            # optional; reusable stage patterns
  normalize:
    type: exec
    options:
      cmds: ["cargo fmt --all && cargo clippy --fix --allow-dirty"]

land:                         # optional; exec stage run by `gremlins land`
  interpolation:
    PR_URL: content("artifact://pr-url.txt")
  options:
    cmds:
      - gh pr merge --squash --delete-branch "{PR_URL}"

stages:
  - type: plan
    prompt: [code-style, plan.md]
```

| Key | Description |
|---|---|
| `default_model` | **Required.** `provider/model` string used for stages without an explicit `model:` |
| `github_integration` | If true, fetches `origin/<branch>` before creating worktrees and enables `gh` CLI use. |
| `bootstrap` | CLI source flags, launch-only commands, per-worktree commands, and `cli_out` artifact bindings. See [Bootstrap block](#bootstrap-block). |
| `prompts` | Named prompt map. Each key maps to a prompt string or list; referenced by name in stage `prompt:` fields. |
| `prompt_dir` | Directory that bare-name `prompt:` paths resolve against, relative to the YAML file. Defaults to the YAML's directory. |
| `stage-definitions` | Named reusable stage patterns. Values can be inline dicts or names that resolve to YAMLs under `.gremlins/stages/`. |
| `land` | An `exec` stage run by `gremlins land` (e.g. `gh pr merge`). See [Land block](#land-block). |
| `stages` | Ordered list of stage entries or parallel groups |

**Per-stage keys:**

| Key | Description |
|---|---|
| `name` | Unique stage identifier; used for `resume` targeting |
| `type` | Stage type — a primitive (`agent`, `exec`, `loop`, `parallel`, `sequence`), a recipe YAML from `.gremlins/stages/` (`plan`, `implement`, `verify`, etc.), or a `stage-definitions` key |
| `model` | `provider/model` string; overrides `default_model` for this stage |
| `prompt` | Path or list of paths. A bare `NAME` resolves from the definition's `prompt_dir`. |
| `options` | Free-form dict passed to the stage |
| `skip_if_exists` | Artifact key; if this artifact is verified to exist, skip the stage |
| `interpolation` | Map of variable names to registry key lookups: URI strings, `content("URI")` expressions, and optional `?default` fallbacks (see [Artifact binding](#artifact-binding)) |
| `bind` | Map of local variable names to URI strings; bound files are registered under the URI and the key is available for `{var}` substitution within the same stage (see [Artifact binding](#artifact-binding)) |
| `body` | List of child stages (for `loop` and `sequence` types) |
| `max-iterations` | Max loop iterations (for `loop` type; also settable via `options.max_iterations`) |
| `stop_when_exists` | Artifact key that terminates the loop when bound (for `loop` type) |
| `max_concurrent` | Max simultaneously running children (for `parallel` groups) |
| `cancel_on_error` | If true, cancel outstanding parallel children when one bails (default: false) |
| `error_policy` | `"any"` (default) or `"all"` — when to halt the parallel group on child bail |

**Launch model precedence (highest first):** per-stage `model:`, enclosing composite's explicit `model:`, selected default profile's `model-by-stage`, settings `default-model-by-stage`, then the definition default. Stage maps use an exact match, then the longest matching prefix. The definition default is the YAML's `default_model:`; launch `--model` or settings `default-model` fill that default only when the YAML does not declare one. Resume `--model` instead replaces all selection pins for remaining or rerun work (see [recovery](#recovering-from-gremlin-failures)).

**Parallel-group form:**

```yaml
- name: reviews
  type: parallel
  body:
    - name: review-detail
      type: review-code
      model: xai/grok-4
    - name: review-security
      type: review-code
      model: xai/grok-4
  max_concurrent: 2         # optional; defaults to all children at once
```

| Key | Description |
|---|---|
| `name` | Group identifier |
| `type` | Must be `parallel` |
| `body` | List of child stage entries (no nesting allowed) |
| `max_concurrent` | Max simultaneously running children (optional) |

### Model specifiers

Model values accept canonical `model://provider/model` URIs or scheme-omitted `provider/model` strings everywhere a model is selected: definition defaults, stages, settings, task mappings, and CLI `--model`. Both support `?key=value,...` parameters. The command backend is the exception: use `cmd/<command>`, never `model://cmd/...`. Use `profile/<name>` to select a named settings profile.

```yaml
default_model: xai/grok-4     # all stages default to this
stages:
  - name: plan
    type: plan
  - name: implement
    type: implement
    model: openai/gpt-4o      # this stage uses openai instead
```

Providers: `openai`, `chatgpt`, `xai`, `openrouter`, `anthropic`, `azure-openai`, `copilot`, `cmd`. Launch `--model` supplies the definition default only when the YAML does not declare `default_model:`; it does not override stage selections. Resume `--model` has replacement semantics instead.

#### Model profile example

In `~/.config/gremlins/settings.yaml`:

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
by the authenticated account's `/models` catalog for the exact model ID. For example:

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

### `prompt:` field

```yaml
prompt: plan.md                                             # single file
prompt: [code_style.md, plan.md]                            # concatenated with \n\n
```

Each entry resolves relative to the definition's top-level `prompt_dir:`
(relative to the YAML file; defaults to the YAML's own directory).

Lists are joined with `\n\n` before being passed to the stage.

By convention, project-local prompts live in `./.gremlins/prompts/` (a peer
of `./.gremlins/`, not nested under it) and definitions set
`prompt_dir: ../prompts`.

### `options:` field

A free-form dict passed verbatim to the stage. Selected options by stage
(see [`gremlins/stages/AGENTS.md`](gremlins/stages/AGENTS.md) for the full list):

**`verify`** — runs a list of shell commands with an agent fix-loop:

```yaml
options:
  cmds: ["make check", "make test"]  # commands to run (joined with &&)
  max_iterations: 3                  # fix-loop retries (default: 3)
```

**`agent`** — supports `options.model` to override the definition-default model for that stage (used by the `handoff` recipe's `model: haiku`).

### Stage types: primitives

Five primitive stage types are built into the engine:

| Type | Description |
|---|---|
| `agent` | Resolves `interpolation:` artifacts, renders prompt, invokes the agent, verifies `bind:` artifacts |
| `exec` | Runs shell commands (`options.cmds` joined with `&&`) with `interpolation:`/`bind:` artifact bindings |
| `loop` | Iterates `body` stages until `stop_when_exists` is bound or `max-iterations` is exhausted |
| `parallel` | Fan-out/fan-in: runs `body:` children concurrently (up to `max_concurrent`) |
| `sequence` | Runs `body` stages sequentially using child state |

### Stage types: recipes

Stages provided as YAML recipes under `.gremlins/stages/` that the
preprocessor auto-resolves by type name. Use them as `type: <name>` —
the preprocessor checks recipe names when no primitive or
`stage-definitions:` key matches, so bare `type: plan`, `type: implement`, etc.
will find the corresponding YAML in `.gremlins/stages/`.

| Recipe type | Recipe file | Description |
|---|---|---|
| `plan` | `stages/plan.yaml` | Local planning: agent writes `plan.md` + set-description |
| `plan-gh` | `stages/plan_gh.yaml` | GitHub planning: agent writes plan, publishes as issue, sets description |
| `implement` | `stages/implement.yaml` | Implementation: agent + git-commit + progress guard |
| `verify` | `stages/verify.yaml` | Run commands, fix loop, bail on exhaustion |
| `github-open-pr` | `stages/github_open_pr.yaml` | Compose PR title/body, push branch, open PR |
| `github-push-to-pr-branch` | `stages/github_push_to_pr_branch.yaml` | Push HEAD to existing PR branch |
| `github-request-copilot-review` | `stages/github_request_copilot_review.yaml` | Add Copilot as PR reviewer |
| `github-wait-copilot` | `stages/github_wait_copilot.yaml` | Poll until Copilot posts a non-pending review |
| `github-wait-ci` | `stages/github_wait_ci.yaml` | Poll CI checks, fix loop, bail on exhaustion or `REVIEW_REQUIRED` |

Recipes with `required-prompt: true` (`plan`, `plan-gh`, `implement`, `verify`, `github-wait-ci`) must receive a `prompt:` at the call site. Recipes with `required-options` (`verify` requires `cmds`) must receive those options.

### Bootstrap block

The `bootstrap:` top-level key controls CLI flags and setup commands:

```yaml
bootstrap:
  source:
    plan:
      type: [filepath, string]
      optional: true
    instructions:
      type: string
      optional: true
  launch_cmds:
    - gremlins:bind_artifact("artifact://plan.md", plan)
  cmds:
    - "cargo build"
  cli_out:
    pr: "opaque://pr/{read:pr-num}"
```

| Key | Description |
|---|---|
| `source` | Declares CLI flags. Each key becomes a `--<key>` flag (required unless `optional: true`). Supported types: `filepath`, `string`. |
| `launch_cmds` | Shell commands run once at launch. Supports the `gremlins:bind_artifact(uri, source_key)` DSL for resolving source values into artifacts. |
| `cmds` | Shell commands run in every worktree (e.g. `cargo build` to build the crate). |
| `cli_out` | Artifact bindings computed at launch from source values (e.g. binding an `opaque://pr/{read:pr-num}` URI from a `--pr-num` flag). |

The `gremlins:bind_artifact` DSL resolves a source value (GitHub issue ref, filepath, or inline text) and binds it as an artifact in the registry. GitHub issue refs (`#N` or `owner/repo#N`) are downloaded via `gh issue view`.

> **Note:** Per-worktree bootstrap commands now live exclusively in the definition's `bootstrap.cmds`. The old `.gremlins/bootstrap.yaml` overlay file is no longer read — move any entries there into the `bootstrap.cmds` block of your gremlin definition YAML.

### Land block

The `land:` top-level key defines an `exec` stage run by `gremlins land`. It replaces the default land behavior (squash-merge or fast-forward) with a custom command:

```yaml
land:
  interpolation:
    PR_URL: content("artifact://pr-url.txt")
  options:
    cmds:
      - gh pr merge --squash --delete-branch "{PR_URL}"
```

When a definition declares `land:`, `gremlins land` runs this stage instead of the built-in merge logic. The stage runs in the project root (not the worktree). Land commands receive the same `GREMLINS_*` runtime environment variables that stages and bootstrap commands get (`GREMLIN_WORKDIR`, `GREMLINS_GREMLIN_ID`, `GREMLINS_PROJECT_ROOT`, etc.).

### Parallel groups

Wrap sibling stages in a `type: parallel` group with a `body:` list to run them concurrently:

```yaml
default_model: xai/grok-4

stages:
  - type: plan
    prompt: [code-style, plan.md]

  - name: reviews
    type: parallel
    body:
      - name: review-detail
        type: review-code
      - name: review-security
        type: review-code
    max_concurrent: 2

  - name: address-code
    type: agent
```

**Execution and failure:** The parallel group executes in three phases:
1. **Fan-out** — each child stage starts independently as a subprocess
2. **Concurrent execution** — all children run simultaneously (up to `max_concurrent`)
3. **Fan-in** — all children finish or one bails; siblings continue running until group completion

If any child fails (raises `Bail`), the definition halts after the group finishes —
siblings are not cancelled mid-run by default. This can be changed with `cancel_on_error: true`
to cancel outstanding tasks immediately. The bail is evaluated via `error_policy` (default: `any`,
meaning one failed child halts the group; set `error_policy: all` to halt only when all children bail).
Subsequent stages are skipped; the operator can resume or ack the group via CLI.

**State isolation:** Each child gets its own state directory and subprocess.
Model overrides, worktree paths, and artifact bindings are isolated per-child.
Children run in parallel without blocking each other. Parent `state.json` is updated
during the concurrent phase (e.g., `active_children` snapshot); copying child artifact
bindings into the parent registry is deferred until fan-in completes.

**Resume targeting:** Use the full child gremlin ID (form: `<parent-id>--<group-name>--<child-key>`,
visible in fleet view) to resume a specific child. Resuming the parent group ID re-spawns all
children that haven't landed.

**Base ref propagation:** Child worktrees are derived from the parent's `base_ref` as recorded in state.

### Worked example: project-local override

Create `.gremlins/local.yaml` to override the bundled `local`
definition. This example adds a `verify` stage before `review-code` and
overrides the model for the address stage:

```yaml
default_model: xai/grok-4

stages:
  - { type: plan,       prompt: [code-style, plan.md] }
  - { type: implement,  prompt: [code-style, implement.md] }
  - { type: verify,              options: { cmds: ["cargo test"] }, prompt: verify_fix }
  - { type: review-code }
  - { name: address-code, type: agent, model: openai/gpt-4o, prompt: [code-style, address.md, bail_section.md], interpolation: {text: review-code} }
```

Add a `prompt:` key to any stage to supply a custom prompt; paths are
relative to the YAML file. `review-code` uses a fixed prompt and ignores
per-stage `prompt:` overrides.

### Worked example: parallel reviewers

Run two `review-code` passes in parallel, then address both:

```yaml
default_model: xai/grok-4

stages:
  - { type: plan,       prompt: [code-style, plan.md] }
  - { type: implement,  prompt: [code-style, implement.md] }

  - name: reviews
    type: parallel
    body:
      - name: review-detail
        type: review-code
      - name: review-security
        type: review-code
    max_concurrent: 2

  - { name: address-code, type: agent, prompt: [code-style, address.md, bail_section.md], interpolation: {text: review-code} }
```

### Stage definitions

YAML `stage-definitions:` lets you name and reuse stage patterns within a definition:

```yaml
stage-definitions:
  review-base: &review-base
    type: review-code
    model: xai/grok-4
    prompt: code_style.md

stages:
  - { type: plan, prompt: [code-style, plan.md] }
  - { type: implement, prompt: [code-style, implement.md] }
  - name: review-detail
    <<: *review-base
    prompt: [code_style.md, detail_review.md]
  - name: review-security
    <<: *review-base
    prompt: security_review.md
```

Definitions provide base `type`, `options`, and `prompt`. Call-sites can override
`prompt` and `options` via YAML anchors (as shown above) or via template placeholders
in multi-stage recipes. Call-sites own the `name:`, `interpolation:`, and `bind:` keys;
`bind:` is forbidden inside a definition, but `interpolation:` can be declared and will be
merged with call-site `interpolation:` values. For single-stage definitions, only `name`, `interpolation`,
and `bind` keys can be safely overridden; to vary `prompt` or `options`, use anchors.

### Artifact binding

Stages can bind artifacts via `interpolation:` and `bind:` maps. These define what data
flows between stages in the definition:

```yaml
stages:
  - name: scan
    type: exec
    options:
      cmds: ["./scan > \"{report}\""]
    bind:
      report: file://session/report

  - name: analyze
    type: agent
    interpolation:
      report: content("file://session/report")
    prompt: |
      The scanning report:
      {report}

      Propose fixes.
```

**Artifact URI schemes:**
- `file://session/<name>` — Session artifact: a file created under the gremlin's artifact directory
- `git://ref/<name>` — Git ref name (e.g., `git://ref/main` returns the string `main`)
- `git://commit/<sha>` — Commit SHA (e.g., `git://commit/abc123def` returns the full SHA)
- `git://range/<base>..<head>` — Commit range/log between two refs
- `opaque://pr/<n>` — Opaque PR identifier. Resolution returns `{"uri": "opaque://pr/<n>"}`
  (the URI string itself) without calling external tools; downstream stages pass it to shell
  commands that need the PR number (e.g., `${uri##*/}` to extract `<n>`)
- `git://range` — Special shorthand: the `exec` stage snapshots HEAD before running and binds the resulting range afterwards

**Artifact binding semantics:**
- `interpolation:` values are registry key lookups: a URI string (e.g., `file://session/report`), an optional `?default` fallback (e.g., `mykey?fallback`), or a `content("URI")` expression that reads and inlines file contents. To avoid bugs from shell-written files injecting stray newlines, `content()` trims leading and trailing whitespace by default. Pass `raw=True` to preserve the exact file content: `content("artifact://hash.txt", raw=True)`
- `bind:` values are URI strings naming what the stage produces; the bind map key is a local variable name for `{var}` substitution within the same stage's templates (prompts, cmds)
- After a stage completes, bound artifacts are registered under their URI strings; downstream stages reference those URI strings in their `interpolation:` maps
- `interpolation:` can be declared in a stage definition and will be merged with call-site `interpolation:` values; `bind:` cannot appear inside a definition

### Stage definitions and recipes

Some stage types are provided as YAML recipes under `.gremlins/stages/` that the
preprocessor auto-resolves by type name. For custom stages not in that directory,
wire them via `stage-definitions:`:

```yaml
stage-definitions:
  github-push-to-pr-branch: github_push_to_pr_branch

stages:
  - { name: push, type: github-push-to-pr-branch }
```

A bare name resolves to `.gremlins/stages/<name>.yaml`. If no such file exists,
the definition's own directory is searched next.

### Reference definitions

The canonical pipeline definitions ship as examples under `.gremlins/`:

- `.gremlins/local.yaml` — `gremlins launch local`
- `.gremlins/gh.yaml` — `gremlins launch gh`

Copy or reference these in your own `.gremlins/` overlay directory when
bootstrapping a new project.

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
restart from the bailed stage with the current worktree state. After an explicit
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
- The group halts after all currently-running children finish (not mid-run), unless `cancel_on_error: true`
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
| `GREMLINS_REASONING_EFFORT` | *(unset)* | Reasoning effort for OpenAI-compatible backends (`openai`, `xai`, `openrouter`, `azure-openai`). One of `low`, `medium`, `high`. Unset disables reasoning entirely (no token cost) for `openai` and `azure-openai`; `xai` and `openrouter` reason by default with effort `high`. Only takes effect for models that support reasoning. Per-model `reasoning=` params override this default — see [Model specifier syntax](#model-specifier-syntax) below. |
| `GREMLINS_STREAM_IDLE_TIMEOUT` | `600` | Stream idle timeout in seconds for OpenAI-compatible backends. If the model produces no output for this duration the stream is cancelled and the call is retried. |
| `GREMLINS_AGENT_MAX_TURNS` | `1000` | Maximum agent loop turns. Guards against runaway tool-call loops. Falls back to `GREMLINS_OPENAI_AGENTS_MAX_TURNS` for backward compatibility. |
| `GREMLINS_LOG_LEVEL` | `info` | Daemon startup threshold for daemon diagnostics (including `executor.log`); `RUST_LOG` does not take precedence. Does not initialize run levels. Use `gremlins log-level` for live daemon control or `gremlins log-level --id RUN` for live run control; see [log levels](#live-log-levels-and-launch-time-capture). |
| `GREMLINS_TELEMETRY` | *(unset)* | Set to `1` or `true` to enable per-turn telemetry (TTFT, token counts, cache hit ratio) in the gremlin log. Equivalent to the `--telemetry` / `-v` CLI flag. |
| `GREMLINS_ARTIFACT_REMINDER_BUDGET` | `3` | How many times the agent loop will nudge the model when expected output artifacts have not been bound yet. |
| `GREMLINS_COMPLETION_NUDGE_BUDGET` | `11` | How many empty-turn nudges to inject before giving up on a stuck agent loop. |

### settings.yaml backoff schedules

Retry backoff schedules are configurable in `~/.config/gremlins/settings.yaml`
under a `backoff:` block. Each key is an ordered list of delays in seconds;
the agent loop retries with `schedule[0]`, then `schedule[1]`, and so on
until the list is exhausted. Present keys replace their default schedule, and
an omitted section or key falls back to the default.

```yaml
backoff:
  turn-retry: [2.0, 5.0, 10.0, 60.0, 120.0]  # default
  timeout-retry: [5.0, 15.0, 30.0]            # default
```

| Key | Default | Description |
|---|---|---|
| `turn-retry` | `[2.0, 5.0, 10.0, 60.0, 120.0]` | Per-attempt backoff, in seconds, for retryable stream errors (429 / 5xx / no-HTTP-status) retried against the same turn. |
| `timeout-retry` | `[5.0, 15.0, 30.0]` | Per-attempt backoff, in seconds, for stream idle-timeout retries. |

### settings.yaml landscape settings

The `landscape:` block in `~/.config/gremlins/settings.yaml` groups
landscape-related configuration:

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
`landscape.max-tool-tokens` in `settings.yaml` (unset by default, meaning no
cap). When the budget is exceeded the tool returns `Error: budget exceeded`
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

Proactive conversation compaction has been removed: a transcript is now
replayed verbatim for the whole run, so the only ceiling is the hard
`max-prompt-bytes` limit (default 1.5 MiB, `GREMLINS_MAX_PROMPT_BYTES`).
Exceeding it fails the request with `PromptTooLarge` rather than silently
dropping earlier turns.

The `compaction:` block in `settings.yaml` (`threshold-tokens`) and the
`GREMLINS_COMPACTION_THRESHOLD_TOKENS` env var are still parsed and accepted
but have no effect; they are reserved for the replacement compaction design.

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
xai/grok-4?reasoning=high
openrouter/deepseek/deepseek-v4-pro?reasoning=high,thinking=deepseek
openai/gpt-4o-mini?temperature=0.7
model://xai/grok-4?reasoning=high
```

`?` is the only params introducer. The provider is the first path segment; the
model is everything after it and before the first `?`, preserved verbatim — so
`openrouter/some/model:free` names the model `some/model:free`, and colon
suffixes like `:free`, `:online`, or `:nitro` stay inside the model.

Params after the `?` are resolved per backend. A key either sets a
**typed** request field — overriding that backend's default for the key — or
passes through to `additional_params` unchanged. Knowing which is which matters:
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
| `reasoning` | `low` / `medium` / `high`, expanded to `{"effort": .., "summary": "auto"}` | `openai`, `xai`, `openrouter`, `azure-openai` |
| `parallel_tool_calls` | `bool` (default `true`) | `openai`, `xai`, `openrouter`, `azure-openai` |
| `cache_control` | JSON object (default `{"type":"ephemeral"}`; `null` disables) | `anthropic` |
| `intent` | `edits` / `panel` | `copilot` |
| `route` | `responses` / `chat` (default: automatic discovery) | `copilot` |
| `strict_tools` | `bool` | `copilot` |
| `tool_result_array_content` | `bool` | `copilot` |

`temperature` and `max_tokens` are emitted as typed top-level request fields
(never into `additional_params`). `max_tokens` defaults to `128_000` on
`anthropic` and is opt-in elsewhere. `temperature` is opt-in only — it is
emitted solely from a resolved `temperature`, with no default re-introduced.

**Override precedence:** a model-spec key always wins over any backend or
harness default for the same key. A default is applied only when the spec omits
the key. A per-model `reasoning=` param overrides `GREMLINS_REASONING_EFFORT`
for that model.

**Malformed typed values are a model-build error**, replacing the old lenient
behavior — for example, an invalid Copilot `intent` no longer silently falls
back to `Panel`. Unknown keys (e.g. `foo=bar`) pass through to
`additional_params` with JSON-coerced typing and never displace a default.

Copilot's `route` option accepts only `responses` or `chat`; invalid values are
rejected before inference. It overrides endpoint discovery and is never sent in
the inference payload.

- The `cmd` provider does not parse params — the full string after `cmd/` is
  treated as the shell command.

### Filesystem overrides

These are primarily for testing but can be used to redirect gremlins I/O.
The harness itself sets `GREMLINS_PROJECT_ROOT` and `GREMLINS_OVERLAY_DIR`
for every stage and bootstrap command, so definition authors can also rely on
them at runtime — the override path is for testing and redirection, not the
only way they exist.

| Variable | Description |
|---|---|
| `GREMLINS_SANDBOX_ROOT` | Re-bases `state_root()`, `work_root()`, and `user_config_root()` under a single directory. When set, all gremlin state and worktrees live under this path. |
| `GREMLINS_PROJECT_ROOT` | Overrides the project root directory (normally the cwd at launch time). |
| `GREMLINS_OVERLAY_DIR` | Overrides the `.gremlins` config directory for definition/prompt discovery. |

### Internal (set by gremlins itself)

These are set by the launcher or executor and should not be set manually:

| Variable | Set by | Description |
|---|---|---|
| `GREMLINS_GREMLIN_ID` | Launcher | The current gremlin's unique ID. Stages and state bookkeeping no-op without it. |
| `GREMLIN_WORKDIR` | Executor | The gremlin's workspace directory. Always created by the harness before any stage runs. Referenced in the agent stage's system prompt preamble. |
| `GREMLINS_STATE_DIR` | Executor | The gremlin's state directory (contains `state.json`, artifacts, and the hermetic `definition.yaml` snapshot). |
| `GREMLINS_BOOTSTRAP_CWD` | Launcher | The original cwd captured at launch time. |

## What can a gremlin do to my machine?

Gremlins are restricted to an allowlist of tools (Read, Edit, Write, Bash,
Grep, Glob, Landscape) and their Bash commands are path-scoped to the gremlin's git
worktree.

| Tool | Description |
|---|---|
| `Read` | Read file contents with offset/limit pagination. Each returned line is prefixed with its 1-based line number. |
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

**Backend differences**: On the `openai`, `xai`, and `openrouter` backends,
gremlins owns the tool layer and enforces worktree/cwd containment directly.
On `cmd` backends, the gremlins-layer containment is **not** translated into
CLI flags or settings — the underlying command reads the operator's ambient
config and enforces whatever the operator has configured there. See "Backend
config inheritance" below.

### Backend config inheritance

The `cmd` backend runs the specified command as a subprocess. It does *not*
materialize a per-gremlin config dir. Whatever the operator has configured
for their interactive session is exactly what the subprocess sees:

- **Settings** — the subprocess reads whatever config files it normally would.
  The gremlins-layer
  `allowed_tools` / `disallowed_tools` block has no effect on `cmd` runs;
  configure tool permissions via your own settings.

  Gremlin worktrees — where the `cmd` subprocess does its file edits —
  live under a stable, gremlins-scoped prefix in the system temp directory.
  Discover it at runtime:

  ```
  gremlins paths work-root
  ```

  On Linux/macOS this is `/tmp/gremlins`; the OS reclaims orphaned
  worktrees on reboot.
- **MCP servers and hooks** — inherited from the user's config.
- **Auth** — follows whatever auth the subprocess command normally uses.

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

### Loader API

- `gremlins/definition/` — `GremlinDefinition`, loader, discovery, and preprocess modules for YAML definition loading, stage parsing, and recipe expansion.

## Internals docs

- [`crates/gremlins/`](crates/gremlins/) — main crate: executor, stages, clients, artifacts, CLI
- [`DESIGN.md`](DESIGN.md) — system design
- [`plans/`](plans/) — design notes and feature sketches