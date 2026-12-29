# Gremlin Definition Reference

## Files and discovery

Write pipelines in `.gremlins/<name>.gremlin.md`, recipes in
`.gremlins/stages/<name>.gremlin.md`, shared prompts in `.gremlins/prompts/`,
and scripts in `.gremlins/bin/`. The filename before `.gremlin.md` is the name:
lowercase letters, digits and single hyphens, at most 64 characters, without
leading or trailing hyphens. The selected overlay is searched before the
project's `.gremlins/`. Other files are not discovered as definitions.
Agents see pipelines as `name — description`.

`gremlins validate <name>` validates and prints the expanded stage tree.
`gremlins bundle <name>` prints expanded JSON; a run stores it as
`definition.json`. A `.json` file can also be launched by path. Expanded JSON is
machine output, not something to write by hand. Like prompt files, scripts under
the overlay's `bin/` are saved at launch. At runtime, saved scripts are
materialized into a temporary directory exposed as `${GREMLINS_BIN}`; do not
hard-code a project or state-directory script path. Resume and `gremlins land`
use the run's own saved copy, not later overlay edits. To fix a script in a
stopped run, edit the file under `bin/` in the run's state directory, then
resume. The project's scripts are unaffected.

## Header and settings

A pipeline starts with a `---` header. This complete small pipeline belongs in
`.gremlins/summarize.gremlin.md`:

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

A run starts in an empty `$GREMLIN_WORKDIR`; a gremlin that reads or changes the
project must check it out there in a `launch` fence, as above.

Without block markers, the body is one agent stage named `agent`. Adding any
marker makes a stage tree; prose before the first marker is documentation that
no model sees. Prefer inline prompts; move shared or lengthy text into files.
About 500 lines is a reasonable ceiling for a definition.

The header and `config` fences use the same flat settings syntax:

```text
# Whole-line comment.
inputs.brief: artifact://brief.md
outputs.report?: artifact://report.md
prompt-files[]: style_guide.md
idle-timeout: 900
```

- One `key: value` per line, split at the first colon followed by a space.
  Blank lines and whole-line `#` comments are ignored; later `#` is literal.
- Groups use dots; entry names cannot contain dots. Lists append one item per
  `key[]` line. Do not repeat scalar keys or mix scalar and list forms.
- Settings cannot be indented, lack a key, or have an empty value. Values are
  trimmed but need no quoting or escaping, including colons and shell text.
- Types follow the key; recipe call options follow their declarations. JSON
  string literals are decoded for string settings; use `""` for empty text.
  Types are checked after recipe substitution.
- Harness keys are hyphenated, with no aliases. Author-chosen bindings,
  arguments and options can use either naming style.

| Pipeline header key | Meaning |
|---|---|
| `name` | Optional; must match the filename |
| `description` | Required, at most 1,024 characters; describe what it does and when to use it, in the third person, with likely request words |
| `disable-model-invocation` | Default `false`; `true` hides it from agents, not human launchers |
| `license`, `compatibility` | Optional text; compatibility is at most 500 characters and is not enforced |
| `metadata.<key>` | Free-form metadata for other tools |
| `model`, `task-models.<task>` | Default model and per-task models, including profiles resolved at launch |
| `arguments.<name>` | Launch flag `--<name>`: `string`, `filepath`, or `filepath, string`, then optional `?`, then optional `= default` |
| `require-one-of[]` | Comma-separated argument group; at least one must be supplied |
| `bind.<argument>` | Bind a declared launch argument to an artifact URI, for example `bind.plan: artifact://plan.md` |

An argument with a default may always be omitted. Scripts belong in blocks, not
the header. Description, invocation visibility, license, compatibility and
metadata are not stored in the snapshot. Pipeline-only keys in recipes, and
recipe-only keys in pipelines, are errors.

## Pre-tool hooks

The pipeline header and `config` fences on `agent`, `sequence`, `parallel`, and
`use` accept:

```text
hooks.pre-tool-use.Bash[]: $GREMLINS_BIN/guard-bash
hooks.pre-tool-use[]: $GREMLINS_BIN/log-tool
```

A selector is an exact registered tool name other than `Done`; omitting it
matches every tool. Blank commands, unknown tools, other events, and hooks on
other blocks (including recipe headers) are errors with file and line. A scope
with hooks must have an agent beneath it.

Expansion adds hooks to every descendant agent: header first, enclosing scopes
outermost first, and agent hooks last. Within each block, declaration order is
preserved across both key forms. Inner scopes cannot clear or replace hooks.
Commands receive no binding or loop substitution and do not count as input or
output uses. Recipe `{{options.x}}` placeholders still expand.

Commands run with `sh -c` in the agent's working directory, with the Bash
environment and `GREMLINS_PROJECT_ROOT` set to the run's project root. Each has a
300-second limit and receives JSON on stdin: `hook_event_name` (`pre-tool-use`),
`cwd`, `run_id`, `stage`, `tool_name`, and `tool_input` (the repaired arguments).
Exit 0 allows execution. Exit 2 stops the hook list and rejects the call, giving
the model stderr or a default event-and-command reason. Any other exit, signal,
timeout, or launch failure prevents execution and fails the stage without retry;
the error identifies the event, command, and failure. Other tool calls in the turn
are cancelled. These rules also apply inside `Task` workers at any depth. In
chat, broken settings hooks warn and continue instead.

Only agents carry hooks in expanded JSON:

```json
"hooks": {"pre-tool-use": [{"tool": "Bash", "command": "$GREMLINS_BIN/guard-bash"}]}
```

Omit `tool` to match every tool. Saved definitions retain hooks for resumed runs
and parallel children. `gremlins validate` lists each agent's hooks in execution
order. Runs use only their definition's hooks, never hooks from `settings.yaml`,
even when launched from chat. Definitions do not support post-tool or stop hooks.

## Stage tree and names

An unindented ATX heading `# @kind name` opens a block outside fences. Kinds are
lowercase; names are single words without dots. Names are optional except on
`use`, where the name selects the recipe. Two authored stage siblings cannot
have the same name.

| Kind | Meaning |
|---|---|
| `agent` | Model stage; body is its prompt |
| `exec` | Shell stage; commands are `run` fences |
| `sequence` | Ordered children, optionally repeated |
| `parallel` | Concurrent children, with optional `fork` and `join` fences before children |
| `use` | Recipe call: `# @use check` selects recipe `check` and inserts its stages |
| `bootstrap`, `land` | Root-only, unnamed, unique setup/landing blocks, not executable stages |

Root blocks are level 1, children exactly one level deeper than their composite
parent. Leaves cannot have children, and a parallel stage cannot directly contain
another parallel stage. Maximum depth is four; put deeper structure
in a recipe, whose tree restarts at level 1. `use` resolves only recipes,
never pipelines or built-in stage kinds.

After expansion, an unnamed stage takes its kind as its name. Recipe stages
keep their authored names; the call does not rename the first stage. Remaining
sibling collisions gain `-2`, `-3`, etc., in declaration order. A multi-stage
recipe called directly under parallel becomes one sequence child named after
the recipe. Elsewhere expansion adds no wrapper. Write an explicit sequence
for a named scope or whole-call control settings. Snapshot names are frozen
for resume. Name important stages to keep paths stable in later runs.

Mistyped markers are errors, including indented `@` headings, unknown or
capitalized kinds, names with spaces, and headings that lose `@` but still look
like a kind alone, a kind plus one word, or a kind followed by a colon.
Other headings inside an agent are prompt text. Fence examples that would look
like markers, use a verbatim prompt, or put them in a prompt file.

## Configuration

An optional `config` fence must be the first nonblank content after its marker.
A later config fence is an error, as is a mislabeled first fence starting with
a config key. There are no special inputs, outputs or options headings.

| Key | Allowed on | Meaning |
|---|---|---|
| `prompt-files[]` | `agent`, `use` | Ordered files relative to `.gremlins/prompts/` |
| `model`, `task-models.<task>` | stages, `use` | Model overrides; land accepts `model` only |
| `inputs.<name>`, `outputs.<name>` | `agent`, `exec`, `land` | Named bindings |
| `options.<name>` | `use` | Recipe arguments typed by the recipe declarations; lists use `[]` |
| `idle-timeout`, `done-check`, `capture-events` | `agent` | Idle seconds, completion-check command, event capture |
| `timeout` | `exec`, `land` | Timeout seconds |
| `max-iterations`, `interval` | `sequence` | Pass limit (default 1), delay seconds |
| `skip-if-exists` | `agent`, `exec`, `sequence`, `parallel`, single-expanded-stage `use` | Skip the stage if this artifact URI already exists; repeating sequences check before and after each pass |
| `max-concurrent`, `cancel-on-error`, `error-policy` | `parallel` | Concurrency limit; cancel siblings on failure (default false); `any` fails on any child failure, `all` only if all fail |

Built-in settings such as `timeout` and `idle-timeout` are direct keys.
Unknown config keys are errors.

Documentation can live before the first marker, under composite markers after
config, in whole-line settings comments, or in shell comments. It never reaches
a model. Exec, bootstrap and land reject prose. Unsupported payload fences are
errors; a generic `bash` example never implies execution.

## Prompts and commands

Agent prompts consist of the `prompt-files[]` entries in order, then the inline
body. This also supplies the caller's prompt on `use`. File paths have one base:
`.gremlins/prompts/`, including subdirectories. To put text before a file, put
that text in another prompt file. Snapshot entries remain separate; execution
joins them with a blank line and trims trailing whitespace from the result.

A single `prompt` fence can be the entire body after config for exact text that
would otherwise look like structure. No adjacent text or second prompt fence is
allowed. A `run` fence inside an agent body is an example, never a command.

Line endings normalize to LF. Payload fences (`prompt`, `run`, `env`, etc.) keep
the text between fences except the final line ending before the close. Add a
blank line before the close to preserve a trailing newline. Nothing else is
trimmed, so heredocs retain their bytes. Prose prompts lose leading/trailing
blank lines and the final newline; interior formatting remains. Use longer
outer fences when nesting fences.

Each `run` fence is one command entry. Entries run in order in one shell session,
share variables, and stop on the first nonzero entry. Prefer one fence per
command: within one fence only the last command's status counts. Use multiline
fences for heredocs, loops or conditionals, handling intermediate failures.
Parallel `fork` and `join` fences follow the same command-entry rules.

Fork commands receive only `{child_key}`, `{child_name}`, `{child_id}`,
`{parent_id}`, `{group_name}` and the workdir environment variables below.
Join commands have an empty substitution map: no artifact or input placeholders.

## Artifacts and runtime substitution

| Setting value | Meaning |
|---|---|
| `artifact://plan.md` | Artifact path; required inputs must exist |
| `artifact://plan.md?` | Optional input path; empty if missing |
| `content("artifact://plan.md")` | Artifact contents instead of path |
| `content("artifact://plan.md")?` | Optional contents; empty if missing |
| `filepath://...` | File input |
| `artifact://{loop_iter}/report.md` | Artifact scoped to a loop pass |

Declare an optional output with a key such as `outputs.report?`; values are
artifact URIs, possibly templated. Required outputs must be written. Bindings
substitute as `{name}` in prompts/commands; runtime normalizes hyphens and
underscores in binding tokens. Rust-built definitions and expanded JSON also
substitute their options as `{name}`. Unresolved inline-body tokens are
errors; unresolved tokens in prompt files warn because files may contain
literal API paths such as `{owner}`. `${name}` is never a binding token.

`{loop_iter}` means the current pass of the nearest repeating sequence.
`{loop_iter - N}` means N passes earlier, for any positive integer N; spaces
around `-` are optional. No other arithmetic is supported. Offsets are allowed
only in optional inputs, including `content(...)`, never outputs or skip guards.
Early passes and use outside a loop resolve missing optional inputs to empty.
In nested loops only the innermost repeating loop moves back.

References in a `use` setting bind to the loop enclosing the call, even if the
recipe introduces another loop. Expanded JSON stores bound references as
`{loop_iter@D-N}`; authors never write that form in Markdown. Validation warns
if no stage in the enclosing loop produces an optional earlier-pass artifact.

## Bootstrap and land

Bootstrap accepts a `config` fence containing only
`outputs.<name>: <artifact URI>`, repeatable `launch` and `cmds` fences, and at
most one `env` fence. Declare arguments, `require-one-of[]` and
`bind.<argument>` in the pipeline header. Put bindings after the argument
declarations, for example `arguments.plan: filepath?` followed by
`bind.plan: artifact://plan.md`.

`bind` binds launch arguments to artifacts before `launch`. `launch` fences
contain only shell commands and run once, after argument values are available.
In those commands, `{name}` for a declared output is an absolute path in a
private temporary artifact checkout, shell-quoted like an argument value; do
not put quotes around the token. The parent directory exists before commands
run. Hyphens and underscores in names
are equivalent. An output cannot share a declared argument's name under that
normalization; the definition fails to load if it does.

`cmds` runs after `launch` in the worktree, and again for each parallel child.
The checkout stays alive through both command groups. Only after both succeed
are produced regular files imported into the artifact store, only where `launch`
runs, not in parallel children. These paths have no persistence guarantee; later
stages must use artifact bindings, not saved output paths.
A missing required output fails bootstrap with an error naming it.
Use `outputs.report?: artifact://report.txt` for an optional output: its token
is `{report}`, without `?`, and it remains unregistered if no file is written.
Output declarations do not write files. Neither `cmds` nor `env` receives
argument or output-token substitution. The `env` script is sourced before
stages. For example:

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

Land accepts config bindings, `model`, `timeout`, repeatable `run` fences and
repeatable `clean` fences. Declared inputs must be referenced by commands.
Choose bare artifact paths for commands such as `git commit -F "{message}"`,
not `content(...)`. See `.gremlins/local.gremlin.md` for a complete worktree flow.
Landing runs explicitly via `gremlins land <id>`, not automatically after the
pipeline. Cleanup commands are separate from landing commands: they execute
during cleanup, including removal and cleanup after successful CLI landing.

## Reusable stages and substitution

Recipes always contain a stage tree and cannot contain bootstrap or land.
Artifact bindings belong on stages.

| Recipe header key | Meaning |
|---|---|
| `name`, `description`, `metadata.*` | As for pipelines, but description is optional |
| `required-prompt` | `true` requires a caller prompt |
| `options.<name>: <type>` | Required scalar option |
| `options.<name>: <type> = <default>` | Scalar option with a literal default |
| `options.<name>[]: <type>` | Required list of the declared type |

Recipes insert their stages directly, preserving stage names. Put `max-iterations`, `interval` and
`skip-if-exists` on an explicit sequence when they must govern the whole call.
A call-site skip guard requires exactly one expanded stage and replaces that stage's guard.
Call-site `model` and `task-models` are independent defaults: each applies to
an expanded top-level stage only if that stage does not already set that field.
An explicit stage `task-models` map takes precedence as a whole, not per entry.
Multi-stage calls directly under parallel stay together as one sequence child
named for the recipe. A single-stage call inserts that stage unchanged.
Call-site `options.*` supply recipe substitutions; `prompt-files[]` and the
prompt body supply the entries forwarded by `{{prompt}}`.

Recipe headers are literal: `{{…}}` is not substituted in them. Declare every
option, using `string`, `integer`, `number` or `boolean`. A declaration without a
default is required; lists cannot have defaults. Defaults are literal values of
the declared type. JSON string literals are decoded, including `""` for empty
text. Defaults must not contain `{{` or `{loop_iter`.

```text
options.artifact_ns: string = ""
options.limit: integer = 7
options.interval: number = 60
options.cmds[]: string
```

Call literals are read as the declared type, so `options.count: 5` is text for a
`string` and numeric for an `integer`. A whole-value placeholder forwards its
typed value; integers are accepted for `number`. Lists must use `[]`, and
scalars must not. Missing optional options receive their defaults.

`gremlins validate` reports invalid declarations at their line. Undeclared,
missing required and mistyped call options fail at the call's file and line,
naming the option and listing all declared options. An undeclared option
placeholder fails at its line. A declaration unused by recipe settings,
commands or prompt bodies fails at the declaration's line; forwarding it to
another recipe counts as a use.

`{{options.x}}` (with optional spaces inside the braces) substitutes only in
recipe-authored config, commands and inline bodies (including verbatim bodies).
Prompt files are never substituted; inserted values are never scanned again.
In pipelines `{{…}}` remains literal. Moving prompt-file text into a recipe body
makes its double-brace expressions active.

- A whole setting placeholder preserves the value's type; a list is an error.
- A whole list-item placeholder splices a list into that list.
- `prompt-files[]: {{prompt}}` preserves caller prompt entries and their tags.
  This is the only valid position for `{{prompt}}`.
- A command-list placeholder alone on a command-fence line emits commands with
  a failure check after each (`{ command\n} || exit $?`). Inside a subshell,
  exit leaves only that subshell. Empty lists are errors. Do not put a list
  placeholder in a heredoc: expansion does not parse shell.
- Elsewhere only scalars can be inserted as text. Lists in agent bodies are
  always errors. Pass separate commands as separate `options.cmds[]` entries,
  not a string joined with `&&`; newline joining or `set -e` is not equivalent.

Complete recipe `.gremlins/stages/review-with-focus.gremlin.md`:

````markdown
---
description: Reviews a change with the caller's focus and instructions.
options.focus: string
required-prompt: true
---

# @agent review

```config
prompt-files[]: {{prompt}}
```

Review the latest commit for {{options.focus}}. Explain any actionable findings.
````

Complete caller `.gremlins/review.gremlin.md`:

````markdown
---
description: Reviews the latest commit for correctness. Use to check a committed change.
---

# @bootstrap

```launch
git -C "$GREMLINS_PROJECT_ROOT" worktree add --detach "$GREMLIN_WORKDIR" HEAD
```

# @use review-with-focus

```config
options.focus: correctness and missing tests
```

Read the changed code and relevant tests before drawing conclusions.

# @land

```clean
git -C "$GREMLINS_PROJECT_ROOT" worktree remove --force "$GREMLIN_WORKDIR"
```
````

## Environment and models

| Runtime variable | Meaning |
|---|---|
| `GREMLINS_GREMLIN_ID` | Current run ID |
| `GREMLIN_WORKDIR` | Per-gremlin isolated worktree |
| `GREMLINS_PROJECT_ROOT` | Project root (parent of `.gremlins/`) |
| `GREMLINS_BIN` | Temporary directory containing captured scripts, available in bootstrap, stages, and land; removed when execution ends |
| `GREMLIN_FORK_WORKDIR` | Isolated worktree for a parallel fork child |
| `GREMLINS_SCRATCHPAD` | Temporary-file directory for agents' commands; cleared according to the `scratchpad` settings and deleted by `gremlins rm` |

`GREMLINS_SCRATCHPAD` is available only to agents (including chat and Task
workers) and commands they run. It names a harness-managed directory outside the
project for disposable files; it is not supplied to bootstrap, exec, fork/join,
or land commands. It is not a binding and must not carry files between stages:
use declared artifact bindings instead. File tools can access its absolute path;
Bash can expand `$GREMLINS_SCRATCHPAD`.

User and project `settings.yaml` accept `scratchpad.clear-after-chat-turn`
(default `false`) and `scratchpad.clear-after-pipeline-stage` (default `true`).
Chat keeps scratch files across turns for continuity; pipeline stages clear them
to prevent hidden stage dependencies. Project keys override user keys
independently. `gremlins rm` removes the run's scratchpad regardless of settings.

Use `export PATH="${GREMLINS_BIN}:${PATH}"` to invoke captured scripts by name.
Do not persist the temporary path. Use declared artifact bindings for file
exchange and the worktree for disposable installs.

Model references are `provider/model` (for example `openai/gpt-4o`), concrete
model URIs, or `profile/name` settings profiles, resolved at launch. Header
`model` supplies the default; stage `model` overrides a stage and its children.
`task-models.Scout` and `task-models.Implement` select Task worker kind defaults
(lowercase keys `scout` and `implement` are also accepted). Other nonempty keys
are exact, case-sensitive names selected by the Task tool's optional `model`
argument. An explicit name takes precedence over the kind default; unknown names
are errors. The argument is a configured name, not a model URI or profile.
Without it, Scout/Implement use the kind default or inherit the parent's model.
Kind names are reserved case-insensitively: `SCOUT`, `iMpLeMeNt`, and all spellings
of `Fork` are invalid keys. `Fork` always inherits its parent's model and rejects
an explicit `model` argument.

For example, settings can declare:

```yaml
default-task-models:
  opus: model://anthropic/claude-opus-5-5
  sonnet: profile/fast-review
```

With a `fast-review` profile defined in settings, a Task call with
`kind: "Implement"` and `model: "sonnet"` uses that named entry. Names also work in
stage and recipe-call `task-models` and model profiles' `task-models`; launch
resolves the values but preserves the names in the run snapshot.

Environment controls include
`GREMLINS_AGENT_MAX_TURNS` and `GREMLINS_STREAM_IDLE_TIMEOUT`.
