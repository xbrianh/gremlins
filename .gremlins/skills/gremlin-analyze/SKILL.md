---
name: gremlin-analyze
description: Analyze a gremlin run for token efficiency and per-turn throughput. Inspects state.json, log telemetry, and the pipeline definition to find where tokens are wasted, turns are excessive, and stages spend too long waiting. Produces an actionable report with concrete changes to the definition, prompts, or harness.
---

Analyze a gremlin run to identify inefficiencies in token consumption and per-turn throughput. The
operator supplies a gremlin ID (or runs `gremlins ls` first) and you produce a report with concrete
recommendations.

## Workflow

### 1. Gather data

- **State**: `gremlins info <id>` — get the state directory path and definition name.
- **Token usage**: Read `state.json` from the state directory, extract the `token_usage` object
  (`prompt_tokens`, `completion_tokens`, `cached_input_tokens`, `cache_creation_input_tokens`,
  `reasoning_tokens`).
- **Logs**: `gremlins log <id>` — scan for recorded per-turn telemetry, if enabled
  and retained. When available, a turn's telemetry is a JSON line:
  ```json
  {"stats":{"prompt_tokens":N,"completion_tokens":N,"cached_input_tokens":N,"cache_creation_input_tokens":N,"reasoning_tokens":N,"turn":K},"totals":{...cumulative...},"turn":K,"type":"turn_stats"}
  ```
  The `stats` object is the per-turn delta; `totals` is the cumulative total after that turn.
  The log may also contain `tool:` (tool invocations with args) and
  `result:` (tool results, truncated) lines, depending on what was recorded.
- **Focused logs**: Use `gremlins log RUN --corr 'r:RUN:s:inspect'` for a stage
  subtree or `--corr 'r:RUN:s:inspect.plan:x:ID'` for one exact invocation.
  Stage paths use dots and match dot-boundary descendants; invocation IDs match
  exactly. Unset fields are wildcards.
- **Aggregate usage from logs**: Search for all `"type":"turn_stats"` lines across stages and
  sum their per-turn `stats` deltas to cross-check against `state.json` totals.
  Note gaps rather than assuming these logs cover every turn.
- **Definition**: Read the `.gremlins/<name>.gremlin.md` Markdown definition file. Map it out: stage types, prompts
  (full text of referenced `.md` files), artifact wiring, bootstrap commands, land commands.

Telemetry and diagnostic lines are not guaranteed to be available. For a completed
run, analyze existing logs and `state.json`; missing lines are not proof that no
activity occurred. Raising verbosity cannot recover filtered history, and
`--corr` only selects already recorded history.

If more stream diagnostic log lines are wanted, offer these Bash commands for
future turns of a **live** run (`RUN` is its gremlin ID):

```sh
gremlins log-level --id RUN
gremlins log-level --id RUN debug
```

For a planned new run, offer `gremlins launch --log-level debug DEFINITION`, where
`DEFINITION` is a pipeline name, to capture debug lines from the start. These
controls accept exactly lowercase `off`, `error`, `warn`, `info`, `debug`.
On `gremlins log-level` only, omitting the positional level queries the selected
target; it does not reset it. The launch flag requires a level. The run threshold
affects future `LogLine` diagnostics, not lifecycle or streaming events themselves.
Do not raise daemon verbosity for per-run stream diagnostic lines. Do not
automatically change settings or relaunch as part of analysis. If the operator
requests a temporary change, query first and restore the previous level on the
same run afterward. For an inherited run level, restoring the effective value
saves an explicit override; it does not restore inheritance. Avoid overriding the
run level if inheritance must be preserved. If the run is no longer running,
report the rejection; do not fall back to a daemon change. Only a live run can
collect more lines for that run; a new launch does not fill gaps in a completed
run's history.

### 2. Analyze

Run through each dimension below. For each finding, record the wasted tokens or wall-clock time
(where estimable).

#### A. System prompt bloat

The system prompt is `agent_runner.rs`'s `system_prompt()` (the stage prompt,
or the harness default) plus any skill bodies loaded for the session.  No
landscape block is injected any more — check that the `Landscape` tool is
working correctly instead.

- `max_landscape_tool_tokens` config (unset by default): is the `Landscape`
  tool budget at or near the cap? Large trees hit the budget ceiling and
  return an error; suggest raising `max_landscape_tool_tokens` or adding a
  `.gitignore`-style `.gremlinsignore` if the repo has large irrelevant
  subtrees.
- Repository context block: the untrusted metadata injected by the harness (branch, remotes, recent
  commits, top-level listing). Large commit histories or directory listings in the context block
  consume tokens every turn. If the block is verbose, suggest trimming via `.gremlins/config`.
- Skill index size: long skill descriptions or many skills. If the index is large, suggest shorter
  descriptions or `disable-model-invocation: true` for skills the model rarely self-selects.
- Active skill bodies: loaded skills inject their full body into the system prompt. If a skill is
  loaded but not relevant to the current task, suggest the operator `/clear` and reload only what's
  needed.

#### B. Prompt efficiency (agent stages)

- **Prompt file size**: Read each `.md` file referenced by agent stage prompts. For each:
  - Count estimated tokens (roughly chars ÷ 3 for a lower-bound estimate).
  - Flag prompts over ~2 000 tokens: every turn pays this cost.
  - Does the prompt repeat information already in the system prompt (skills, repository
    context)? Suggest deduplication.
  - Does the prompt include a full file listing that the model could discover via `Landscape`?
  - Does the prompt instruct the model to use `Read` when `Landscape` would be more
    efficient? `Landscape` returns a structural outline in far fewer tokens. Suggest replacing
    "read the file" guidance with "use Landscape to explore" where appropriate.
- **Artifact inlining**: `content("artifact://...")` inlines entire file contents into the prompt.
  Check whether large artifacts are being inlined unnecessarily. Could they be referenced by path
  instead and read on demand?

#### C. Tool call patterns (from logs)

- Look at `tool:` and `result:` lines to reconstruct the call pattern.
- **Concurrent vs serial calls**: Check whether multiple `tool:` lines appear at the same
  timestamp without an intervening `result:` — these are concurrent (batched) calls. If most
  turns have single tool→result→tool→result chains, the model isn't batching.
- **Landscape vs Read**: If the log shows many `Read` calls on files that could have been explored
  with `Landscape` first, the model is spending tokens on full file contents. Suggest adjusting the
  prompt to surface `Landscape` as the primary discovery tool.
- **Done tool usage**: `Done` signals turn completion. If the log shows turns ending without
  `Done` (e.g. plain text responses), the model is wasting a turn boundary. Flag this.
- **Redundant reads**: If the same file is read across multiple consecutive turns, the model may
  not be retaining context. Suggest prompt guidance to help the model track its own findings across
  turns — for example, instructing it to note observations explicitly in its prose so they survive
  in the conversation history.

#### D. Cache efficiency

- **Cache hit ratio**: `cached_input_tokens / prompt_tokens`. Low ratios mean the provider cache
  is not being used effectively. Common causes:
  - The system prompt changes between turns (skills loaded mid-session, turn-boundary amendments).
  - `CHAT_SYSTEM_PROMPT` prefix is stable but dynamic content after it shifts — suggest keeping
    the prompt prefix stable and adding guidance to batch skill loads at session start.
  - Large conversation histories that exceed the provider's cache window.
- **Cache creation cost**: `cache_creation_input_tokens` reports how many tokens were written
  into the cache. If this is high relative to `cached_input_tokens`, the cache is being rebuilt
  frequently rather than reused. Check whether tool results are varying the prompt shape.
- **Reasoning token ratio**: `reasoning_tokens / completion_tokens`. For reasoning models, high
  reasoning ratios may indicate the model is overthinking simple tasks. Consider switching to a
  non-reasoning model for straightforward stages (e.g. exec wrappers, format conversions).

#### E. Pipeline structure

- **Stage count vs utility**: Does every stage pull its weight? Flag stages that:
  - Run `git add -A && git commit` but produce no diff (wasted exec).
  - Recompute data that an earlier stage already produced (missing `skip_if_exists`).
  - Pass large artifacts between stages when only a summary is needed.
- **Parallel opportunities**: Are there agent stages that are independent and could run in
  `parallel`? Example: multiple code reviews of the same diff. Parallel stages reduce wall-clock
  time but increase total token spend — note the trade-off.
- **Sequence loop efficiency**: For `sequence` stages with `max-iterations > 1`:
  - Does the loop converge early via `skip_if_exists` / convergence markers? If not, suggest
    adding a convergence check.
  - Does each iteration re-read or re-compute context that hasn't changed? Suggest caching
    stable context before the loop.
- **Exec stage overhead**: Exec stages that invoke `gremlins-drag`, `cargo check`, or other
  build tools may dominate wall-clock time. Check whether they could run in parallel with
  other stages or whether results could be cached across iterations.

#### F. Conversation growth

Gremlins no longer compacts conversation history in-loop; a run grows until it
hits the hard `max-prompt-bytes` ceiling, at which point the stage fails with a
prompt-too-large error. If a stage's transcript is approaching the ceiling:
- Suggest breaking a long agent run into multiple shorter stages.
- Suggest trimming tool output (`max-tool-output-bytes`) so each turn adds less.
- The model may also be losing context and re-asking for files it already read.

### 3. Produce the report

Output a markdown report with sections:

```
## Gremlin Analysis: <definition> (<id>)

### Token Summary
| Metric | Value |
|---|---|
| Total prompt tokens | ... |
| Total completion tokens | ... |
| Cached tokens | ... (X% hit rate) |
| Cache creation tokens | ... |
| Reasoning tokens | ... (Y% of completion) |
| Total turns | ... |
| Wall-clock time | ... |

### Top Recommendations (by token savings)

1. **<Title>** — ~N tokens saved per run
   - Current: ...
   - Change: ...
   - How to implement: ...

2. ...

### Detailed Analysis

#### System Prompt
...

#### Prompt Efficiency
...

#### Tool Call Patterns
...

#### Cache Efficiency
...

#### Pipeline Structure
...

### Summary of Changes

| Change | Est. Token Savings | File(s) to edit |
|---|---|---|
| ... | ... | ... |
```

### Bounds

- **Only analyze one gremlin at a time.** The operator specifies the ID.
- **Prioritize by impact.** Sort recommendations by estimated token savings.
- **Be concrete.** Every recommendation must name the specific file, line, or stanza to change.
- **Don't propose rewrites without evidence.** Show the numbers before making claims.
- **The definition file is read-only for analysis — don't edit it unless the operator asks.**
- If the operator says "fix it" or "apply", edit the definition file and referenced prompts.