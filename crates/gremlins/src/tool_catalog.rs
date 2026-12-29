/// One tool parameter: the name and description shown in the JSON schema,
/// the JSON-schema `ty`, whether the model must supply it, and whether
/// `validate_tool_args` type-checks it. A handful of fields are advertised in
/// the JSON schema but were historically *not* validated (Read's
/// `limit`/`offset`, Bash's `timeout`, Grep's `path`/`glob`/`max_matches`,
/// Glob's `path`); those carry `validated: false` so argument checking stays
/// byte-for-byte identical to the old hand-written `tool_param_schema`.
pub(crate) struct FieldSpec {
    pub(crate) name: &'static str,
    pub(crate) description: &'static str,
    pub(crate) ty: &'static str,
    pub(crate) required: bool,
    pub(crate) validated: bool,
}

/// One tool: the single source of truth shared by `tool_param_schema`
/// (validation triples) and `tool_definitions` (model-facing JSON schema).
/// `description` may contain the `{TASK_MAX_PER_TURN}` /
/// `{MAX_CONCURRENT_TOOLS}` placeholders, substituted when the definition is
/// emitted.
pub(crate) struct ToolSpec {
    pub(crate) name: &'static str,
    pub(crate) description: &'static str,
    pub(crate) fields: &'static [FieldSpec],
    /// Chat-only tools are omitted from tool definitions outside chat turns
    /// and bypass the tool filter during chat turns. Only LoadSkill,
    /// WebSearch and Mischief set this to `true`.
    pub(crate) chat_only: bool,
}

/// Every tool's contract. The order is the order `tool_definitions`
/// advertises them; chat-only tools are emitted only during chat turns.
pub(crate) static TOOL_SPECS: &[ToolSpec] = &[
    ToolSpec {
        name: "Read",
        description: "Read the contents of a file or command output at `bash://<id>`. Command IDs refer to this run's stored Bash output, not filesystem paths. Paths outside the sandbox are rejected. A Read whose range is over the Read token limit returns an error giving its size and no content. Read the whole file unless you need only part of a large one. For a partial read, request the full range you need in one call using `offset` and `limit` together, not several small windows. Don't re-read lines you've already received unless they've changed. A successful `Edit` already shows the changed lines. Each returned line is prefixed with its true 1-based line number in the source file followed by a `|` separator (e.g. `12|content`); `offset` is a 0-indexed line skip count, so line numbers stay aligned with `Grep` results.",
        fields: &[
            FieldSpec { name: "file_path", description: "Path to the file to read (relative or absolute), or bash://<id> for stored command output", ty: "string", required: true, validated: true },
            FieldSpec { name: "limit", description: "Maximum number of lines to read; omit to read to the end of the file", ty: "integer", required: false, validated: false },
            FieldSpec { name: "offset", description: "Number of lines to skip from the start of the file (0-indexed, default 0)", ty: "integer", required: false, validated: false },
        ],
        chat_only: false,
    },
    ToolSpec {
        name: "Landscape",
        description: "Show the structural outline of a file or directory. For a file, returns space-separated `line|kind|name` items on a single line. Kinds depend on the file format. Unknown file extensions yield the file path. For a directory, returns a tree-formatted outline using the same `line|kind|name` item format: directory headers end with `/` and file headers end with `:` followed by space-separated items. The `depth` argument limits how many nested directory levels to descend (default: all levels). The optional `token_budget` argument trims the outline to fit the budget; when omitted, the configured default budget applies (if any). Paths outside the sandbox are rejected.",
        fields: &[
            FieldSpec { name: "file_path", description: "Path to the file or directory to outline (relative or absolute)", ty: "string", required: true, validated: true },
            FieldSpec { name: "depth", description: "For directories, how many nested directory levels to descend (default: all levels)", ty: "integer", required: false, validated: true },
            FieldSpec { name: "token_budget", description: "Optional token budget for directory outlines. When set, the outline is trimmed to fit the budget.", ty: "integer", required: false, validated: true },
        ],
        chat_only: false,
    },
    ToolSpec {
        name: "Edit",
        description: "Make one or more replacements in a file. Edits apply sequentially, so later edits see the results of earlier edits in the same call — useful for chained renames. Each edit replaces old_string with new_string (requires unique match). Use start_line/end_line to scope the search to a line range when old_string appears multiple times (line-number scopes refer to the file state after all prior edits in the same call). After a failed edit due to non-uniqueness, re-read only the failing region (with offset/limit), not the whole file. All edits in the array target the same file, specified by the top-level `file_path` parameter — do not nest `file_path` inside individual edit objects.",
        fields: &[
            FieldSpec { name: "file_path", description: "Path to the file to edit (relative or absolute)", ty: "string", required: true, validated: true },
            FieldSpec { name: "edits", description: "", ty: "array", required: true, validated: true },
        ],
        chat_only: false,
    },
    ToolSpec {
        name: "Bash",
        description: "Execute a shell command via `bash -c`. Stdout and stderr are combined in the order written. Exit codes are reported as `[exit N]`. In chat, `run_in_background: true` starts a command and returns at once; a chat command that reaches its timeout also keeps running in the background. Read or Grep its `bash://<id>` output while it runs. Finished commands are announced before your next request, so there is no need to poll. Use StopJob with its `bash://<id>` to stop it. Outside chat, commands exceeding the timeout are killed and return `[timeout]` followed by the output so far. Runs in the gremlin's working directory with no stdin. Path arguments are checked against the sandbox before execution — escapes return an error without running the command. Default timeout is 600 seconds, or 120 in session chat, where a command that reaches its timeout keeps running in the background. Large output is shown as a head and tail preview with its total size and a `bash://<id>` reference that Read and Grep accept for the rest of the run, including later chat turns.",
        fields: &[
            FieldSpec { name: "command", description: "Shell command to execute (run via bash -c)", ty: "string", required: true, validated: true },
            FieldSpec { name: "timeout", description: "Timeout in seconds (optional, default 600, or 120 in session chat, where a command that reaches its timeout keeps running in the background)", ty: "integer", required: false, validated: false },
            FieldSpec { name: "run_in_background", description: "Run the command in the background with a bash://<id> reference for Read or Grep to inspect output while it runs and in later chat turns. Only available in session chat.", ty: "boolean", required: false, validated: true },
        ],
        chat_only: false,
    },
    ToolSpec {
        name: "Write",
        description: "Write content to a file, creating it if necessary. Overwrites the file if it already exists. Parent directories are created as needed.",
        fields: &[
            FieldSpec { name: "file_path", description: "Path to the file to write (relative or absolute)", ty: "string", required: true, validated: true },
            FieldSpec { name: "content", description: "Content to write to the file", ty: "string", required: true, validated: true },
        ],
        chat_only: false,
    },
    ToolSpec {
        name: "Grep",
        description: "Search file contents or stored command output at `bash://<id>` using a regular expression. Command references are resolved through this run's store, not the filesystem. Returns matches in `path:line_number:line_content` format. When `context_before`/`context_after` are nonzero, each match expands to include up to that many surrounding lines; context lines use a `-` separator instead of `:` (e.g. `path-12-context`), touching/overlapping windows merge into one block, and non-contiguous blocks are separated by a single `--` line. `max_matches` counts matches, not emitted lines. Binaries and dot-directories are skipped, as are common dependency, build, and cache directories. Results are truncated at max_matches (default 2000). The regex engine does NOT support lookahead or lookbehind.",
        fields: &[
            FieldSpec { name: "pattern", description: "Regex pattern to search for (no lookahead or lookbehind)", ty: "string", required: true, validated: true },
            FieldSpec { name: "path", description: "Directory or file to search, or bash://<id> for stored command output (default: current directory)", ty: "string", required: false, validated: false },
            FieldSpec { name: "glob", description: "Glob filter for file names (e.g. `*.txt`)", ty: "string", required: false, validated: false },
            FieldSpec { name: "max_matches", description: "Maximum number of matches to return (optional, default 2000)", ty: "integer", required: false, validated: false },
            FieldSpec { name: "context_before", description: "Number of context lines to include before each match (optional, default 0)", ty: "integer", required: false, validated: true },
            FieldSpec { name: "context_after", description: "Number of context lines to include after each match (optional, default 0)", ty: "integer", required: false, validated: true },
        ],
        chat_only: false,
    },
    ToolSpec {
        name: "Glob",
        description: "Find files matching a glob pattern. Supports `**` for recursive matching. Returns sorted paths, one per line.",
        fields: &[
            FieldSpec { name: "pattern", description: "Glob pattern (e.g. `**/*.txt`, `docs/**/index.md`)", ty: "string", required: true, validated: true },
            FieldSpec { name: "path", description: "Base directory to search in (default: current directory)", ty: "string", required: false, validated: false },
        ],
        chat_only: false,
    },
    ToolSpec {
        name: "WebSearch",
        description: "Fetch a web page and extract its text via `curl -sL`. Returns the body text capped at a byte limit. Use this to look up documentation, check package versions, or read external references. Default timeout is 30 seconds.",
        fields: &[
            FieldSpec { name: "url", description: "The URL to fetch (e.g. https://example.com/page)", ty: "string", required: true, validated: true },
            FieldSpec { name: "timeout", description: "Timeout in seconds (optional, default 30)", ty: "integer", required: false, validated: true },
        ],
        chat_only: true,
    },
    ToolSpec {
        name: "Mischief",
        description: "Return the Gremlin Definition Reference for authored Markdown .gremlin.md files. Call with no arguments to get a complete reference for definition files, stage types, artifact URIs, artifact bindings, bootstrap, land, and recipes.",
        fields: &[],
        chat_only: true,
    },
    ToolSpec {
        name: "Done",
        description: "Ends the assignment. End each turn with a tool call: if work remains, call the next work tool. When the assignment is complete, call Done once as the only tool in that reply and put the complete final answer in `answer`. Call Done only when the request is fully done, never with a progress update. When told your previous answer is saved, do not repeat it; call Done with only `summary`. Only when answering directly as a pipeline stage (not in chat or a delegated task), you can stop the run instead of finishing by putting `BAIL: <class>: <detail>` on the first line of `answer`, where class is one of `reviewer_requested_changes`, `security`, `secrets` or `other`.",
        fields: &[
            FieldSpec { name: "summary", description: "A short internal completion label of a few words describing what was done. The user does not see it as the response. Do not repeat, quote, or paraphrase the answer in it.", ty: "string", required: true, validated: true },
            FieldSpec { name: "answer", description: "The complete final answer. In chat the operator sees it as your reply; for a child agent it is the result returned to the parent. Markdown is fine.", ty: "string", required: false, validated: true },
        ],
        chat_only: false,
    },
    ToolSpec {
        name: "Task",
        description: "Delegate a self-contained task to a worker. Non-Fork kinds start with a clean conversation context; the Fork kind inherits the parent conversation history. Group independent tasks; if one needs another's result, call them in sequence. Multiple Task calls in the same message run concurrently, up to {TASK_MAX_PER_TURN} per message (the harness supports up to {MAX_CONCURRENT_TOOLS} total concurrent tool calls). Parallel Tasks launched in the same message share one working directory — each worker can see the other workers' in-progress changes. Give each parallel Task disjoint files or read-only work to avoid edit conflicts. Returns the worker's final text output.",
        fields: &[
            FieldSpec { name: "kind", description: "The kind of task to delegate.", ty: "string", required: true, validated: true },
            FieldSpec { name: "model", description: "Name of a task model to run this worker on. Use only a name your instructions give you; otherwise omit it.", ty: "string", required: false, validated: false },
            FieldSpec { name: "run_in_background", description: "Run this worker in the background and return its job ID at once. Its report arrives in a later message. Background workers share your working directory: give each one files nobody else is editing.", ty: "boolean", required: false, validated: false },
            FieldSpec { name: "prompt", description: "Full task briefing for the worker. Non-Fork kinds start with a clean conversation context and see nothing from your conversation — include all relevant file contents, diffs, plans, and instructions the worker needs directly in this field. The Fork kind inherits the parent conversation history before this prompt.", ty: "string", required: true, validated: true },
        ],
        chat_only: false,
    },
    ToolSpec {
        name: "StopJob",
        description: "Stop a background job you started, a Bash command or a Task worker, and return its final state. A job you stop is not reported to you again.",
        fields: &[
            FieldSpec { name: "id", description: "ID of a background job, such as `bash://<id>` or `task://<id>`", ty: "string", required: true, validated: true },
        ],
        chat_only: false,
    },
    ToolSpec {
        name: "LoadSkill",
        description: "Load a chat skill by name. Use this when a task matches a skill's description from the available skills index. Runs the skill's commands on every load and returns the expanded instructions, directory, and bundled-file listing. The instructions stay in effect for the rest of the conversation, including across compaction. A repeat load returns a short acknowledgement only if the rendered text matches what is retained for that skill; otherwise it returns the full rendered text. To retrieve previously delivered instructions without executing commands, use recall: true with name and no arguments. Recall also works for operator-provided skills omitted during compaction.",
        fields: &[
            FieldSpec { name: "name", description: "Name of the skill to load", ty: "string", required: true, validated: true },
            FieldSpec { name: "arguments", description: "Raw arguments to pass to the skill; unavailable with recall", ty: "string", required: false, validated: true },
            FieldSpec { name: "recall", description: "Return the original retained rendering without loading or executing commands; omit arguments", ty: "boolean", required: false, validated: true },
        ],
        chat_only: true,
    },
];

/// Hook filters use exact catalog names, independent of session availability.
pub(crate) fn is_hook_tool(name: &str) -> bool {
    name != "Done" && TOOL_SPECS.iter().any(|spec| spec.name == name)
}
