use std::path::Path;

// ---------------------------------------------------------------------------
// System prompts
// ---------------------------------------------------------------------------

const COMPLETION_GUIDANCE: &str = "End each turn with a tool call. If work remains, call the next work tool. When the assignment is complete, give the answer as ordinary assistant text and immediately call `Done` once as the sole tool in that turn. `Done` ends your assignment: before calling it, check what you were asked to do against what you have actually done. If any part remains, keep working; do not use Done to report progress or describe what you intend to do next. Tool arguments, including Done.summary, are not the answer. When explicitly told your previous answer is saved, do not repeat it; confirm completion with Done alone. Done.summary is a short internal completion label of a few words describing what was done; do not repeat, quote, or paraphrase the final message in it.";

const CHILD_COMPLETION_GUIDANCE: &str = "Your audience is the parent agent, not the end user. Return the complete result the parent needs as ordinary assistant text before calling Done. Example: Assistant text: \"The timeout is 30 seconds, set in `config.rs:42`.\" Then call Done(summary=\"Configuration inspected\"). Do not put the result only in Done.summary.";

const TOOL_CALL_GUIDANCE: &str = "Make every tool call that doesn't need another call's result in the same turn. For example, read all the files you already know you need, and run independent searches together. Leave a call for a later turn only when it needs an earlier result. Calls in one turn run at the same time. Never put two calls that change the same file in one turn, or a call that depends on another call's effect. Put several edits to one file in a single `Edit` call.";

const SCRATCHPAD_GUIDANCE: &str = "Put temporary files in $GREMLINS_SCRATCHPAD, not in the project. Do not use it to pass anything to another stage.";

/// System prompt injected into every agent stage. Carries the tool roster,
/// directory layout, and pragmatic guidance (e.g. delegation policy).
/// Model-specific guidance will need to live here in the future; for now,
/// some opinionated bits are included as a temporary compromise.
pub(crate) fn agent_system_prompt(work_root: &Path) -> String {
    format!(
        "\
<important>\n\
Think and write in a terse, to-the-point style. Make brief statements that get to the point. Do this for reasoning and writing \
</important>\n\
Landscape outlines a directory or file (definitions with line numbers) without reading it, \
which helps find where things are before reading.\n\
<tools>\n\
Landscape (structural outline), Read (read files), Write (create files), Edit (targeted \
replacements), Grep (regex search), Glob (find files \
by pattern), Bash (shell commands), Task, Done\n\
Edit is for code changes (not Bash scripts/sed). Read/Grep/Glob are for file inspection (not shell sed/grep/tail).\n\
</tools>\n\
{TOOL_CALL_GUIDANCE}\n\
{COMPLETION_GUIDANCE}\n\
{SCRATCHPAD_GUIDANCE}\n\
<directories>\n\
Work root:     {work}\n\
</directories>\n\
",
        work = work_root.display(),
    )
}

/// System prompt injected into every nested (Task) agent invocation. Omits any
/// delegation guidance — the tool roster is all a child needs.
pub(crate) fn task_system_prompt(work_root: &Path) -> String {
    format!(
        "\
<important>\n\
Think and write in a terse, to-the-point style. Make brief statements that get to the point. Do this for reasoning and writing \
</important>\n\
Landscape outlines a directory or file (definitions with line numbers) without reading it, \
which helps find where things are before reading.\n\
<tools>\n\
Landscape (structural outline), Read (read files), Write (create files), Edit (targeted \
replacements), Grep (regex search), Glob (find files \
by pattern), Bash (shell commands), Task, Done\n\
Edit is for code changes (not Bash scripts/sed). Read/Grep/Glob are for file inspection (not shell sed/grep/tail).\n\
</tools>\n\
{TOOL_CALL_GUIDANCE}\n\
{COMPLETION_GUIDANCE}\n\
{CHILD_COMPLETION_GUIDANCE}\n\
{SCRATCHPAD_GUIDANCE}\n\
<directories>\n\
Work root:     {work}\n\
</directories>\
",
        work = work_root.display(),
    )
}

/// System prompt injected into a forked (Fork) agent invocation. The fork
/// inherits the parent's full conversation history, so this preamble is
/// minimal: it lists only the non-Task tools and tells the child not to fork
/// again.
pub(crate) fn fork_system_prompt(work_root: &Path) -> String {
    format!(
        "\
<tools>\n\
Landscape (structural outline), Read (read files), Write (create files), Edit (targeted \
replacements), Grep (regex search), Glob (find files \
by pattern), Bash (shell commands), Done\n\
</tools>\n\
{TOOL_CALL_GUIDANCE}\n\
{COMPLETION_GUIDANCE}\n\
{CHILD_COMPLETION_GUIDANCE}\n\
{SCRATCHPAD_GUIDANCE}\n\
Landscape outlines a directory or file (definitions with line numbers) without reading it, \
which helps find where things are before reading.\n\
This is a forked child agent with the parent's full context. Do not call \
Task.\n\
<directories>\n\
Work root:     {work}\n\
</directories>\
",
        work = work_root.display(),
    )
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[test]
    fn test_fork_system_prompt_lists_no_task_and_forbids_forking() {
        let prompt = fork_system_prompt(Path::new("/work"));
        assert!(
            prompt.contains("Done"),
            "fork prompt must include Done in tool roster; got: {prompt}"
        );
        assert!(
            !prompt.contains("Task,"),
            "fork prompt must not list Task; got: {prompt}"
        );
        assert!(
            prompt.contains("Do not call Task.\n"),
            "fork prompt must forbid further task calls; got: {prompt}"
        );
        assert!(
            !prompt.contains("kind=") && !prompt.contains("Fork\""),
            "fork prompt must not name a specific Task kind; got: {prompt}"
        );
        assert!(prompt.contains("/work"));
    }

    #[test]
    fn test_all_prompts_share_completion_guidance() {
        let agent = agent_system_prompt(Path::new("/work"));
        let task = task_system_prompt(Path::new("/work"));
        let fork = fork_system_prompt(Path::new("/work"));
        for (name, prompt) in [("agent", &agent), ("task", &task), ("fork", &fork)] {
            assert!(
                prompt.contains(COMPLETION_GUIDANCE),
                "{name} prompt must include the completion protocol"
            );
            assert!(
                prompt.contains(TOOL_CALL_GUIDANCE),
                "{name} prompt must include the tool call guidance"
            );
        }
        assert!(!agent.contains(CHILD_COMPLETION_GUIDANCE));
        for prompt in [&task, &fork] {
            assert!(prompt.contains(CHILD_COMPLETION_GUIDANCE));
            assert!(prompt.contains("Your audience is the parent agent, not the end user."));
        }
    }
}
