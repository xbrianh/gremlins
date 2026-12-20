use std::fmt::Write;

use super::StaticDefinition;
use crate::stage_spec::node::StageSpec;

impl StaticDefinition {
    /// Render the built stage tree in declaration order, with `land` last.
    pub fn stage_tree(&self) -> String {
        let mut tree = String::new();
        for stage in self.stages.iter().chain(self.land.iter()) {
            write_stage(&mut tree, stage, 0);
        }
        tree
    }
}

fn write_stage(tree: &mut String, stage: &StageSpec, depth: usize) {
    write!(
        tree,
        "{}{} ({kind}",
        "  ".repeat(depth),
        stage.name(),
        kind = stage.stage_type()
    )
    .expect("writing to a string cannot fail");
    if let StageSpec::Sequence { max_iterations, .. } = stage {
        if *max_iterations > 1 {
            write!(tree, ", up to {max_iterations} iterations")
                .expect("writing to a string cannot fail");
        }
    }
    tree.push_str(")\n");
    if let StageSpec::Agent { stage, .. } = stage {
        if let Some(crate::config::StageHooks::Definition(hooks)) = &stage.tool_hooks {
            for hook in &hooks.pre_tool_use {
                let selector = hook
                    .tool
                    .as_deref()
                    .map(|tool| format!(" {tool}"))
                    .unwrap_or_default();
                writeln!(
                    tree,
                    "{}pre-tool-use{selector}: {}",
                    "  ".repeat(depth + 1),
                    hook.command
                )
                .expect("writing to a string cannot fail");
            }
        }
    }
    for child in stage.body() {
        write_stage(tree, child, depth + 1);
    }
}

#[cfg(test)]
mod tests {
    use crate::definition::r#static::StaticDefinition;

    #[test]
    fn validation_tree_shows_loops_parallel_children_and_land() {
        let definition = StaticDefinition::from_expanded_bytes(
            br#"{
                "name": "demo", "default_model": "openai/true",
                "stages": [
                    {"type":"agent", "name":"plan", "prompt":["Plan."],
                     "hooks":{"pre-tool-use":[{"tool":"Bash", "command":"true"}, {"command":"echo check"}]}},
                    {"type":"sequence", "name":"implement", "max-iterations":11,
                     "body":[{"type":"agent", "name":"attempt", "prompt":["Implement."]}]},
                    {"type":"parallel", "name":"reviews", "body":[
                        {"type":"agent", "name":"review-one", "prompt":["Review."]},
                        {"type":"agent", "name":"review-two", "prompt":["Review."]}
                    ]}
                ],
                "land":{"land_cmds":["true"]}
            }"#,
            None,
            None,
        )
        .unwrap();
        assert_eq!(
            definition.stage_tree(),
            concat!(
                "plan (agent)\n",
                "  pre-tool-use Bash: true\n",
                "  pre-tool-use: echo check\n",
                "implement (sequence, up to 11 iterations)\n",
                "  attempt (agent)\n",
                "reviews (parallel)\n",
                "  review-one (agent)\n",
                "  review-two (agent)\n",
                "land (exec)\n",
            )
        );
    }
}
