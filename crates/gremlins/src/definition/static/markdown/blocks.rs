use std::collections::{HashMap, HashSet};
use std::path::Path;

use super::settings::error;
use crate::schemas::error::SchemaError;

const KINDS: &[&str] = &[
    "agent",
    "exec",
    "sequence",
    "parallel",
    "use",
    "bootstrap",
    "land",
];
pub(super) const PAYLOADS: &[&str] = &[
    "config", "run", "prompt", "launch", "cmds", "env", "clean", "fork", "join",
];

#[derive(Debug, Clone)]
pub(super) enum Content {
    Text {
        line: usize,
        text: String,
    },
    Fence {
        line: usize,
        label: String,
        text: String,
        raw: String,
    },
}

impl Content {
    pub(super) fn line(&self) -> usize {
        match self {
            Self::Text { line, .. } | Self::Fence { line, .. } => *line,
        }
    }

    pub(super) fn blank(&self) -> bool {
        matches!(self, Self::Text { text, .. } if text.trim().is_empty())
    }
}

#[derive(Debug, Clone)]
pub(super) struct Block {
    pub kind: String,
    pub name: String,
    pub line: usize,
    pub level: usize,
    pub content: Vec<Content>,
    pub children: Vec<Block>,
    pub(super) explicit_name: bool,
}

#[derive(Debug)]
pub(super) struct Document {
    pub preamble: Vec<Content>,
    pub blocks: Vec<Block>,
}

pub(super) fn parse(text: &str, start_line: usize, path: &Path) -> Result<Document, SchemaError> {
    let normalized = text.replace("\r\n", "\n");
    let lines: Vec<_> = normalized.split_terminator('\n').collect();
    let names = marker_names(&lines, start_line, path)?;
    let mut document = Document {
        preamble: Vec::new(),
        blocks: Vec::new(),
    };
    let mut stack: Vec<Block> = Vec::new();
    let mut index = 0;
    while index < lines.len() {
        let line = start_line + index;
        let source = lines[index];
        let stage = stage_path(&stack, &names);
        if let Some((character, length, label, indent)) = fence_start(source) {
            if indent != 0 && PAYLOADS.contains(&label.as_str()) {
                return Err(error(
                    path,
                    line,
                    &stage,
                    "payload fences must be unindented",
                ));
            }
            let mut end = index + 1;
            while end < lines.len() && !fence_end(lines[end], character, length) {
                end += 1;
            }
            if end == lines.len() {
                return Err(error(path, line, &stage, "unclosed fence"));
            }
            if PAYLOADS.contains(&label.as_str()) && lines[end].starts_with(char::is_whitespace) {
                return Err(error(
                    path,
                    start_line + end,
                    &stage,
                    "payload fences must be unindented",
                ));
            }
            if label == "config" && stack.last().is_some_and(|block| !block.children.is_empty()) {
                return Err(error(
                    path,
                    line,
                    &stage,
                    "a config fence must be first in its block",
                ));
            }
            let node = Content::Fence {
                line,
                label,
                text: lines[index + 1..end].join("\n"),
                raw: lines[index..=end].join("\n"),
            };
            let kind = stack
                .last()
                .map(|block| block.kind.clone())
                .unwrap_or_default();
            let content = current_content(&mut document, &mut stack);
            validate_fence(&node, content, path, &stage, &kind)?;
            content.push(node);
            index = end + 1;
            continue;
        }
        if let Some((level, kind, name)) = marker(source, path, line, &stage)? {
            while stack.last().is_some_and(|block| block.level >= level) {
                close_block(&mut document.blocks, &mut stack);
            }
            let parent_path = stage_path(&stack, &names);
            if level > 4 {
                return Err(error(
                    path,
                    line,
                    &parent_path,
                    "stages cannot be deeper than level 4",
                ));
            }
            if level != stack.len() + 1 {
                return Err(error(
                    path,
                    line,
                    &parent_path,
                    "stage headings cannot skip levels",
                ));
            }
            if let Some(parent) = stack.last() {
                if !matches!(parent.kind.as_str(), "sequence" | "parallel") {
                    return Err(error(
                        path,
                        line,
                        &parent_path,
                        "only sequence and parallel blocks can have children",
                    ));
                }
            }
            if matches!(kind.as_str(), "bootstrap" | "land") && (level != 1 || name.is_some()) {
                return Err(error(
                    path,
                    line,
                    &parent_path,
                    "bootstrap and land must be unnamed level 1 blocks",
                ));
            }
            let explicit_name = name.is_some();
            stack.push(Block {
                name: name.unwrap_or_else(|| kind.clone()),
                kind,
                line,
                level,
                content: Vec::new(),
                children: Vec::new(),
                explicit_name,
            });
        } else {
            current_content(&mut document, &mut stack).push(Content::Text {
                line,
                text: source.to_owned(),
            });
        }
        index += 1;
    }
    while !stack.is_empty() {
        close_block(&mut document.blocks, &mut stack);
    }
    Ok(document)
}

pub(super) struct SiblingNames {
    reserved: HashSet<String>,
    taken: HashSet<String>,
}

impl SiblingNames {
    pub(super) fn new(reserved: impl Iterator<Item = String>) -> Self {
        Self {
            reserved: reserved.collect(),
            taken: HashSet::new(),
        }
    }

    pub(super) fn allocate(&mut self, base: &str) -> String {
        let mut name = base.to_owned();
        let mut suffix = 2;
        while self.taken.contains(&name) || (name != base && self.reserved.contains(&name)) {
            name = format!("{base}-{suffix}");
            suffix += 1;
        }
        self.taken.insert(name.clone());
        name
    }
}

fn marker_names(
    lines: &[&str],
    start_line: usize,
    path: &Path,
) -> Result<HashMap<usize, String>, SchemaError> {
    let mut blocks = Vec::new();
    let mut stack: Vec<Block> = Vec::new();
    let mut fence = None;
    let mut names = HashMap::new();
    for (index, source) in lines.iter().enumerate() {
        if let Some((character, length)) = fence {
            if fence_end(source, character, length) {
                fence = None;
            }
            continue;
        }
        if let Some((character, length, _, _)) = fence_start(source) {
            fence = Some((character, length));
            continue;
        }
        let line = start_line + index;
        let Ok(Some((level, kind, name))) = marker(source, path, line, "") else {
            continue;
        };
        while stack.last().is_some_and(|block| block.level >= level) {
            close_block(&mut blocks, &mut stack);
        }
        let explicit_name = name.is_some();
        let name = name.unwrap_or_else(|| kind.clone());
        stack.push(Block {
            name,
            kind,
            line,
            level,
            content: Vec::new(),
            children: Vec::new(),
            explicit_name,
        });
    }
    while !stack.is_empty() {
        close_block(&mut blocks, &mut stack);
    }
    validate_names(&blocks, path, "")?;
    diagnostic_names(&blocks, &mut names);
    Ok(names)
}

fn current_content<'a>(document: &'a mut Document, stack: &'a mut [Block]) -> &'a mut Vec<Content> {
    match stack.last_mut() {
        Some(block) => &mut block.content,
        None => &mut document.preamble,
    }
}

fn close_block(blocks: &mut Vec<Block>, stack: &mut Vec<Block>) {
    let block = stack.pop().expect("a block is open");
    match stack.last_mut() {
        Some(parent) => parent.children.push(block),
        None => blocks.push(block),
    }
}

fn diagnostic_names(blocks: &[Block], names: &mut HashMap<usize, String>) {
    let mut siblings = SiblingNames::new(
        blocks
            .iter()
            .filter(|block| block.kind != "use" && block.explicit_name)
            .map(|block| block.name.clone()),
    );
    for block in blocks {
        let name = if block.kind == "use" {
            block.name.clone()
        } else {
            siblings.allocate(&block.name)
        };
        names.insert(block.line, name);
        diagnostic_names(&block.children, names);
    }
}

fn stage_path(stack: &[Block], names: &HashMap<usize, String>) -> String {
    stack
        .iter()
        .map(|block| names[&block.line].as_str())
        .collect::<Vec<_>>()
        .join(".")
}

fn fence_start(line: &str) -> Option<(char, usize, String, usize)> {
    let trimmed = line.trim_start();
    let indent = line.len() - trimmed.len();
    let character = trimmed.chars().next()?;
    if character != '`' && character != '~' {
        return None;
    }
    let length = trimmed.chars().take_while(|c| *c == character).count();
    if length < 3 {
        return None;
    }
    let label = trimmed[length..].trim().to_owned();
    if character == '`' && label.contains('`') {
        return None;
    }
    if indent > 3 && !PAYLOADS.contains(&label.as_str()) {
        return None;
    }
    Some((character, length, label, indent))
}

fn fence_end(line: &str, character: char, length: usize) -> bool {
    let trimmed = line.trim_start();
    if line.len() - trimmed.len() > 3 {
        return false;
    }
    let count = trimmed.chars().take_while(|c| *c == character).count();
    count >= length && trimmed[count..].trim().is_empty()
}

fn marker(
    line: &str,
    path: &Path,
    number: usize,
    stage: &str,
) -> Result<Option<(usize, String, Option<String>)>, SchemaError> {
    let trimmed = line.trim_start();
    let level = trimmed.chars().take_while(|c| *c == '#').count();
    if level == 0 {
        return Ok(None);
    }
    let rest = &trimmed[level..];
    let text = rest.trim();
    let words: Vec<_> = text.split_whitespace().collect();
    let token = words.first().copied().unwrap_or_default();
    let kind = token.trim_start_matches('@').trim_end_matches(':');
    let lost_at = KINDS.contains(&kind)
        && !token.starts_with('@')
        && (words.len() <= 2 || token.ends_with(':'));
    if !text.starts_with('@') && !lost_at {
        return Ok(None);
    }
    let exact = line == trimmed
        && rest.starts_with(' ')
        && token.starts_with('@')
        && KINDS.contains(&kind)
        && token == format!("@{kind}")
        && words.len() <= 2
        && words
            .get(1)
            .is_none_or(|name| !name.contains('.') && !name.is_empty());
    if !exact {
        let closest = KINDS
            .iter()
            .min_by_key(|candidate| distance(kind, candidate))
            .unwrap();
        return Err(error(
            path,
            number,
            stage,
            &format!("invalid stage heading; did you mean '@{closest}'?"),
        ));
    }
    if kind == "use" && words.len() != 2 {
        return Err(error(
            path,
            number,
            stage,
            "@use requires a recipe name in its heading",
        ));
    }
    Ok(Some((
        level,
        kind.to_owned(),
        words.get(1).map(|name| (*name).to_owned()),
    )))
}

fn distance(left: &str, right: &str) -> usize {
    let mut row: Vec<usize> = (0..=right.len()).collect();
    for (i, a) in left.bytes().enumerate() {
        let mut previous = row[0];
        row[0] = i + 1;
        for (j, b) in right.bytes().enumerate() {
            let old = row[j + 1];
            row[j + 1] = (previous + usize::from(a != b))
                .min(row[j] + 1)
                .min(old + 1);
            previous = old;
        }
    }
    row[right.len()]
}

fn validate_fence(
    node: &Content,
    content: &[Content],
    path: &Path,
    stage: &str,
    kind: &str,
) -> Result<(), SchemaError> {
    let Content::Fence {
        line, label, text, ..
    } = node
    else {
        return Ok(());
    };
    let first = content.iter().all(Content::blank);
    if label == "config" && !first {
        return Err(error(
            path,
            *line,
            stage,
            "a config fence must be first in its block",
        ));
    }
    if label == "config" && kind == "bootstrap" {
        return Err(error(
            path,
            *line,
            stage,
            "bootstrap does not accept a config fence",
        ));
    }
    if label == "config" && stage.is_empty() {
        return Err(error(
            path,
            *line,
            stage,
            "add # @agent before a config fence",
        ));
    }
    let first_fence = !content
        .iter()
        .any(|entry| matches!(entry, Content::Fence { .. }));
    if first_fence && !PAYLOADS.contains(&label.as_str()) && !stage.is_empty() {
        let first_line = text.lines().next().unwrap_or_default();
        let key = first_line
            .split_once(':')
            .map(|(key, _)| key.trim())
            .unwrap_or_default();
        if super::settings::is_config_key(kind, key) {
            return Err(error(
                path,
                *line,
                stage,
                "settings fence must be labelled config",
            ));
        }
    }
    Ok(())
}

fn validate_names(blocks: &[Block], path: &Path, parent: &str) -> Result<(), SchemaError> {
    let mut reserved = HashSet::new();
    let mut special = HashSet::new();
    for block in blocks.iter().filter(|block| block.kind != "use") {
        let duplicate = if matches!(block.kind.as_str(), "bootstrap" | "land") {
            !special.insert(block.kind.clone())
        } else {
            block.explicit_name && !reserved.insert(block.name.clone())
        };
        if duplicate {
            return Err(error(
                path,
                block.line,
                parent,
                &format!("duplicate sibling name {:?}", block.name),
            ));
        }
    }
    for block in blocks {
        let stage = if parent.is_empty() {
            block.name.clone()
        } else {
            format!("{parent}.{}", block.name)
        };
        validate_names(&block.children, path, &stage)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_preserve_original_names_and_ignore_fenced_markers() {
        let source = "# @agent\n```markdown\n# @agent agent-3\n```\n# @agent\n# @agent agent\n# @agent agent-2\n";
        let document = parse(source, 1, Path::new("sample.gremlin.md")).unwrap();
        let names: Vec<_> = document
            .blocks
            .iter()
            .map(|block| block.name.as_str())
            .collect();
        assert_eq!(names, ["agent", "agent", "agent", "agent-2"]);
    }

    #[test]
    fn named_use_prompt_fences_are_allowed() {
        let source = "# @use recipe\n```prompt\nmodel: literal prompt\n```\n";
        let document = parse(source, 1, Path::new("sample.gremlin.md")).unwrap();
        assert_eq!(document.blocks[0].kind, "use");
        assert!(document.blocks[0].explicit_name);
        assert!(matches!(
            &document.blocks[0].content[0],
            Content::Fence { label, text, .. }
                if label == "prompt" && text == "model: literal prompt"
        ));
        assert_eq!(document.blocks[0].name, "recipe");
    }

    #[test]
    fn known_payloads_are_not_mistaken_for_config() {
        for label in PAYLOADS.iter().filter(|label| **label != "config") {
            let source = format!("# @agent\n```{label}\nmodel: example\n```\n");
            let document = parse(&source, 1, Path::new("sample.gremlin.md")).unwrap();
            assert!(matches!(
                &document.blocks[0].content[0],
                Content::Fence { label: actual, .. } if actual == *label
            ));
        }
    }

    #[test]
    fn stage_heading_near_misses_have_source_lines() {
        for (source, context) in [
            "## @agnet review",
            "## @Agent review",
            "## @agent: review",
            "## @agent two words",
            "##@agent review",
            "  ## @agent review",
            "## agent",
            "## agent review",
            "## agent: review",
            "```config\nmodel: cmd/true\n```",
            "```\ninputs.brief: value\n```",
            "```toml\ninputs:\n```",
        ]
        .into_iter()
        .map(|heading| {
            (
                format!("# @agent review\nCheck the change.\n{heading}\n"),
                "sample.gremlin.md:7: review:",
            )
        })
        .chain([
            (
                "# @agent\n# @agent\n```toml\nmodel: example\n```\n# @agent agent-2\n".to_owned(),
                "sample.gremlin.md:7: agent-3:",
            ),
            (
                "# @sequence\n# @sequence\n## @agent\n```toml\nmodel: example\n```\n# @sequence sequence-2\n"
                    .to_owned(),
                "sample.gremlin.md:8: sequence-3.agent:",
            ),
        ]) {
            let error = parse(&source, 5, Path::new("sample.gremlin.md"))
                .unwrap_err()
                .to_string();
            assert!(error.contains(context), "{error}");
            assert!(
                error.contains("@agent")
                    || error.contains("config")
                    || error.contains("unclosed fence"),
                "{error}"
            );
        }
        let source =
            "# @agent review\n### Acceptance criteria\n\n```markdown\n# @exec example\n```\n";
        let document = parse(source, 5, Path::new("sample.gremlin.md")).unwrap();
        let block = &document.blocks[0];
        assert_eq!(block.name, "review");
        assert!(
            matches!(&block.content[0], Content::Text { text, .. } if text == "### Acceptance criteria")
        );
        assert!(
            matches!(&block.content[2], Content::Fence { text, raw, .. } if text == "# @exec example" && raw == "```markdown\n# @exec example\n```")
        );
    }
}
