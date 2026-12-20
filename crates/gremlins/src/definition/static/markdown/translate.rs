use std::collections::HashMap;
use std::path::{Component, Path, PathBuf};

use serde_json::{json, Map, Value};

use super::blocks::{Block, Content, Document, SiblingNames, PAYLOADS};
use super::placeholders::{self, Context};
use super::settings::{self, Setting};
use crate::schemas::error::SchemaError;

pub(super) use super::settings::error;

pub(super) struct FileContext {
    pub(super) path: PathBuf,
    pub(super) context: Option<Context>,
    pub(super) prompt_origins: Vec<super::PromptOrigin>,
}

pub(super) struct Translator {
    pub(super) file: FileContext,
    pub(super) overlay: PathBuf,
    pub(super) stack: Vec<PathBuf>,
    prompts: HashMap<PathBuf, String>,
    bindings: HashMap<String, super::Source>,
    pub(super) references: super::loop_refs::References,
}

#[derive(Default)]
struct Prompts {
    texts: Vec<String>,
    origins: Vec<super::PromptOrigin>,
}

pub(super) fn translate(
    path: &Path,
    absolute: &Path,
    overlay: &Path,
    header: Vec<Setting>,
    document: Document,
) -> Result<(Value, super::Sources), SchemaError> {
    let mut translator = Translator {
        file: FileContext {
            path: path.to_path_buf(),
            context: None,
            prompt_origins: Vec::new(),
        },
        overlay: overlay.to_path_buf(),
        stack: vec![absolute.to_path_buf()],
        prompts: HashMap::new(),
        bindings: HashMap::new(),
        references: Default::default(),
    };
    translator.bindings = header
        .iter()
        .filter(|entry| entry.key.starts_with("bind."))
        .map(|entry| {
            (
                format!("bootstrap.{}", entry.key),
                translator.source(entry.line),
            )
        })
        .collect();
    let header_hooks: Vec<_> = header
        .iter()
        .filter(|s| s.key.starts_with("hooks."))
        .map(|s| Setting {
            key: s.key.clone(),
            value: s.value.clone(),
            line: s.line,
        })
        .collect();
    let mut root = translator.header(header)?;
    let mut stages = Vec::new();
    if document.blocks.is_empty() {
        let content: Vec<_> = document.preamble.iter().collect();
        if prose(&content).trim().is_empty() {
            return Err(error(path, 1, "", "the body must not be empty"));
        }
        let body = prompt_body(&content, path, "agent")?;
        let source = translator.source(1);
        stages.push(json!({"type":"agent", "name":"agent", "prompt":[body],
            "__source": source, "__prompt_origins": [super::PromptOrigin::Inline(source.clone())]}));
    } else {
        translator.documentation(&document.preamble, "", &[])?;
        for block in document.blocks {
            match block.kind.as_str() {
                "bootstrap" => {
                    let value = translator.block(&block, "bootstrap")?;
                    let bootstrap = root
                        .entry("bootstrap")
                        .or_insert_with(|| json!({}))
                        .as_object_mut()
                        .unwrap();
                    bootstrap.extend(value.as_object().unwrap().clone());
                }
                "land" => {
                    root.insert("land".into(), translator.block(&block, "land")?);
                }
                _ => stages.extend(translator.expand(&block, &block.name, false)?),
            }
        }
    }
    let mut holder = Map::new();
    for setting in header_hooks {
        apply_hook(&mut holder, setting, path);
    }
    push_hooks(&mut stages, &holder)?;
    final_names(&mut stages);
    root.insert("stages".into(), Value::Array(stages));
    let mut root = Value::Object(root);
    translator.references.finalize(&mut root)?;
    let mut sources = super::Sources {
        bindings: translator.bindings,
        ..Default::default()
    };
    fn collect(stage: &mut Value, parent: &str, sources: &mut super::Sources) {
        let name = stage["name"].as_str().unwrap_or("land");
        let path = if parent.is_empty() {
            name.to_owned()
        } else {
            format!("{parent}.{name}")
        };
        let object = stage.as_object_mut().unwrap();
        if let Some(source) = object.remove("__source") {
            sources
                .stages
                .insert(path.clone(), serde_json::from_value(source).unwrap());
        }
        if let Some(origins) = object.remove("__prompt_origins") {
            sources
                .prompts
                .insert(path.clone(), serde_json::from_value(origins).unwrap());
        }
        if let Some(children) = object.get_mut("body").and_then(Value::as_array_mut) {
            for child in children {
                collect(child, &path, sources);
            }
        }
    }
    for stage in root["stages"].as_array_mut().unwrap() {
        collect(stage, "", &mut sources);
    }
    if let Some(land) = root.get_mut("land") {
        collect(land, "", &mut sources);
    }
    Ok((root, sources))
}

impl Translator {
    pub(super) fn source(&self, line: usize) -> super::Source {
        super::Source {
            path: self.file.path.clone(),
            line,
            calls: self.references.calls(),
        }
    }

    fn payload(
        &self,
        text: &str,
        commands: bool,
        line: usize,
        stage: &str,
    ) -> Result<String, SchemaError> {
        match &self.file.context {
            Some(context) => placeholders::text_with_location(text, context, commands).map_err(
                |(offset, message)| error(&self.file.path, line + offset, stage, &message),
            ),
            None => Ok(text.to_owned()),
        }
    }

    fn prose_payload(&self, content: &[&Content], stage: &str) -> Result<String, SchemaError> {
        let body = prose(content);
        match &self.file.context {
            Some(context) => placeholders::text_with_location(&body, context, false).map_err(
                |(offset, message)| {
                    error(
                        &self.file.path,
                        prose_line(content, offset),
                        stage,
                        &message,
                    )
                },
            ),
            None => Ok(body),
        }
    }

    pub(super) fn header(&self, entries: Vec<Setting>) -> Result<Map<String, Value>, SchemaError> {
        let file_name =
            crate::core::discovery::markdown_definition_name(&self.file.path).unwrap_or_default();
        let valid_name = |name: &str| {
            !name.is_empty()
                && name.len() <= 64
                && !name.starts_with('-')
                && !name.ends_with('-')
                && !name.contains("--")
                && name
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        };
        if !valid_name(file_name) {
            return Err(error(&self.file.path, 2, "", "file name must use lowercase letters, digits and single hyphens, at most 64 characters"));
        }
        let mut root = Map::new();
        root.insert("name".into(), json!(file_name));
        let mut description = false;
        let mut groups = Vec::new();
        for entry in entries {
            let text = entry.value.as_str().unwrap_or_default();
            match entry.key.as_str() {
                "name" => {
                    if !valid_name(text) || text != file_name {
                        return Err(error(&self.file.path, entry.line, "", "name must match the file name and use lowercase letters, digits and single hyphens, at most 64 characters"));
                    }
                }
                "description" => {
                    description = true;
                    if text.chars().count() > 1024 {
                        return Err(error(
                            &self.file.path,
                            entry.line,
                            "",
                            "description exceeds 1,024 characters",
                        ));
                    }
                }
                "compatibility" => {
                    if text.chars().count() > 500 {
                        return Err(error(
                            &self.file.path,
                            entry.line,
                            "",
                            "compatibility exceeds 500 characters",
                        ));
                    }
                }
                "license" | "disable-model-invocation" => {}
                "model" => {
                    root.insert("default_model".into(), entry.value);
                }
                "require-one-of[]" => {
                    let names: Vec<_> = text.split(',').map(str::trim).map(String::from).collect();
                    if names.iter().any(String::is_empty) {
                        return Err(error(
                            &self.file.path,
                            entry.line,
                            "",
                            "require-one-of needs argument names",
                        ));
                    }
                    groups.push((entry.line, names));
                }
                key if key.starts_with("arguments.") => {
                    let (declaration, default) = text
                        .split_once(" = ")
                        .map_or((text, None), |(kind, default)| (kind, Some(default)));
                    let optional = declaration.ends_with('?') || default.is_some();
                    let types: Vec<_> = declaration
                        .strip_suffix('?')
                        .unwrap_or(declaration)
                        .split(',')
                        .map(str::trim)
                        .collect();
                    if types != ["string"]
                        && types != ["filepath"]
                        && types != ["filepath", "string"]
                    {
                        return Err(error(&self.file.path, entry.line, "", "argument type must be string, filepath or filepath, string, optionally followed by ? and a default"));
                    }
                    let mut argument = json!({"type":types, "optional":optional});
                    if let Some(default) = default {
                        argument["default"] = json!(default);
                    }
                    put(&mut root, &["bootstrap", "source", &key[10..]], argument);
                }
                key if key.starts_with("bind.") => {
                    put(&mut root, &["bootstrap", "bind", &key[5..]], entry.value)
                }
                key if key.starts_with("task-models.") => {
                    put(&mut root, &["default_task_models", &key[12..]], entry.value);
                }
                _ => {}
            }
        }
        if !description {
            return Err(error(&self.file.path, 2, "", "description is required"));
        }
        for (line, names) in &groups {
            for name in names {
                if root
                    .get("bootstrap")
                    .and_then(|value| value.get("source"))
                    .and_then(|value| value.get(name))
                    .is_none()
                {
                    return Err(error(
                        &self.file.path,
                        *line,
                        "",
                        &format!("require-one-of names undeclared argument {name:?}"),
                    ));
                }
            }
        }
        if !groups.is_empty() {
            put(
                &mut root,
                &["bootstrap", "source", "require_one_of"],
                json!(groups
                    .into_iter()
                    .map(|(_, names)| names)
                    .collect::<Vec<_>>()),
            );
        }
        Ok(root)
    }

    pub(super) fn block(&mut self, block: &Block, stage: &str) -> Result<Value, SchemaError> {
        let mut value = Map::new();
        if block.kind != "bootstrap" {
            value.insert("__source".into(), json!(self.source(block.line)));
        }
        if !matches!(block.kind.as_str(), "bootstrap" | "land") {
            value.insert("type".into(), json!(block.kind));
            value.insert("name".into(), json!(block.name));
            value.insert("__explicit_name".into(), json!(block.explicit_name));
        }
        let mut content: Vec<_> = block.content.iter().collect();
        let config = content
            .iter()
            .position(|node| !node.blank())
            .filter(|&index| {
                matches!(content[index], Content::Fence { label, .. } if label == "config")
            })
            .map(|index| content.remove(index));
        let prompts = match config {
            Some(Content::Fence { text, line, .. }) => {
                self.configure_block(&block.kind, text, line + 1, stage, &mut value)?
            }
            _ => Prompts::default(),
        };
        match block.kind.as_str() {
            "agent" | "use" => self.collect_prompt(block, stage, &content, &mut value, prompts)?,
            "sequence" | "parallel" => self.collect_children(block, stage, &content, &mut value)?,
            _ => self.collect_payloads(block, stage, &content, &mut value)?,
        }
        if matches!(block.kind.as_str(), "sequence" | "parallel") {
            let mut children = value.remove("body").unwrap_or_else(|| json!([]));
            push_hooks(children.as_array_mut().unwrap(), &value)?;
            value.remove("hooks");
            value.insert("body".into(), children);
        }
        if block.kind != "use" {
            value.remove("__hooks_source");
        }
        self.references.leave_loop(&value);
        Ok(Value::Object(value))
    }

    /// Apply a config fence to `value` and return the prompts it names.
    fn configure_block(
        &mut self,
        kind: &str,
        text: &str,
        line: usize,
        stage: &str,
        value: &mut Map<String, Value>,
    ) -> Result<Prompts, SchemaError> {
        let entries = settings::parse_with_context(
            text,
            line,
            kind,
            &self.file.path,
            stage,
            self.file.context.as_ref(),
        )?;
        if kind == "sequence" {
            if let Some(setting) = entries.iter().find(|entry| entry.key == "max-iterations") {
                value.insert("max-iterations".into(), setting.value.clone());
            }
            self.references.enter_loop(value);
        }
        let mut prompts = Prompts::default();
        for mut setting in entries {
            if kind == "bootstrap" {
                let name = setting.key.strip_prefix("outputs.").unwrap();
                self.bindings.insert(
                    format!("bootstrap.outputs.{name}"),
                    self.source(setting.line),
                );
                put(value, &["outputs", name], setting.value);
                continue;
            }
            if setting.key.starts_with("hooks.") {
                apply_hook(value, setting, &self.file.path);
                continue;
            }
            self.bind_setting(&mut setting, stage)?;
            if setting.key != "prompt-files[]" {
                apply_setting(value, setting);
                continue;
            }
            if let Some(literals) = setting
                .value
                .get("__literal_prompts")
                .and_then(Value::as_array)
            {
                prompts.origins.extend(self.file.prompt_origins.clone());
                prompts.texts.extend(
                    literals
                        .iter()
                        .map(|value| value.as_str().unwrap().to_owned()),
                );
                continue;
            }
            let files = match &setting.value {
                Value::Array(files) => files.as_slice(),
                file => std::slice::from_ref(file),
            };
            for file in files {
                let (text, origin) =
                    self.prompt_file(file.as_str().unwrap(), setting.line, stage)?;
                prompts.texts.push(text);
                prompts.origins.push(origin);
            }
        }
        Ok(prompts)
    }

    fn collect_prompt(
        &self,
        block: &Block,
        stage: &str,
        content: &[&Content],
        value: &mut Map<String, Value>,
        mut prompts: Prompts,
    ) -> Result<(), SchemaError> {
        let body = match prompt_fence(content, &self.file.path, stage)? {
            Some((text, line)) => Some(self.payload(text, false, line, stage)?),
            None if content.iter().all(|node| node.blank()) => None,
            None => Some(self.prose_payload(content, stage)?),
        };
        if let Some(body) = body {
            prompts.texts.push(body);
            prompts
                .origins
                .push(super::PromptOrigin::Inline(self.source(block.line)));
        }
        if prompts.texts.is_empty() && block.kind == "agent" {
            return Err(error(
                &self.file.path,
                block.line,
                stage,
                "agent needs at least one prompt entry",
            ));
        }
        value.insert("__prompt_origins".into(), json!(prompts.origins));
        value.insert("prompt".into(), json!(prompts.texts));
        Ok(())
    }

    fn collect_children(
        &mut self,
        block: &Block,
        stage: &str,
        content: &[&Content],
        value: &mut Map<String, Value>,
    ) -> Result<(), SchemaError> {
        let accepted: &[&str] = if block.kind == "parallel" {
            &["fork", "join"]
        } else {
            &[]
        };
        self.documentation_refs(content, stage, accepted)?;
        for node in content {
            if let Content::Fence { label, text, .. } = node {
                if accepted.contains(&label.as_str()) {
                    append(
                        value,
                        &[label, "cmds"],
                        self.payload(text, true, node.line() + 1, stage)?,
                    );
                }
            }
        }
        if block.children.is_empty() {
            return Err(error(
                &self.file.path,
                block.line,
                stage,
                "composite stage needs at least one child",
            ));
        }
        let mut children = Vec::new();
        for child in &block.children {
            children.extend(self.expand(
                child,
                &format!("{stage}.{}", child.name),
                block.kind == "parallel",
            )?);
        }
        value.insert("body".into(), Value::Array(children));
        Ok(())
    }

    fn collect_payloads(
        &self,
        block: &Block,
        stage: &str,
        content: &[&Content],
        value: &mut Map<String, Value>,
    ) -> Result<(), SchemaError> {
        let kind = block.kind.as_str();
        let accepted: &[&str] = match kind {
            "exec" => &["run"],
            "bootstrap" => &["launch", "cmds", "env"],
            "land" => &["run", "clean"],
            _ => unreachable!(),
        };
        let mut env_seen = false;
        let mut runs = 0;
        for node in content.iter().copied().filter(|node| !node.blank()) {
            if let Content::Fence {
                label, text, line, ..
            } = node
            {
                if accepted.contains(&label.as_str()) {
                    if label == "env" {
                        if env_seen {
                            return Err(error(
                                &self.file.path,
                                *line,
                                stage,
                                "only one env fence is allowed",
                            ));
                        }
                        env_seen = true;
                        value.insert("env".into(), json!(text));
                    } else {
                        let keys: &[&str] = match (kind, label.as_str()) {
                            ("exec", _) => &["options", "cmds"],
                            ("land", "run") => &["land_cmds"],
                            ("land", _) => &["clean_cmds"],
                            (_, "launch") => &["launch_cmds"],
                            _ => &["cmds"],
                        };
                        append(value, keys, self.payload(text, true, *line + 1, stage)?);
                        if label == "run" {
                            runs += 1;
                        }
                    }
                    continue;
                }
            }
            return Err(error(
                &self.file.path,
                node.line(),
                stage,
                &format!("{kind} accepts only {} fences", accepted.join(", ")),
            ));
        }
        if kind == "exec" && runs == 0 {
            return Err(error(
                &self.file.path,
                block.line,
                stage,
                "exec needs at least one run fence",
            ));
        }
        Ok(())
    }

    fn prompt_file(
        &mut self,
        name: &str,
        line: usize,
        stage: &str,
    ) -> Result<(String, super::PromptOrigin), SchemaError> {
        let relative = Path::new(name);
        if relative.is_absolute()
            || relative
                .components()
                .any(|component| matches!(component, Component::ParentDir))
        {
            return Err(error(
                &self.file.path,
                line,
                stage,
                "prompt-files paths must be relative and must not contain ..",
            ));
        }
        let candidate = self.overlay.join("prompts").join(relative);
        if !candidate.is_file() {
            return Err(error(
                &self.file.path,
                line,
                stage,
                &format!(
                    "prompt file {name:?} not found; searched {}",
                    candidate.display()
                ),
            ));
        }
        let candidate = candidate.canonicalize().map_err(|failure| {
            error(
                &self.file.path,
                line,
                stage,
                &format!("cannot resolve {}: {failure}", candidate.display()),
            )
        })?;
        if let Some(text) = self.prompts.get(&candidate) {
            return Ok((text.clone(), super::PromptOrigin::File(candidate)));
        }
        let text = std::fs::read_to_string(&candidate).map_err(|failure| {
            error(
                &self.file.path,
                line,
                stage,
                &format!("cannot read {}: {failure}", candidate.display()),
            )
        })?;
        self.prompts.insert(candidate.clone(), text.clone());
        Ok((text, super::PromptOrigin::File(candidate)))
    }

    pub(super) fn documentation(
        &self,
        content: &[Content],
        stage: &str,
        accepted: &[&str],
    ) -> Result<(), SchemaError> {
        self.documentation_refs(&content.iter().collect::<Vec<_>>(), stage, accepted)
    }

    fn documentation_refs(
        &self,
        content: &[&Content],
        stage: &str,
        accepted: &[&str],
    ) -> Result<(), SchemaError> {
        for node in content {
            if let Content::Fence { line, label, .. } = node {
                if PAYLOADS.contains(&label.as_str()) && !accepted.contains(&label.as_str()) {
                    return Err(error(
                        &self.file.path,
                        *line,
                        stage,
                        &format!("{label} fence is not accepted in documentation"),
                    ));
                }
            }
        }
        Ok(())
    }
}

fn apply_hook(value: &mut Map<String, Value>, setting: Setting, path: &Path) {
    value
        .entry("__hooks_source")
        .or_insert_with(|| json!({"path":path,"line":setting.line}));
    let tool = setting
        .key
        .strip_prefix("hooks.pre-tool-use.")
        .and_then(|s| s.strip_suffix("[]"));
    let commands = match setting.value {
        Value::Array(items) => items,
        command => vec![command],
    };
    for command in commands {
        let mut hook = json!({"command":command});
        if let Some(tool) = tool {
            hook["tool"] = json!(tool);
        }
        append_value(value, &["hooks", "pre-tool-use"], hook);
    }
}

pub(super) fn push_hooks(
    stages: &mut [Value],
    holder: &Map<String, Value>,
) -> Result<(), SchemaError> {
    let Some(hooks) = holder.get("hooks") else {
        return Ok(());
    };
    fn push(stage: &mut Value, hooks: &Value) -> usize {
        if stage["type"] == "agent" {
            let mut combined = hooks["pre-tool-use"].as_array().unwrap().clone();
            if let Some(existing) = stage
                .get("hooks")
                .and_then(|h| h["pre-tool-use"].as_array())
            {
                combined.extend(existing.iter().cloned());
            }
            stage["hooks"] = json!({"pre-tool-use":combined});
            return 1;
        }
        stage
            .get_mut("body")
            .and_then(Value::as_array_mut)
            .map(|children| children.iter_mut().map(|s| push(s, hooks)).sum())
            .unwrap_or(0)
    }
    let count: usize = stages.iter_mut().map(|s| push(s, hooks)).sum();
    if count == 0 {
        let source = holder.get("__hooks_source").unwrap_or(&Value::Null);
        return Err(error(
            Path::new(source["path"].as_str().unwrap_or("")),
            source["line"].as_u64().unwrap_or(1) as usize,
            "",
            "hooks require at least one descendant agent",
        ));
    }
    Ok(())
}

pub(super) fn apply_setting(value: &mut Map<String, Value>, setting: Setting) {
    let list = setting.key.ends_with("[]");
    let key = setting.key.trim_end_matches("[]");
    let translated;
    let keys: &[&str] = if let Some((group, entry)) = key.split_once('.') {
        match group {
            "inputs" | "outputs" => &["interpolation", group, entry],
            _ => &[group, entry],
        }
    } else {
        match key {
            "idle-timeout" | "done-check" | "capture-events" | "timeout" => {
                translated = key.replace('-', "_");
                &["options", &translated]
            }
            "max-concurrent" | "cancel-on-error" | "error-policy" | "skip-if-exists" => {
                translated = key.replace('-', "_");
                &[translated.as_str()]
            }
            _ if !list => {
                value.insert(setting.key, setting.value);
                return;
            }
            _ => &[key],
        }
    };
    if list {
        append_value(value, keys, setting.value);
    } else {
        put(value, keys, setting.value);
    }
}

pub(super) fn put(mapping: &mut Map<String, Value>, keys: &[&str], value: Value) {
    let (mapping, key) = destination(mapping, keys);
    mapping.insert(key.into(), value);
}

fn append(mapping: &mut Map<String, Value>, keys: &[&str], text: String) {
    append_value(mapping, keys, json!(text));
}

fn append_value(mapping: &mut Map<String, Value>, keys: &[&str], value: Value) {
    let (mapping, key) = destination(mapping, keys);
    mapping
        .entry(key)
        .or_insert_with(|| json!([]))
        .as_array_mut()
        .unwrap()
        .extend(match value {
            Value::Array(items) => items,
            scalar => vec![scalar],
        });
}

fn destination<'a, 'b>(
    mut mapping: &'a mut Map<String, Value>,
    keys: &'b [&'b str],
) -> (&'a mut Map<String, Value>, &'b str) {
    let (key, parents) = keys.split_last().unwrap();
    for parent in parents {
        mapping = mapping
            .entry(*parent)
            .or_insert_with(|| json!({}))
            .as_object_mut()
            .unwrap();
    }
    (mapping, key)
}

/// The text and first line of an exact prompt fence, which must stand alone.
fn prompt_fence<'a>(
    content: &[&'a Content],
    path: &Path,
    stage: &str,
) -> Result<Option<(&'a str, usize)>, SchemaError> {
    let fence = content.iter().find_map(|node| match node {
        Content::Fence {
            label, text, line, ..
        } if label == "prompt" => Some((text.as_str(), *line)),
        _ => None,
    });
    let Some((text, line)) = fence else {
        return Ok(None);
    };
    if content.iter().filter(|node| !node.blank()).count() != 1 {
        return Err(error(
            path,
            line,
            stage,
            "a prompt fence must be the only prompt body",
        ));
    }
    Ok(Some((text, line + 1)))
}

pub(super) fn prompt_body(
    content: &[&Content],
    path: &Path,
    stage: &str,
) -> Result<String, SchemaError> {
    Ok(match prompt_fence(content, path, stage)? {
        Some((text, _)) => text.to_owned(),
        None => prose(content),
    })
}

/// Each chunk of prose with its first source line, without blank ends.
fn prose_chunks<'a>(content: &[&'a Content]) -> Vec<(&'a str, usize)> {
    let start = content.iter().take_while(|node| node.blank()).count();
    let end = content
        .iter()
        .rposition(|node| !node.blank())
        .map_or(start, |index| index + 1);
    content[start..end]
        .iter()
        .map(|node| match node {
            Content::Text { text, .. } => (text.as_str(), node.line()),
            Content::Fence { raw, .. } => (raw.as_str(), node.line()),
        })
        .collect()
}

fn prose(content: &[&Content]) -> String {
    let chunks: Vec<_> = prose_chunks(content)
        .into_iter()
        .map(|(text, _)| text)
        .collect();
    chunks.join("\n")
}

// Chunks need not be adjacent in the source: a config fence between them is removed.
fn prose_line(content: &[&Content], offset: usize) -> usize {
    prose_chunks(content)
        .into_iter()
        .flat_map(|(text, line)| line..line + text.split('\n').count())
        .nth(offset)
        .expect("the offset is inside the prose")
}

fn final_names(stages: &mut [Value]) {
    let mut names = SiblingNames::new(
        stages
            .iter()
            .filter(|stage| stage["__explicit_name"].as_bool() == Some(true))
            .filter_map(|stage| stage["name"].as_str().map(str::to_owned)),
    );
    for stage in stages {
        let base = stage
            .get("name")
            .and_then(Value::as_str)
            .or_else(|| stage.get("type").and_then(Value::as_str))
            .unwrap_or("stage")
            .to_owned();
        let name = names.allocate(&base);
        stage.as_object_mut().unwrap().remove("__explicit_name");
        stage["name"] = json!(name);
        if let Some(children) = stage.get_mut("body").and_then(Value::as_array_mut) {
            final_names(children);
        }
    }
}
