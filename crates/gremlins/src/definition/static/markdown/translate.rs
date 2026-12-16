use std::collections::HashMap;
use std::path::{Component, Path, PathBuf};

use serde_json::{json, Map, Value};

use super::blocks::{Block, Content, Document};
use super::placeholders::{self, Context};
use super::settings::{self, Setting};
use crate::schemas::error::SchemaError;

pub(super) use super::settings::error;

pub(super) struct FileContext {
    pub(super) path: PathBuf,
    pub(super) directory: PathBuf,
    pub(super) context: Option<Context>,
    pub(super) prompt_origins: Vec<super::PromptOrigin>,
}

pub(super) struct Translator {
    pub(super) file: FileContext,
    launch_directory: PathBuf,
    pub(super) overlay: PathBuf,
    pub(super) stack: Vec<PathBuf>,
    prompts: HashMap<PathBuf, String>,
    pub(super) references: super::loop_refs::References,
}

impl std::ops::Deref for Translator {
    type Target = FileContext;

    fn deref(&self) -> &FileContext {
        &self.file
    }
}

impl std::ops::DerefMut for Translator {
    fn deref_mut(&mut self) -> &mut FileContext {
        &mut self.file
    }
}

pub(super) fn translate(
    path: &Path,
    absolute: &Path,
    overlay: &Path,
    header: Vec<Setting>,
    document: Document,
) -> Result<(Value, super::Sources), SchemaError> {
    let directory = absolute.parent().expect("canonical file has a parent");
    let mut translator = Translator {
        file: FileContext {
            path: path.to_path_buf(),
            directory: directory.to_path_buf(),
            context: None,
            prompt_origins: Vec::new(),
        },
        launch_directory: directory.to_path_buf(),
        overlay: overlay.to_path_buf(),
        stack: vec![absolute.to_path_buf()],
        prompts: HashMap::new(),
        references: Default::default(),
    };
    let mut root = translator.header(header)?;
    let mut stages = Vec::new();
    if document.blocks.is_empty() {
        let prompt = prose(&document.preamble);
        if prompt.trim().is_empty() {
            return Err(error(path, 1, "", "the body must not be empty"));
        }
        let content: Vec<_> = document.preamble.iter().collect();
        let body = prompt_body(&content, path, "agent")?;
        let body = translator.substitute(&body);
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
    final_names(&mut stages);
    root.insert("stages".into(), Value::Array(stages));
    root.insert("__gremlins_expanded__".into(), Value::Bool(true));
    let mut root = Value::Object(root);
    translator.references.finalize(&mut root)?;
    let mut sources = super::Sources::default();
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
            path: self.path.clone(),
            line,
            calls: self.references.calls.clone(),
        }
    }

    fn payload(
        &self,
        text: &str,
        commands: bool,
        line: usize,
        stage: &str,
    ) -> Result<String, SchemaError> {
        let text = self.substitute(text);
        match &self.context {
            Some(context) => placeholders::text_with_location(&text, context, commands)
                .map_err(|(offset, message)| error(&self.path, line + offset, stage, &message)),
            None => Ok(text),
        }
    }

    // Keep the assembled body unchanged, but retain each chunk's source lines.
    // In particular, a removed config fence must not shift diagnostics below it.
    fn prompt_payload(
        &self,
        content: &[&Content],
        body: &str,
        stage: &str,
    ) -> Result<String, SchemaError> {
        if let Some(Content::Fence { line, label, .. }) = content
            .iter()
            .copied()
            .find(|node| matches!(node, Content::Fence { label, .. } if label == "prompt"))
        {
            debug_assert_eq!(label, "prompt");
            return self.payload(body, false, line + 1, stage);
        }
        let start = content
            .iter()
            .position(|node| !blank(node))
            .unwrap_or(content.len());
        let end = content
            .iter()
            .rposition(|node| !blank(node))
            .map_or(start, |index| index + 1);
        let mut lines = Vec::new();
        for node in &content[start..end] {
            let text = match node {
                Content::Text { text, .. } => text,
                Content::Fence { raw, .. } => raw,
            };
            lines.extend(
                text.split('\n')
                    .enumerate()
                    .map(|(offset, _)| node.line() + offset),
            );
        }
        let text = self.substitute(body);
        match &self.context {
            Some(context) => placeholders::text_with_location(&text, context, false)
                .map_err(|(offset, message)| error(&self.path, lines[offset], stage, &message)),
            None => Ok(text),
        }
    }

    pub(super) fn header(&self, entries: Vec<Setting>) -> Result<Map<String, Value>, SchemaError> {
        let dirname = self
            .directory
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default();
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
        if !valid_name(dirname) {
            return Err(error(&self.path, 2, "", "directory name must use lowercase letters, digits and single hyphens, at most 64 characters"));
        }
        let mut root = Map::new();
        root.insert("name".into(), json!(dirname));
        let mut description = false;
        let mut groups = Vec::new();
        for entry in entries {
            let text = entry.value.as_str().unwrap_or_default();
            match entry.key.as_str() {
                "name" => {
                    if !valid_name(text) || text != dirname {
                        return Err(error(&self.path, entry.line, "", "name must match the directory name and use lowercase letters, digits and single hyphens, at most 64 characters"));
                    }
                }
                "description" => {
                    description = true;
                    if text.chars().count() > 1024 {
                        return Err(error(
                            &self.path,
                            entry.line,
                            "",
                            "description exceeds 1,024 characters",
                        ));
                    }
                }
                "compatibility" => {
                    if text.chars().count() > 500 {
                        return Err(error(
                            &self.path,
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
                            &self.path,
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
                        return Err(error(&self.path, entry.line, "", "argument type must be string, filepath or filepath, string, optionally followed by ? and a default"));
                    }
                    let mut argument = json!({"type":types, "optional":optional});
                    if let Some(default) = default {
                        argument["default"] = json!(default);
                    }
                    put(&mut root, &["bootstrap", "source", &key[10..]], argument);
                }
                key if key.starts_with("cli-out.") => {
                    put(&mut root, &["bootstrap", "cli_out", &key[8..]], entry.value)
                }
                key if key.starts_with("task-models.") => {
                    let value = if crate::config::profile_name(text).is_some() {
                        let settings = crate::config::global_config().map_err(|failure| {
                            error(&self.path, entry.line, "", &failure.to_string())
                        })?;
                        json!(crate::config::resolve_model_reference(text, &settings)
                            .map_err(|failure| error(&self.path, entry.line, "", &failure))?)
                    } else {
                        entry.value
                    };
                    put(&mut root, &["default_task_models", &key[12..]], value);
                }
                _ => {}
            }
        }
        if !description {
            return Err(error(&self.path, 2, "", "description is required"));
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
                        &self.path,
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
        let mut prompts = Vec::new();
        let mut origins = Vec::new();
        let mut entered_loop = false;
        if let Some(index) = content.iter().position(|node| !blank(node)) {
            if let Content::Fence {
                label, text, line, ..
            } = content[index]
            {
                if label == "config" {
                    let entries = settings::parse_with_context(
                        &self.substitute(text),
                        line + 1,
                        &block.kind,
                        &self.path,
                        stage,
                        self.context.as_ref(),
                    )?;
                    if block.kind == "sequence" {
                        if let Some(setting) =
                            entries.iter().find(|entry| entry.key == "max-iterations")
                        {
                            value.insert("max-iterations".into(), setting.value.clone());
                        }
                        entered_loop = self.enter_loop(&mut value);
                    }
                    for mut setting in entries {
                        self.bind_setting(&mut setting, stage)?;
                        if setting.key == "prompt-files[]" {
                            if let Some(literals) = setting
                                .value
                                .get("__literal_prompts")
                                .and_then(Value::as_array)
                            {
                                origins.extend(self.file.prompt_origins.clone());
                                prompts.extend(
                                    literals
                                        .iter()
                                        .map(|value| value.as_str().unwrap().to_owned()),
                                );
                            } else if let Some(files) = setting.value.as_array() {
                                for file in files {
                                    let (text, origin) = self.prompt_file(
                                        &Setting {
                                            key: setting.key.clone(),
                                            value: file.clone(),
                                            line: setting.line,
                                        },
                                        stage,
                                    )?;
                                    prompts.push(text);
                                    origins.push(origin);
                                }
                            } else {
                                let (text, origin) = self.prompt_file(&setting, stage)?;
                                prompts.push(text);
                                origins.push(origin);
                            }
                        } else {
                            apply_setting(&mut value, setting);
                        }
                    }
                    content.remove(index);
                }
            }
        }
        let meaningful: Vec<_> = content
            .iter()
            .copied()
            .filter(|node| !blank(node))
            .collect();
        match block.kind.as_str() {
            "agent" | "use" => {
                let body = prompt_body(&content, &self.path, stage)?;
                let verbatim = meaningful
                    .iter()
                    .any(|node| matches!(node, Content::Fence { label, .. } if label == "prompt"));
                if !body.is_empty() || verbatim {
                    prompts.push(self.prompt_payload(&content, &body, stage)?);
                    origins.push(super::PromptOrigin::Inline(self.source(block.line)));
                }
                if prompts.is_empty() && block.kind == "agent" {
                    return Err(error(
                        &self.path,
                        block.line,
                        stage,
                        "agent needs at least one prompt entry",
                    ));
                }
                value.insert("__prompt_origins".into(), json!(origins));
                value.insert("prompt".into(), json!(prompts));
            }
            "sequence" | "parallel" => {
                let accepted: &[&str] = if block.kind == "parallel" {
                    &["fork", "join"]
                } else {
                    &[]
                };
                self.documentation_refs(&content, stage, accepted)?;
                for node in &meaningful {
                    if let Content::Fence { label, text, .. } = node {
                        if accepted.contains(&label.as_str()) {
                            append(
                                &mut value,
                                &[label, "cmds"],
                                self.payload(text, true, node.line() + 1, stage)?,
                            );
                        }
                    }
                }
                if block.children.is_empty() {
                    return Err(error(
                        &self.path,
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
            }
            kind => {
                let accepted: &[&str] = match kind {
                    "exec" => &["run"],
                    "bootstrap" => &["launch", "cmds", "env"],
                    "land" => &["run", "clean"],
                    _ => unreachable!(),
                };
                let mut env_seen = false;
                let mut runs = 0;
                for node in meaningful {
                    if let Content::Fence {
                        label, text, line, ..
                    } = node
                    {
                        if accepted.contains(&label.as_str()) {
                            if label == "env" {
                                if env_seen {
                                    return Err(error(
                                        &self.path,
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
                                append(
                                    &mut value,
                                    keys,
                                    self.payload(text, true, *line + 1, stage)?,
                                );
                                if label == "run" {
                                    runs += 1;
                                }
                            }
                            continue;
                        }
                    }
                    return Err(error(
                        &self.path,
                        node.line(),
                        stage,
                        &format!("{kind} accepts only {} fences", accepted.join(", ")),
                    ));
                }
                if kind == "exec" && runs == 0 {
                    return Err(error(
                        &self.path,
                        block.line,
                        stage,
                        "exec needs at least one run fence",
                    ));
                }
            }
        }
        if entered_loop {
            self.references.scope.pop();
        }
        Ok(Value::Object(value))
    }

    pub(super) fn substitute(&self, text: &str) -> String {
        text.replace("${GREMLIN_DIR}", &self.directory.to_string_lossy())
    }

    fn prompt_file(
        &mut self,
        setting: &Setting,
        stage: &str,
    ) -> Result<(String, super::PromptOrigin), SchemaError> {
        let name = setting.value.as_str().unwrap();
        let relative = Path::new(name);
        if relative.is_absolute()
            || relative
                .components()
                .any(|component| matches!(component, Component::ParentDir))
        {
            return Err(error(
                &self.path,
                setting.line,
                stage,
                "prompt-files paths must be relative and must not contain ..",
            ));
        }
        let mut directories = Vec::new();
        if self.context.is_some() {
            directories.push(self.launch_directory.clone());
        }
        directories.extend([self.directory.clone(), self.overlay.join("prompts")]);
        for directory in &directories {
            let candidate = directory.join(relative);
            if candidate.is_file() {
                let candidate = candidate.canonicalize().map_err(|failure| {
                    error(
                        &self.path,
                        setting.line,
                        stage,
                        &format!("cannot resolve {}: {failure}", candidate.display()),
                    )
                })?;
                if let Some(text) = self.prompts.get(&candidate) {
                    return Ok((text.clone(), super::PromptOrigin::File(candidate)));
                }
                let text = std::fs::read_to_string(&candidate).map_err(|failure| {
                    error(
                        &self.path,
                        setting.line,
                        stage,
                        &format!("cannot read {}: {failure}", candidate.display()),
                    )
                })?;
                self.prompts.insert(candidate.clone(), text.clone());
                return Ok((text, super::PromptOrigin::File(candidate)));
            }
        }
        Err(error(
            &self.path,
            setting.line,
            stage,
            &format!(
                "prompt file {name:?} not found; searched {}",
                directories
                    .iter()
                    .map(|directory| directory.display().to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        ))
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
                if [
                    "config", "run", "prompt", "launch", "cmds", "env", "clean", "fork", "join",
                ]
                .contains(&label.as_str())
                    && !accepted.contains(&label.as_str())
                {
                    return Err(error(
                        &self.path,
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

pub(super) fn apply_setting(value: &mut Map<String, Value>, setting: Setting) {
    let list = setting.key.ends_with("[]");
    let key = setting.key.trim_end_matches("[]");
    if let Some((group, entry)) = key.split_once('.') {
        let keys: Vec<&str> = match group {
            "inputs" | "outputs" => vec!["interpolation", group, entry],
            _ => vec![group, entry],
        };
        if list {
            append_value(value, &keys, setting.value);
        } else {
            put(value, &keys, setting.value);
        }
    } else {
        match key {
            "idle-timeout" | "done-check" | "capture-events" | "timeout" => {
                let keys = ["options", &key.replace('-', "_")];
                if list {
                    append_value(value, &keys, setting.value);
                } else {
                    put(value, &keys, setting.value);
                }
            }
            "max-concurrent" | "cancel-on-error" | "error-policy" | "skip-if-exists" => {
                let translated = key.replace('-', "_");
                if list {
                    append_value(value, &[&translated], setting.value);
                } else {
                    value.insert(translated, setting.value);
                }
            }
            _ => {
                if list {
                    append_value(value, &[key], setting.value);
                } else {
                    value.insert(setting.key, setting.value);
                }
            }
        }
    }
}

pub(super) fn put(mapping: &mut Map<String, Value>, keys: &[&str], value: Value) {
    if keys.len() == 1 {
        mapping.insert(keys[0].into(), value);
    } else {
        put(
            mapping
                .entry(keys[0])
                .or_insert_with(|| json!({}))
                .as_object_mut()
                .unwrap(),
            &keys[1..],
            value,
        );
    }
}

fn append(mapping: &mut Map<String, Value>, keys: &[&str], text: String) {
    append_value(mapping, keys, json!(text));
}

fn append_value(mapping: &mut Map<String, Value>, keys: &[&str], value: Value) {
    if keys.len() == 1 {
        mapping
            .entry(keys[0])
            .or_insert_with(|| json!([]))
            .as_array_mut()
            .unwrap()
            .extend(match value {
                Value::Array(items) => items,
                scalar => vec![scalar],
            });
    } else {
        append_value(
            mapping
                .entry(keys[0])
                .or_insert_with(|| json!({}))
                .as_object_mut()
                .unwrap(),
            &keys[1..],
            value,
        );
    }
}

pub(super) fn prompt_body(
    content: &[&Content],
    path: &Path,
    stage: &str,
) -> Result<String, SchemaError> {
    let meaningful: Vec<_> = content
        .iter()
        .copied()
        .filter(|node| !blank(node))
        .collect();
    if let Some(prompt) = meaningful
        .iter()
        .find(|node| matches!(node, Content::Fence { label, .. } if label == "prompt"))
    {
        if meaningful.len() != 1 {
            return Err(error(
                path,
                prompt.line(),
                stage,
                "a prompt fence must be the only prompt body",
            ));
        }
        if let Content::Fence { text, .. } = prompt {
            return Ok(text.clone());
        }
    }
    Ok(prose_refs(content))
}

pub(super) fn blank(content: &Content) -> bool {
    matches!(content, Content::Text { text, .. } if text.trim().is_empty())
}

fn prose(content: &[Content]) -> String {
    prose_refs(&content.iter().collect::<Vec<_>>())
}

fn prose_refs(content: &[&Content]) -> String {
    let start = content
        .iter()
        .position(|node| !blank(node))
        .unwrap_or(content.len());
    let end = content
        .iter()
        .rposition(|node| !blank(node))
        .map_or(start, |index| index + 1);
    content[start..end]
        .iter()
        .map(|node| match node {
            Content::Text { text, .. } => text.as_str(),
            Content::Fence { raw, .. } => raw.as_str(),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn final_names(stages: &mut [Value]) {
    let reserved: std::collections::HashSet<String> = stages
        .iter()
        .filter(|stage| stage["__explicit_name"].as_bool() == Some(true))
        .filter_map(|stage| stage["name"].as_str().map(str::to_owned))
        .collect();
    let mut taken = std::collections::HashSet::new();
    for stage in stages {
        let base = stage
            .get("name")
            .and_then(Value::as_str)
            .or_else(|| stage.get("type").and_then(Value::as_str))
            .unwrap_or("stage")
            .to_owned();
        let mut name = base.clone();
        let mut suffix = 2;
        while taken.contains(&name) || (name != base && reserved.contains(&name)) {
            name = format!("{base}-{suffix}");
            suffix += 1;
        }
        taken.insert(name.clone());
        stage.as_object_mut().unwrap().remove("__explicit_name");
        stage["name"] = json!(name);
        if let Some(children) = stage.get_mut("body").and_then(Value::as_array_mut) {
            final_names(children);
        }
    }
}
