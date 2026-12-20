use std::path::{Path, PathBuf};

use serde_json::{json, Map, Value};

use super::blocks::{Block, Content, Document};
use super::declarations;
use super::placeholders::Context;
use super::settings::{self, Setting};
use super::translate::{error, FileContext, Translator};
use crate::schemas::error::SchemaError;

struct ResolvedCall {
    name: String,
    target: PathBuf,
    settings: Map<String, Value>,
    header: String,
    document: Document,
    declarations: declarations::Declarations,
}

fn selected_header(
    text: &str,
    target: &Path,
    context: Option<&Context>,
    select: impl Fn(&str) -> bool,
) -> Result<Vec<Setting>, SchemaError> {
    let lines = text.lines().enumerate().filter_map(|(offset, source)| {
        let key = source
            .split_once(':')
            .map(|(key, _)| key.trim())
            .unwrap_or(source.trim());
        select(key).then_some((offset + 2, source))
    });
    settings::parse_selected_with_context(lines, 2, "recipe-header", target, "", context)
}

impl Translator {
    fn call_error(&self, block: &Block, message: &str) -> SchemaError {
        let caller = &self.stack[self.stack.len() - 2];
        error(caller, block.line, &block.name, message)
    }

    pub(super) fn expand(
        &mut self,
        block: &Block,
        stage: &str,
        parallel: bool,
    ) -> Result<Vec<Value>, SchemaError> {
        if block.kind != "use" {
            return Ok(vec![self.block(block, stage)?]);
        }
        let resolved = self.resolve_call(block, stage)?;
        self.expand_call(block, resolved, parallel)
    }

    fn resolve_call(&mut self, block: &Block, stage: &str) -> Result<ResolvedCall, SchemaError> {
        let name = block.name.clone();
        if name.is_empty()
            || name.contains('/')
            || name.contains('\\')
            || name == "."
            || name == ".."
        {
            return Err(error(
                &self.file.path,
                block.line,
                stage,
                "invalid definition name",
            ));
        }
        let filename = format!("{name}.gremlin.md");
        let target = self.overlay.join("stages").join(&filename);
        if !target.is_file() {
            return Err(error(
                &self.file.path,
                block.line,
                stage,
                &format!(
                    "definition {name:?} not found; searched {}",
                    target.display()
                ),
            ));
        }
        let target = target
            .canonicalize()
            .map_err(|failure| error(&self.file.path, block.line, stage, &failure.to_string()))?;
        if self.stack.contains(&target) {
            let chain = self
                .stack
                .iter()
                .chain(std::iter::once(&target))
                .map(|path| path.display().to_string())
                .collect::<Vec<_>>()
                .join(" -> ");
            return Err(error(
                &self.file.path,
                block.line,
                stage,
                &format!("definition cycle: {chain}"),
            ));
        }
        let (_, header, document) = super::read_source(&target)?;
        let declarations = declarations::parse(&header, &target)?;
        let declared = declarations.keys().cloned().collect::<Vec<_>>().join(", ");
        let fail = |option: &str, message: &str| {
            error(
                &self.file.path,
                block.line,
                stage,
                &format!("option '{option}': {message}; declared options: {declared}"),
            )
        };
        let mut prepared = block.clone();
        let mut options = Map::new();
        if let Some(Content::Fence { label, text, .. }) =
            prepared.content.iter_mut().find(|node| !node.blank())
        {
            if label == "config" {
                let mut retained = Vec::new();
                for source in text.lines() {
                    if !source.starts_with("options.") {
                        retained.push(source.to_owned());
                        continue;
                    }
                    let (key, raw) = source
                        .split_once(": ")
                        .ok_or_else(|| fail(source, "expected key: value"))?;
                    let raw = raw.trim();
                    if raw.is_empty() {
                        return Err(fail(key, "requires a value; use \"\" for an empty string"));
                    }
                    let member = key.strip_prefix("options.").unwrap();
                    let name = member.strip_suffix("[]").unwrap_or(member);
                    let declaration = declarations
                        .get(name)
                        .ok_or_else(|| fail(name, "undeclared option"))?;
                    if key.ends_with("[]") != declaration.list {
                        return Err(fail(name, "list shape does not match declaration"));
                    }
                    let value = if let Some(context) = self.file.context.as_ref() {
                        settings::contextual_value(raw, declaration.ty, key, context)
                    } else {
                        settings::parse_value(raw, declaration.ty)
                    }
                    .map_err(|message| fail(name, &message))?;
                    if declaration.list {
                        let items = options
                            .entry(name)
                            .or_insert_with(|| json!([]))
                            .as_array_mut()
                            .unwrap();
                        match value {
                            Value::Array(values) => items.extend(values),
                            value => items.push(value),
                        }
                    } else if options.insert(name.into(), value).is_some() {
                        return Err(fail(name, "duplicate option"));
                    }
                    // Preserve line offsets in the remaining config.
                    retained.push(String::new());
                }
                *text = retained.join("\n");
            }
        }
        for (name, declaration) in &declarations {
            if !options.contains_key(name) {
                match &declaration.default {
                    Some(default) => {
                        options.insert(name.clone(), default.clone());
                    }
                    None => return Err(fail(name, "missing required option")),
                }
            }
        }
        // Bind references while still in the caller's lexical loop scope.
        for (name, value) in &mut options {
            let mut setting = Setting {
                key: format!("options.{name}"),
                value: value.clone(),
                line: block.line,
            };
            self.bind_setting(&mut setting, stage)?;
            *value = setting.value;
        }
        let mut call = self.block(&prepared, stage)?.as_object().unwrap().clone();
        call.insert("options".into(), Value::Object(options));
        Ok(ResolvedCall {
            name,
            target,
            settings: call,
            header,
            document,
            declarations,
        })
    }

    fn expand_call(
        &mut self,
        block: &Block,
        resolved: ResolvedCall,
        parallel: bool,
    ) -> Result<Vec<Value>, SchemaError> {
        let target = &resolved.target;
        let call = &resolved.settings;
        let call_path = self.file.path.clone();
        let context = Some(Context {
            options: call
                .get("options")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default(),
            prompt: call
                .get("prompt")
                .and_then(Value::as_array)
                .unwrap()
                .iter()
                .map(|value| value.as_str().unwrap().to_owned())
                .collect(),
        });
        let previous = std::mem::replace(
            &mut self.file,
            FileContext {
                path: target.clone(),
                context,
                prompt_origins: call
                    .get("__prompt_origins")
                    .cloned()
                    .and_then(|value| serde_json::from_value(value).ok())
                    .unwrap_or_default(),
            },
        );
        let call_source = super::Source {
            path: call_path.clone(),
            line: block.line,
            calls: self.references.calls(),
        };
        self.stack.push(target.clone());
        self.references.enter_call(&call_path, block.line);
        let result = self
            .expand_file(&resolved, block, parallel)
            .map(|mut stages| {
                for stage in &mut stages {
                    if stage.get("__source").is_none() {
                        stage["__source"] = json!(call_source);
                    }
                }
                stages
            });
        self.stack.pop();
        self.references.leave_call();
        self.file = previous;
        result.map_err(|failure| {
            SchemaError::Generic(format!(
                "{failure} (used from {}:{})",
                call_path.display(),
                block.line
            ))
        })
    }

    fn expand_file(
        &mut self,
        resolved: &ResolvedCall,
        block: &Block,
        parallel: bool,
    ) -> Result<Vec<Value>, SchemaError> {
        declarations::check_usage(&resolved.document, &resolved.declarations, &resolved.target)?;
        self.prepare_recipe_header(&resolved.header, block)?;
        let mut stages = self.expand_body(&resolved.document, resolved)?;
        if let Some(skip) = resolved.settings.get("skip_if_exists") {
            if stages.len() != 1 {
                return Err(self.call_error(
                    block,
                    "skip-if-exists requires a recipe with exactly one expanded stage; put the call in a sequence with the guard",
                ));
            }
            stages[0]["skip_if_exists"] = skip.clone();
        }
        super::translate::push_hooks(&mut stages, &resolved.settings)?;
        Ok(finish_call(stages, resolved, parallel))
    }

    fn prepare_recipe_header(
        &mut self,
        header_text: &str,
        block: &Block,
    ) -> Result<(), SchemaError> {
        self.check_requirements(header_text, block)?;
        let mut header = selected_header(header_text, &self.file.path, None, |key| {
            key != "required-prompt" && !key.starts_with("options.")
        })?;
        if !header.iter().any(|entry| entry.key == "description") {
            header.push(Setting {
                key: "description".into(),
                value: json!(""),
                line: 2,
            });
        }
        self.header(header)?;
        Ok(())
    }

    fn check_requirements(&self, header_text: &str, block: &Block) -> Result<(), SchemaError> {
        let target = &self.file.path;
        let requirements =
            selected_header(header_text, target, None, |key| key == "required-prompt")?;
        for entry in requirements {
            match entry.key.as_str() {
                "required-prompt"
                    if entry.value == true
                        && self
                            .file
                            .context
                            .as_ref()
                            .is_some_and(|ctx| ctx.prompt.is_empty()) =>
                {
                    return Err(self.call_error(block, "missing required prompt"));
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn expand_body(
        &mut self,
        document: &Document,
        resolved: &ResolvedCall,
    ) -> Result<Vec<Value>, SchemaError> {
        let target = &resolved.target;
        let mut stages = Vec::new();
        self.documentation(&document.preamble, "", &[])?;
        for child in &document.blocks {
            if matches!(child.kind.as_str(), "bootstrap" | "land") {
                return Err(error(
                    target,
                    child.line,
                    &child.name,
                    "recipes cannot contain bootstrap or land",
                ));
            }
            stages.extend(self.expand(child, &child.name, false)?);
        }
        if stages.is_empty() {
            return Err(error(
                target,
                1,
                "",
                "recipe needs at least one stage block",
            ));
        }
        Ok(stages)
    }
}

fn finish_call(mut stages: Vec<Value>, resolved: &ResolvedCall, parallel: bool) -> Vec<Value> {
    for stage in &mut stages {
        let stage = stage.as_object_mut().unwrap();
        for key in ["model", "task-models"] {
            if !stage.contains_key(key) {
                if let Some(value) = resolved.settings.get(key) {
                    stage.insert(key.into(), value.clone());
                }
            }
        }
    }
    if parallel && stages.len() > 1 {
        vec![json!({
            "type": "sequence",
            "name": resolved.name,
            "__explicit_name": true,
            "body": stages,
        })]
    } else {
        stages
    }
}
