use std::path::{Path, PathBuf};

use serde_json::{json, Map, Value};

use super::blocks::{Block, Document};
use super::placeholders::Context;
use super::settings::{self, Setting};
use super::translate::{apply_setting, error, prompt_body, put, FileContext, Translator};
use crate::schemas::error::SchemaError;

struct ResolvedCall {
    name: String,
    target: PathBuf,
    settings: Map<String, Value>,
    include: bool,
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

fn wrapping_setting(key: &str) -> bool {
    matches!(
        key,
        "model" | "max-iterations" | "interval" | "skip-if-exists"
    ) || key.starts_with("task-models.")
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
        if !matches!(block.kind.as_str(), "use" | "include") {
            return Ok(vec![self.block(block, stage)?]);
        }
        let resolved = self.resolve_call(block, stage)?;
        self.expand_call(block, resolved, parallel)
    }

    fn resolve_call(&mut self, block: &Block, stage: &str) -> Result<ResolvedCall, SchemaError> {
        let include = block.kind == "include";
        let mut call = if include {
            Map::new()
        } else {
            self.block(block, stage)?.as_object().unwrap().clone()
        };
        let name = if include {
            if !block.explicit_name {
                return Err(error(
                    &self.file.path,
                    block.line,
                    stage,
                    "include requires a pipeline name",
                ));
            }
            if block.content.iter().any(|node| !node.blank()) {
                return Err(error(
                    &self.file.path,
                    block.line,
                    stage,
                    "include takes no config or body",
                ));
            }
            block.name.clone()
        } else {
            call.remove("definition")
                .and_then(|value| value.as_str().map(str::to_owned))
                .or_else(|| block.explicit_name.then(|| block.name.clone()))
                .ok_or_else(|| {
                    error(
                        &self.file.path,
                        block.line,
                        stage,
                        "use requires a name or definition",
                    )
                })?
        };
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
        let target = if include {
            self.overlay.join(&filename)
        } else {
            self.overlay.join("stages").join(&filename)
        };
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
        Ok(ResolvedCall {
            name,
            target,
            settings: call,
            include,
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
        let include = resolved.include;
        let call_path = self.file.path.clone();
        let context = if include {
            None
        } else {
            Some(Context {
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
            })
        };
        let previous = std::mem::replace(
            &mut self.file,
            FileContext {
                path: target.clone(),
                context,
                prompt_origins: call
                    .get("__prompt_origins")
                    .cloned()
                    .map(serde_json::from_value)
                    .transpose()
                    .ok()
                    .flatten()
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
        let (_, header_text, document) = super::read_source(&resolved.target)?;
        // Includes deliberately ignore even malformed recipe headers.
        let (wrapper, flattened) = if resolved.include {
            (Map::new(), false)
        } else {
            self.prepare_recipe_header(&header_text, resolved, block)?
        };
        let stages = self.expand_body(document, resolved)?;
        self.references.leave_loop(&wrapper);
        Ok(finish_call(
            stages, wrapper, resolved, block, flattened, parallel,
        ))
    }

    /// Returns the settings for a wrapping sequence, and whether the recipe is flattened.
    fn prepare_recipe_header(
        &mut self,
        header_text: &str,
        resolved: &ResolvedCall,
        block: &Block,
    ) -> Result<(Map<String, Value>, bool), SchemaError> {
        let target = self.file.path.clone();
        let call = &resolved.settings;
        let flattened = selected_header(header_text, &target, self.file.context.as_ref(), |key| {
            key == "flatten-into-parent"
        })?
        .iter()
        .any(|entry| entry.value == true);
        self.check_requirements(header_text, block)?;
        // Requirements apply to caller options, not boundary bindings.
        if flattened {
            if let Some(interpolation) = call.get("interpolation") {
                for group in ["outputs", "inputs"] {
                    if let Some(values) = interpolation.get(group).and_then(Value::as_object) {
                        self.file
                            .context
                            .as_mut()
                            .unwrap()
                            .options
                            .extend(values.clone());
                    }
                }
            }
        }
        let header = selected_header(header_text, &target, self.file.context.as_ref(), |key| {
            !matches!(
                key,
                "flatten-into-parent" | "required-options[]" | "required-prompt"
            )
        })?;
        if flattened && call.contains_key("skip_if_exists") {
            return Err(self.call_error(block, "flattened use cannot set skip-if-exists"));
        }
        let wrapper = self.recipe_wrapper(header, &resolved.name, flattened)?;
        Ok((wrapper, flattened))
    }

    fn check_requirements(&self, header_text: &str, block: &Block) -> Result<(), SchemaError> {
        let target = &self.file.path;
        let requirements =
            selected_header(header_text, target, self.file.context.as_ref(), |key| {
                matches!(key, "required-options[]" | "required-prompt")
            })?;
        for entry in requirements {
            match entry.key.as_str() {
                "required-options[]" => {
                    let options = match &entry.value {
                        Value::Array(values) => values.as_slice(),
                        value => std::slice::from_ref(value),
                    };
                    for option in options {
                        let option = option.as_str().ok_or_else(|| {
                            error(
                                target,
                                entry.line,
                                "",
                                "required-options[] entries must be strings",
                            )
                        })?;
                        if self
                            .file
                            .context
                            .as_ref()
                            .and_then(|ctx| ctx.options.get(option))
                            .is_none_or(|value| {
                                value.is_null()
                                    || value.as_str() == Some("")
                                    || value.as_array().is_some_and(Vec::is_empty)
                            })
                        {
                            return Err(self.call_error(
                                block,
                                &format!("missing required option {option:?}"),
                            ));
                        }
                    }
                }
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

    fn recipe_wrapper(
        &mut self,
        header: Vec<Setting>,
        name: &str,
        flattened: bool,
    ) -> Result<Map<String, Value>, SchemaError> {
        let mut common = header
            .iter()
            .filter(|entry| {
                matches!(entry.key.as_str(), "name" | "description")
                    || entry.key.starts_with("metadata.")
            })
            .map(|entry| Setting {
                key: entry.key.clone(),
                value: entry.value.clone(),
                line: entry.line,
            })
            .collect::<Vec<_>>();
        if !common.iter().any(|entry| entry.key == "description") {
            common.push(Setting {
                key: "description".into(),
                value: json!(""),
                line: 2,
            });
        }
        self.header(common)?;
        let mut wrapper = Map::new();
        if let Some(entry) = header.iter().find(|entry| entry.key == "max-iterations") {
            wrapper.insert("max-iterations".into(), entry.value.clone());
        }
        self.references.enter_loop(&mut wrapper);
        for mut entry in header {
            self.bind_setting(&mut entry, "")?;
            match entry.key.as_str() {
                "name" if entry.value.as_str() != Some(name) => {
                    return Err(error(
                        &self.file.path,
                        entry.line,
                        "",
                        "name must match the file name",
                    ));
                }
                key if wrapping_setting(key) => {
                    if flattened {
                        return Err(error(&self.file.path, entry.line, "", "flatten-into-parent cannot be combined with wrapping sequence settings"));
                    }
                    apply_setting(&mut wrapper, entry);
                }
                _ => {}
            }
        }
        Ok(wrapper)
    }

    fn expand_body(
        &mut self,
        document: Document,
        resolved: &ResolvedCall,
    ) -> Result<Vec<Value>, SchemaError> {
        let target = &resolved.target;
        let include = resolved.include;
        let mut stages = Vec::new();
        if include && document.blocks.is_empty() {
            let content = document.preamble.iter().collect::<Vec<_>>();
            let body = prompt_body(&content, target, "agent")?;
            if body.trim().is_empty() {
                return Err(error(target, 1, "", "the body must not be empty"));
            }
            stages.push(
                json!({"type": "agent", "name": "agent", "prompt": [body], "__source": self.source(1), "__prompt_origins": [super::PromptOrigin::Inline(self.source(1))]}),
            );
        } else {
            self.documentation(&document.preamble, "", &[])?;
        }
        for child in document.blocks {
            if matches!(child.kind.as_str(), "bootstrap" | "land") {
                if !include {
                    return Err(error(
                        target,
                        child.line,
                        &child.name,
                        "recipes cannot contain bootstrap or land",
                    ));
                }
                continue;
            }
            stages.extend(self.expand(&child, &child.name, false)?);
        }
        if !include && stages.is_empty() {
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

/// Apply the call to the expanded stages, and wrap them when they must stay together.
fn finish_call(
    mut stages: Vec<Value>,
    mut wrapper: Map<String, Value>,
    resolved: &ResolvedCall,
    block: &Block,
    flattened: bool,
    parallel: bool,
) -> Vec<Value> {
    let call = &resolved.settings;
    if !resolved.include {
        if flattened {
            if let Some(first) = stages.first_mut().and_then(Value::as_object_mut) {
                if block.explicit_name {
                    first.insert("name".into(), json!(block.name));
                    first.insert("__explicit_name".into(), json!(true));
                }
                for key in ["model", "task-models"] {
                    if let Some(value) = call.get(key) {
                        first.insert(key.into(), value.clone());
                    }
                }
            }
        } else {
            for key in ["model", "task-models", "skip_if_exists"] {
                if let Some(value) = call.get(key) {
                    wrapper.insert(key.into(), value.clone());
                }
            }
            for (group, index) in [("inputs", 0), ("outputs", stages.len().saturating_sub(1))] {
                if let Some(values) = call
                    .get("interpolation")
                    .and_then(|value| value.get(group))
                    .and_then(Value::as_object)
                {
                    for (key, value) in values {
                        put(
                            stages[index].as_object_mut().unwrap(),
                            &["interpolation", group, key],
                            value.clone(),
                        );
                    }
                }
            }
        }
    }
    if (!resolved.include && !flattened) || (parallel && stages.len() > 1) {
        wrapper.insert("type".into(), json!("sequence"));
        wrapper.insert(
            "name".into(),
            json!(if block.explicit_name {
                &block.name
            } else {
                &resolved.name
            }),
        );
        wrapper.insert("__explicit_name".into(), json!(block.explicit_name));
        wrapper.insert("body".into(), json!(stages));
        vec![Value::Object(wrapper)]
    } else {
        stages
    }
}
