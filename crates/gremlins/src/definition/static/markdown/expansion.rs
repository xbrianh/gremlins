use std::path::Path;

use serde_json::{json, Map, Value};

use super::blocks::Block;
use super::placeholders::Context;
use super::settings::{self, Setting};
use super::translate::{apply_setting, blank, error, prompt_body, put, FileContext, Translator};
use crate::schemas::error::SchemaError;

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
        let include = block.kind == "include";
        let mut call = if include {
            Map::new()
        } else {
            self.block(block, stage)?.as_object().unwrap().clone()
        };
        let name = if include {
            if !block.explicit_name {
                return Err(error(
                    &self.path,
                    block.line,
                    stage,
                    "include requires a pipeline name",
                ));
            }
            if block.content.iter().any(|node| !blank(node)) {
                return Err(error(
                    &self.path,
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
                        &self.path,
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
                &self.path,
                block.line,
                stage,
                "invalid definition name",
            ));
        }
        let directory = if include {
            self.overlay.join(&name)
        } else {
            self.overlay.join("stages").join(&name)
        };
        let target = directory.join("GREMLIN.md");
        if !target.is_file() {
            return Err(error(
                &self.path,
                block.line,
                stage,
                &format!(
                    "definition {name:?} not found; searched {}",
                    directory.display()
                ),
            ));
        }
        let target = target
            .canonicalize()
            .map_err(|failure| error(&self.path, block.line, stage, &failure.to_string()))?;
        if self.stack.contains(&target) {
            let chain = self
                .stack
                .iter()
                .chain(std::iter::once(&target))
                .map(|path| path.display().to_string())
                .collect::<Vec<_>>()
                .join(" -> ");
            return Err(error(
                &self.path,
                block.line,
                stage,
                &format!("definition cycle: {chain}"),
            ));
        }
        let call_path = self.path.clone();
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
                directory: target.parent().unwrap().to_path_buf(),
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
            calls: self.references.calls.clone(),
        };
        self.stack.push(target.clone());
        self.references.calls.push(format!(
            " (used from {}:{})",
            call_path.display(),
            block.line
        ));
        let result = self
            .expand_file(&target, &name, block, &call, include, parallel)
            .map(|mut stages| {
                for stage in &mut stages {
                    if stage.get("__source").is_none() {
                        stage["__source"] = json!(call_source);
                    }
                }
                stages
            });
        self.stack.pop();
        self.references.calls.pop();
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
        target: &Path,
        name: &str,
        block: &Block,
        call: &Map<String, Value>,
        include: bool,
        parallel: bool,
    ) -> Result<Vec<Value>, SchemaError> {
        let (_, header_text, document) = super::read_source(target)?;
        let mut wrapper = Map::new();
        let mut flattened = false;
        let mut entered_loop = false;
        // Includes consume only the body: even malformed or unresolved header settings
        // must not be interpreted in the caller's context.
        if !include {
            let header_text = self.substitute(&header_text);
            let select = |predicate: fn(&str) -> bool| {
                header_text
                    .lines()
                    .map(|line| {
                        let key = line
                            .split_once(':')
                            .map(|(key, _)| key.trim())
                            .unwrap_or(line.trim());
                        if predicate(key) {
                            line
                        } else {
                            ""
                        }
                    })
                    .collect::<Vec<_>>()
                    .join("\n")
            };
            let flatten_text = select(|key| key == "flatten-into-parent");
            flattened = settings::parse_with_context(
                &flatten_text,
                2,
                "recipe-header",
                target,
                "",
                self.context.as_ref(),
            )?
            .iter()
            .any(|entry| entry.value == true);
            // Boundary artifacts are options only for flattened calls. Resolve the
            // flatten flag before adding them, then check requirements before any
            // other header setting can depend on those required values.
            if flattened {
                if let Some(interpolation) = call.get("interpolation") {
                    for group in ["inputs", "outputs"] {
                        if let Some(values) = interpolation.get(group).and_then(Value::as_object) {
                            self.context
                                .as_mut()
                                .unwrap()
                                .options
                                .extend(values.clone());
                        }
                    }
                }
            }
            let requirements_text =
                select(|key| matches!(key, "required-options[]" | "required-prompt"));
            let requirements = settings::parse_with_context(
                &requirements_text,
                2,
                "recipe-header",
                target,
                "",
                self.context.as_ref(),
            )?;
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
                                .context
                                .as_ref()
                                .is_some_and(|ctx| ctx.prompt.is_empty()) =>
                    {
                        return Err(self.call_error(block, "missing required prompt"));
                    }
                    _ => {}
                }
            }
            let rest_text = select(|key| {
                !matches!(
                    key,
                    "flatten-into-parent" | "required-options[]" | "required-prompt"
                )
            });
            let header = settings::parse_with_context(
                &rest_text,
                2,
                "recipe-header",
                target,
                "",
                self.context.as_ref(),
            )?;
            if flattened && call.contains_key("skip_if_exists") {
                return Err(self.call_error(block, "flattened use cannot set skip-if-exists"));
            }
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
            if let Some(entry) = header.iter().find(|entry| entry.key == "max-iterations") {
                wrapper.insert("max-iterations".into(), entry.value.clone());
            }
            entered_loop = self.enter_loop(&mut wrapper);
            for mut entry in header {
                self.bind_setting(&mut entry, "")?;
                match entry.key.as_str() {
                    "name" if entry.value.as_str() != Some(name) => {
                        return Err(error(
                            &self.path,
                            entry.line,
                            "",
                            "name must match the directory name",
                        ));
                    }
                    "model" | "max-iterations" | "interval" | "skip-if-exists" => {
                        if flattened {
                            return Err(error(&self.path, entry.line, "", "flatten-into-parent cannot be combined with wrapping sequence settings"));
                        }
                        apply_setting(&mut wrapper, entry);
                    }
                    key if key.starts_with("task-models.") => {
                        if flattened {
                            return Err(error(&self.path, entry.line, "", "flatten-into-parent cannot be combined with wrapping sequence settings"));
                        }
                        apply_setting(&mut wrapper, entry);
                    }
                    _ => {}
                }
            }
        }
        if !include && document.blocks.is_empty() {
            return Err(error(
                &self.path,
                1,
                "",
                "recipe needs at least one stage block",
            ));
        }
        let mut stages = Vec::new();
        if include && document.blocks.is_empty() {
            let content = document.preamble.iter().collect::<Vec<_>>();
            let body = prompt_body(&content, target, "agent")?;
            if body.trim().is_empty() {
                return Err(error(target, 1, "", "the body must not be empty"));
            }
            stages.push(
                json!({"type": "agent", "name": "agent", "prompt": [self.substitute(&body)], "__source": self.source(1), "__prompt_origins": [super::PromptOrigin::Inline(self.source(1))]}),
            );
        } else {
            self.documentation(&document.preamble, "", &[])?;
        }
        for child in document.blocks {
            if matches!(child.kind.as_str(), "bootstrap" | "land") {
                if !include {
                    return Err(error(
                        &self.path,
                        child.line,
                        &child.name,
                        "recipes cannot contain bootstrap or land",
                    ));
                }
                continue;
            }
            stages.extend(self.expand(&child, &child.name, false)?);
        }
        if !include {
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
        if entered_loop {
            self.references.scope.pop();
        }
        if (!include && !flattened) || (parallel && stages.len() > 1) {
            wrapper.insert("type".into(), json!("sequence"));
            wrapper.insert(
                "name".into(),
                json!(if block.explicit_name {
                    &block.name
                } else {
                    name
                }),
            );
            wrapper.insert("__explicit_name".into(), json!(block.explicit_name));
            wrapper.insert("body".into(), json!(stages));
            Ok(vec![Value::Object(wrapper)])
        } else {
            Ok(stages)
        }
    }
}
