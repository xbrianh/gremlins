//! Launch-time model resolution: every agent stage gets its final model and
//! task models, so a run's snapshot alone decides what each agent uses.
use indexmap::IndexMap;

use crate::config::{merge_task_models_runtime, StageModels};
use crate::model_uri::ModelURI;
use crate::stage_spec::node::StageSpec;

use super::{DefinitionError, StaticDefinition};

type TaskModels = Option<IndexMap<String, String>>;

impl StaticDefinition {
    /// Give each agent its model: its own, else its nearest enclosing
    /// composite's, else the first settings stage rule, else the default. Task
    /// models layer the defaults, the agent's own and the enclosing composites'.
    /// Composites keep no model of their own afterwards.
    pub fn resolve_models(&mut self, rules: &StageModels) -> Result<(), DefinitionError> {
        let scope = Scope {
            rules,
            default_model: self.default_model.clone(),
            default_task_models: self.default_task_models.clone(),
        };
        for stage in &mut self.stages {
            scope.resolve(stage, None, None)?;
        }
        Ok(())
    }
}

struct Scope<'a> {
    rules: &'a StageModels,
    default_model: Option<ModelURI>,
    default_task_models: TaskModels,
}

impl Scope<'_> {
    fn resolve(
        &self,
        stage: &mut StageSpec,
        enclosing: Option<&ModelURI>,
        enclosing_tasks: Option<&IndexMap<String, String>>,
    ) -> Result<(), DefinitionError> {
        match stage {
            StageSpec::Agent {
                stage,
                model,
                task_models,
                ..
            } => {
                if model.is_none() {
                    *model = self.model_for(&stage.name, enclosing)?;
                }
                *task_models = merge_task_models_runtime(
                    self.default_task_models.as_ref(),
                    enclosing_tasks,
                    task_models.as_ref(),
                );
            }
            StageSpec::Exec { .. } => {}
            StageSpec::Sequence {
                model,
                task_models,
                body,
                ..
            }
            | StageSpec::Parallel {
                model,
                task_models,
                body,
                ..
            } => {
                let inner = model.take().or_else(|| enclosing.cloned());
                let tasks =
                    merge_task_models_runtime(None, enclosing_tasks, task_models.take().as_ref());
                for child in body {
                    self.resolve(child, inner.as_ref(), tasks.as_ref())?;
                }
            }
        }
        Ok(())
    }

    fn model_for(
        &self,
        name: &str,
        enclosing: Option<&ModelURI>,
    ) -> Result<Option<ModelURI>, DefinitionError> {
        if let Some(model) = enclosing {
            return Ok(Some(model.clone()));
        }
        match self.rules.lookup(name) {
            Some(spec) => ModelURI::parse(spec)
                .map(Some)
                .map_err(|error| DefinitionError::Message(format!("stage {name}: {error}"))),
            None => Ok(self.default_model.clone()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builders::agent::AgentBuilder;
    use crate::builders::composite::{ParallelBuilder, SequenceBuilder};
    use crate::config::Config;
    use crate::test_support::Sandbox;

    const SETTINGS: &str = r#"default-model-by-stage:
  global: openai/global
  plan: openai/global-plan
  plan-*: openai/global-prefix
  draft-*: openai/global-prefix
model-profiles:
  deep:
    model: openai/deep
    model-by-stage:
      plan: openai/profile-plan
      plan-*: openai/profile-prefix
      plan-stage: openai/profile-exact
"#;

    fn uri(spec: &str) -> ModelURI {
        ModelURI::parse(spec).unwrap()
    }

    fn tasks(pairs: &[(&str, &str)]) -> IndexMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn agent(name: &str, model: Option<&str>, task_models: &[(&str, &str)]) -> StageSpec {
        let mut builder = AgentBuilder::new(name).prompt("hi");
        if let Some(model) = model {
            builder = builder.model(uri(model));
        }
        if !task_models.is_empty() {
            builder = builder.task_models(tasks(task_models));
        }
        builder.build().unwrap()
    }

    fn resolved(
        stages: Vec<StageSpec>,
        launch: Option<&str>,
    ) -> Vec<(String, String, IndexMap<String, String>)> {
        let _sandbox = Sandbox::with_config(Some(SETTINGS));
        let mut definition = StaticDefinition::stub();
        definition.stages = stages;
        definition.default_model = Some(uri("openai/default"));
        definition.default_task_models = Some(tasks(&[("Scout", "openai/default-scout")]));
        definition
            .resolve_models(&Config::load().unwrap().stage_models(launch))
            .unwrap();
        let mut agents = Vec::new();
        collect(&definition.stages, &mut agents);
        agents
    }

    fn collect(stages: &[StageSpec], out: &mut Vec<(String, String, IndexMap<String, String>)>) {
        for stage in stages {
            match stage {
                StageSpec::Agent {
                    stage,
                    model,
                    task_models,
                    ..
                } => out.push((
                    stage.name.clone(),
                    model.as_ref().unwrap().to_string(),
                    task_models.clone().unwrap_or_default(),
                )),
                StageSpec::Sequence {
                    model,
                    task_models,
                    body,
                    ..
                }
                | StageSpec::Parallel {
                    model,
                    task_models,
                    body,
                    ..
                } => {
                    assert!(model.is_none() && task_models.is_none());
                    collect(body, out);
                }
                StageSpec::Exec { .. } => {}
            }
        }
    }

    fn sequence(
        name: &str,
        model: Option<&str>,
        task_models: &[(&str, &str)],
        body: Vec<StageSpec>,
    ) -> StageSpec {
        let mut builder = SequenceBuilder::new(name).stages(body);
        if let Some(model) = model {
            builder = builder.model(uri(model));
        }
        if !task_models.is_empty() {
            builder = builder.task_models(tasks(task_models));
        }
        builder.build().unwrap()
    }

    fn pipeline() -> Vec<StageSpec> {
        let fanout = ParallelBuilder::new("fanout")
            .model(uri("openai/fanout"))
            .stage(agent("plan", None, &[]))
            .build()
            .unwrap();
        let own_tasks = [
            ("Scout", "openai/own-scout"),
            ("Explore", "openai/own-explore"),
        ];
        vec![
            agent("plan", Some("openai/own"), &[]),
            agent("global", None, &[]),
            agent("review", None, &[]),
            agent("plan-stage", None, &[]),
            agent("plan-work", None, &[]),
            agent("draft-x", None, &[]),
            sequence(
                "outer",
                Some("openai/outer"),
                &[("Scout", "openai/outer-scout")],
                vec![
                    agent("plan", None, &own_tasks),
                    sequence(
                        "inner",
                        Some("openai/inner"),
                        &[],
                        vec![agent("plan", None, &[])],
                    ),
                    fanout,
                ],
            ),
        ]
    }

    #[test]
    fn agents_get_final_models_at_launch() {
        let default_scout = tasks(&[("Scout", "openai/default-scout")]);
        let outer_scout = tasks(&[("Scout", "openai/outer-scout")]);
        let merged = tasks(&[
            ("Scout", "openai/outer-scout"),
            ("Explore", "openai/own-explore"),
        ]);
        for (launch, plan_stage, plan_work) in [
            (None, "openai/global-prefix", "openai/global-prefix"),
            (
                Some("profile/deep"),
                "openai/profile-exact",
                "openai/profile-prefix",
            ),
        ] {
            let expected: Vec<_> = [
                ("plan", "openai/own", &default_scout),
                ("global", "openai/global", &default_scout),
                ("review", "openai/default", &default_scout),
                ("plan-stage", plan_stage, &default_scout),
                ("plan-work", plan_work, &default_scout),
                ("draft-x", "openai/global-prefix", &default_scout),
                ("plan", "openai/outer", &merged),
                ("plan", "openai/inner", &outer_scout),
                ("plan", "openai/fanout", &outer_scout),
            ]
            .into_iter()
            .map(|(name, model, tasks)| (name.to_string(), uri(model).to_string(), tasks.clone()))
            .collect();
            assert_eq!(resolved(pipeline(), launch), expected, "launch {launch:?}");
        }
    }
}
