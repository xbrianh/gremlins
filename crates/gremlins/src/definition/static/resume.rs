use serde_json::Value;

use crate::stage_spec::node::StageSpec;

pub(crate) fn validate_resume_cursor(stages: &[StageSpec], cursor: &Value) -> Result<(), String> {
    let stage = stages
        .iter()
        .find(|stage| Some(stage.name()) == cursor["name"].as_str())
        .ok_or("resume cursor names an unknown stage")?;
    validate_frame(stage, cursor)
}

fn validate_frame(stage: &StageSpec, frame: &Value) -> Result<(), String> {
    let kind = match stage {
        StageSpec::Agent { .. } => "agent",
        StageSpec::Exec { .. } => "exec",
        StageSpec::Sequence { .. } => "sequence",
        StageSpec::Parallel { .. } => "parallel",
    };
    if frame["name"].as_str() != Some(stage.name())
        || frame["type"].as_str() != Some(kind)
        || frame["done"].as_bool().is_none()
    {
        return Err("invalid or unrunnable resume cursor".into());
    }
    if frame["done"] == true && frame.get("child").is_some() {
        return Err("completed cursor still has a pending child".into());
    }
    if let StageSpec::Sequence {
        body,
        max_iterations,
        ..
    } = stage
    {
        let iteration = frame["iteration"]
            .as_u64()
            .ok_or("invalid cursor iteration")?;
        let index = frame["child_index"]
            .as_u64()
            .ok_or("invalid cursor child index")? as usize;
        if iteration == 0 || iteration > u64::from((*max_iterations).max(1)) || index > body.len() {
            return Err("resume cursor is outside sequence bounds".into());
        }
        if let Some(child) = frame.get("child") {
            if child["done"] == true {
                return Err("completed sequence child was not advanced".into());
            }
            validate_frame(
                body.get(index)
                    .ok_or("cursor child past sequence boundary")?,
                child,
            )?;
        }
    } else if frame.get("child").is_some() {
        return Err("unexpected cursor child".into());
    }
    Ok(())
}
