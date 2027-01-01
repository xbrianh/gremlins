use std::collections::BTreeSet;
use std::path::Path;

use crate::contracts::StateError;

pub(crate) const STORAGE_NAME: &str = ".labels..";
const MAX_LABELS: usize = 15;

/// A validated opaque namespace tag: 1–40 ASCII lowercase letters, digits, `-` or `_`.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct Label(String);

impl Label {
    pub fn new(value: impl Into<String>) -> Result<Self, StateError> {
        let value = value.into();
        if value.is_empty()
            || value.len() > 40
            || !value.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_')
            })
        {
            return Err(StateError::Other(format!("invalid label {value:?}")));
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for Label {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

pub(crate) fn validate(labels: &[Label]) -> Result<BTreeSet<Label>, StateError> {
    let labels: BTreeSet<_> = labels.iter().cloned().collect();
    if labels.len() > MAX_LABELS {
        return Err(StateError::Other(
            "a key may carry at most 15 labels".into(),
        ));
    }
    Ok(labels)
}

pub(crate) fn read(root: &Path) -> Result<Vec<Label>, StateError> {
    let bytes = match std::fs::read(root.join(STORAGE_NAME)) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let values: Vec<String> = serde_json::from_slice(&bytes)?;
    let labels = values
        .into_iter()
        .map(Label::new)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(validate(&labels)?.into_iter().collect())
}

pub(crate) fn write(root: &Path, labels: &[Label]) -> Result<(), StateError> {
    let labels = validate(labels)?;
    let values: Vec<_> = labels.iter().map(Label::as_str).collect();
    crate::durable::durable_replace(&root.join(STORAGE_NAME), &serde_json::to_vec(&values)?)
}
