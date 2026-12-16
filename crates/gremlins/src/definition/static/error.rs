use std::fmt;

use crate::schemas::error::SchemaError;

#[derive(Debug)]
pub(crate) struct StageError {
    pub path: Option<String>,
    pub error: SchemaError,
}

impl From<SchemaError> for StageError {
    fn from(error: SchemaError) -> Self {
        Self { path: None, error }
    }
}

impl StageError {
    pub(crate) fn in_stage(self, name: &str) -> Self {
        Self {
            path: Some(match self.path {
                Some(path) => format!("{name}.{path}"),
                None => name.to_owned(),
            }),
            error: self.error,
        }
    }
}

impl fmt::Display for StageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.error, f)
    }
}
