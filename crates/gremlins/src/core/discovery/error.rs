use std::path::PathBuf;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum DiscoveryError {
    #[error("gremlin definition directory {path} does not contain GREMLIN.md")]
    MarkdownDirectory { path: PathBuf },

    #[error("gremlin definition {name:?} not found; available: {available}")]
    Name { name: String, available: String },

    #[error("gremlin definition file not found: {path}")]
    File { path: PathBuf },

    #[error("gremlin definition {path:?} uses a legacy YAML extension; rename it to .json5")]
    LegacyYaml { path: PathBuf },

    #[error("gremlin definition {name:?} not found in {dirs}")]
    Path { name: String, dirs: String },
}
