//! Builder API for constructing [`GremlinDefinition`] and stage trees
//! ergonomically from Rust code.
//!
//! # Quick start
//!
//! ```ignore
//! use gremlins::builders::*;
//!
//! let def = DefinitionBuilder::new("demo", "xai/grok-4")
//!     .stage(
//!         AgentBuilder::new("plan")
//!             .prompt("write the plan to {plan}")
//!             .output("plan", output("artifact://plan.md"))
//!             .build()
//!             .unwrap(),
//!     )
//!     .stage(
//!         ExecBuilder::new("run")
//!             .cmd("cat {plan}")
//!             .interpolate("plan", content("artifact://plan.md"))
//!             .build()
//!             .unwrap(),
//!     )
//!     .build()
//!     .unwrap();
//! ```

/// Check for a runtime `{KEY}` reference, excluding shell `${KEY}` references.
/// Runtime references accept either hyphens or underscores in key names.
pub(crate) fn key_referenced_in_text(key: &str, text: &str) -> bool {
    use crate::interpolation::{is_shell_reference, resolve_key, VAR_SUB_RE};

    let name = key.to_owned();
    VAR_SUB_RE.captures_iter(text).any(|captures| {
        !is_shell_reference(text, captures.get(0).unwrap().start())
            && resolve_key(&captures[1], std::iter::once(&name)).is_some()
    })
}

pub mod agent;
pub mod artifacts;
pub mod composite;
pub mod definition;
pub mod exec;
// Re-export everything at the module root
pub use crate::stage_spec::done_check::{DoneCheck, DoneContext, DoneOutput, DoneVerdict};
pub use agent::AgentBuilder;
pub use artifacts::{content, output, InterpolationValue, OutputTarget};
pub use composite::{ParallelBuilder, SequenceBuilder};
pub use definition::{BootstrapBuilder, DefinitionBuilder, LandBuilder};
pub use exec::ExecBuilder;
