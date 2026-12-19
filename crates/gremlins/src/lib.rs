#![deny(unreachable_pub)]
#![allow(clippy::double_must_use)]
pub mod artifacts;
pub mod builders;
pub mod clients;
pub mod config;
pub(crate) mod conversation;
pub mod core;
pub mod definition;
pub mod events;
pub mod executor;
pub(crate) mod interpolation;
pub use executor::state::contracts::StreamReader;
pub use gremlins_landscape as landscape;
pub use gremlins_magic_bus as magic_bus;
pub mod log_record;
pub mod model_uri;
pub mod prelude;
pub mod run_identity;
pub mod schemas;
pub mod skills;
pub mod stage_spec;
pub(crate) mod task_kind;
mod tool_catalog;
pub mod usage;
pub mod usage_record;

/// Build version shared by CLI and daemon.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

#[cfg(test)]
mod test_support;

#[cfg(feature = "store-test-support")]
#[doc(hidden)]
pub mod store_test_support;
