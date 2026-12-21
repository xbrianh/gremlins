use std::{collections::HashMap, path::PathBuf};

use super::{command_streams::CommandStreams, BackgroundCommands};

/// Everything needed to run a shell command, independent of an agent loop.
#[derive(Clone)]
pub(crate) struct CommandContext {
    pub(crate) cwd: Option<PathBuf>,
    pub(crate) base_env: Option<HashMap<String, String>>,
    pub(crate) extra_env: Option<HashMap<String, String>>,
    pub(crate) command_streams: Option<CommandStreams>,
    pub(crate) background_commands: Option<BackgroundCommands>,
    pub(crate) max_tool_output_bytes: u64,
}

impl CommandContext {
    /// Commands that cannot continue in the background get more time to finish.
    pub(crate) fn default_timeout_secs(&self) -> u64 {
        if self.background_commands.is_some() {
            120
        } else {
            600
        }
    }
}
