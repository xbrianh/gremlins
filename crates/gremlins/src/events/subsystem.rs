//! Fixed daemon subsystem names and Rust log-target classification.

/// A daemon logging subsystem, independent of run-scoped producer identities.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Subsystem {
    Chat,
    Supervisor,
    Executor,
    Agent,
    Client,
    Conversation,
    Config,
    Artifacts,
    Proc,
    Landscape,
    Other,
}

impl Subsystem {
    /// The stable value used in a `d:<subsystem>` correlation identifier.
    pub fn name(self) -> &'static str {
        match self {
            Self::Chat => "chat",
            Self::Supervisor => "supervisor",
            Self::Executor => "executor",
            Self::Agent => "agent",
            Self::Client => "client",
            Self::Conversation => "conversation",
            Self::Config => "config",
            Self::Artifacts => "artifacts",
            Self::Proc => "proc",
            Self::Landscape => "landscape",
            Self::Other => "other",
        }
    }

    /// Classify a Rust log target by its longest matching module prefix.
    ///
    /// Prefixes match only exactly or at a `::` boundary. Unknown targets use
    /// `Other`; this mapping does not infer a run identity.
    pub fn for_target(target: &str) -> Self {
        const PREFIXES: &[(&str, Subsystem)] = &[
            ("gremlins::executor::supervisor::chat", Subsystem::Chat),
            ("gremlins::executor::supervisor", Subsystem::Supervisor),
            ("gremlins_cli", Subsystem::Supervisor),
            ("gremlins::executor", Subsystem::Executor),
            ("gremlins::clients::agent", Subsystem::Agent),
            ("gremlins::clients::tools", Subsystem::Agent),
            ("gremlins::clients", Subsystem::Client),
            ("gremlins::conversation", Subsystem::Conversation),
            ("gremlins::config", Subsystem::Config),
            ("gremlins::skills", Subsystem::Config),
            ("gremlins::artifacts", Subsystem::Artifacts),
            ("gremlins::core", Subsystem::Proc),
            ("gremlins_landscape", Subsystem::Landscape),
        ];
        PREFIXES
            .iter()
            .filter(|(prefix, _)| {
                target == *prefix
                    || target
                        .strip_prefix(prefix)
                        .is_some_and(|suffix| suffix.starts_with("::"))
            })
            .max_by_key(|(prefix, _)| prefix.len())
            .map_or(Self::Other, |(_, subsystem)| *subsystem)
    }
}
