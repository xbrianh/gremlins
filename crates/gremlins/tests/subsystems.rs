use gremlins::events::{CorrId, Subsystem};

#[test]
fn every_table_entry_matches_exact_targets_and_descendants() {
    for (target, expected, near_match) in [
        (
            "gremlins::executor::supervisor::chat",
            Subsystem::Chat,
            Subsystem::Supervisor,
        ),
        (
            "gremlins::executor::supervisor",
            Subsystem::Supervisor,
            Subsystem::Executor,
        ),
        ("gremlins_cli", Subsystem::Supervisor, Subsystem::Other),
        ("gremlins::executor", Subsystem::Executor, Subsystem::Other),
        (
            "gremlins::clients::agent",
            Subsystem::Agent,
            Subsystem::Client,
        ),
        (
            "gremlins::clients::tools",
            Subsystem::Agent,
            Subsystem::Client,
        ),
        ("gremlins::clients", Subsystem::Client, Subsystem::Other),
        (
            "gremlins::conversation",
            Subsystem::Conversation,
            Subsystem::Other,
        ),
        ("gremlins::config", Subsystem::Config, Subsystem::Other),
        ("gremlins::skills", Subsystem::Config, Subsystem::Other),
        (
            "gremlins::artifacts",
            Subsystem::Artifacts,
            Subsystem::Other,
        ),
        ("gremlins::core", Subsystem::Proc, Subsystem::Other),
        ("gremlins_landscape", Subsystem::Landscape, Subsystem::Other),
    ] {
        for value in [target.to_owned(), format!("{target}::child::leaf")] {
            assert_eq!(Subsystem::for_target(&value), expected, "{value}");
        }
        for value in [
            format!("{target}_extra"),
            format!("{target}:child"),
            format!("{target}.child"),
        ] {
            assert_eq!(Subsystem::for_target(&value), near_match, "{value}");
        }
    }
}

#[test]
fn all_subsystem_names_are_stable_daemon_identities() {
    for (subsystem, name) in [
        (Subsystem::Chat, "chat"),
        (Subsystem::Supervisor, "supervisor"),
        (Subsystem::Executor, "executor"),
        (Subsystem::Agent, "agent"),
        (Subsystem::Client, "client"),
        (Subsystem::Conversation, "conversation"),
        (Subsystem::Config, "config"),
        (Subsystem::Artifacts, "artifacts"),
        (Subsystem::Proc, "proc"),
        (Subsystem::Landscape, "landscape"),
        (Subsystem::Other, "other"),
    ] {
        assert_eq!(subsystem.name(), name);
        let id = CorrId::new().with_daemon(subsystem.name());
        assert_eq!(id.to_string(), format!("d:{name}"));
        assert_eq!(id.to_string().parse::<CorrId>(), Ok(id));
    }
}

#[test]
fn unknown_and_third_party_targets_use_other() {
    for target in [
        "",
        "unknown",
        "reqwest::connect",
        "gremlins",
        "Gremlins_cli",
        "prefix::gremlins_cli",
    ] {
        assert_eq!(Subsystem::for_target(target), Subsystem::Other, "{target}");
    }
}
