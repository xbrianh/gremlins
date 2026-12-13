use super::*;

#[test]
fn log_level_parses_query_and_set() {
    let cli = Cli::try_parse_from(["gremlins", "log-level"]).unwrap();
    assert!(matches!(cli.command, Some(Cmds::LogLevel { level: None })));
    for level in ["off", "error", "warn", "info", "debug", "trace", "invalid"] {
        let cli = Cli::try_parse_from(["gremlins", "log-level", level]).unwrap();
        assert!(
            matches!(cli.command, Some(Cmds::LogLevel { level: Some(value) }) if value == level)
        );
    }
    assert!(Cli::try_parse_from(["gremlins", "log-level", "info", "debug"]).is_err());
}

#[test]
fn log_level_output_is_text_and_errors_are_not_printed_as_success() {
    let response = json!({"type":"ok", "level":"debug", "previous":"info"});
    assert_eq!(
        log_level_output(&response, true).unwrap(),
        "daemon log level: info -> debug"
    );
    assert_eq!(
        log_level_output(&response, false).unwrap(),
        "daemon log level: debug"
    );
    let unchanged = json!({"type":"ok", "level":"debug", "previous":"debug"});
    assert_eq!(
        log_level_output(&unchanged, true).unwrap(),
        "daemon log level: debug -> debug"
    );
    for is_set in [false, true] {
        assert_eq!(
            log_level_output(
                &json!({"type":"error", "message":"invalid log level"}),
                is_set
            ),
            Err("invalid log level".into())
        );
    }
}

#[test]
fn log_level_is_known_and_suggested_for_typos() {
    assert!(KNOWN_SUBCOMMANDS.contains(&"log-level"));
    assert_eq!(closest_subcommand("log-level"), None);
    assert_eq!(closest_subcommand("log-leve"), Some("log-level".into()));
}
