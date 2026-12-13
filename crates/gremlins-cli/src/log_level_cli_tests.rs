use super::*;

#[test]
fn per_run_log_level_parses_query_and_set() {
    let cli = Cli::try_parse_from(["gremlins", "log-level", "--id", "run"]).unwrap();
    assert!(
        matches!(cli.command, Some(Cmds::LogLevel { id, level: None }) if id.as_deref() == Some("run"))
    );
    for level in ["off", "error", "warn", "info", "debug"] {
        let cli = Cli::try_parse_from(["gremlins", "log-level", "--id", "run", level]).unwrap();
        assert!(
            matches!(cli.command, Some(Cmds::LogLevel { id, level: Some(value) }) if id.as_deref() == Some("run") && value == level)
        );
    }
    for args in [
        vec!["log-level", "--id"],
        vec!["log-level", "--id", "run", "info", "debug"],
    ] {
        assert!(Cli::try_parse_from(std::iter::once("gremlins").chain(args)).is_err());
    }
}

#[test]
fn log_level_parses_query_and_set() {
    let cli = Cli::try_parse_from(["gremlins", "log-level"]).unwrap();
    assert!(matches!(
        cli.command,
        Some(Cmds::LogLevel {
            id: None,
            level: None
        })
    ));
    for level in ["off", "error", "warn", "info", "debug", "trace", "invalid"] {
        let cli = Cli::try_parse_from(["gremlins", "log-level", level]).unwrap();
        assert!(
            matches!(cli.command, Some(Cmds::LogLevel { id: None, level: Some(value) }) if value == level)
        );
    }
    assert!(Cli::try_parse_from(["gremlins", "log-level", "info", "debug"]).is_err());
}

#[test]
fn log_level_output_is_text_and_errors_are_not_printed_as_success() {
    let response = json!({"type":"ok", "level":"debug", "previous":"info"});
    assert_eq!(
        log_level_output(None, &response, true).unwrap(),
        "daemon log level: info -> debug"
    );
    assert_eq!(
        log_level_output(None, &response, false).unwrap(),
        "daemon log level: debug"
    );
    let unchanged = json!({"type":"ok", "level":"debug", "previous":"debug"});
    assert_eq!(
        log_level_output(None, &unchanged, true).unwrap(),
        "daemon log level: debug -> debug"
    );
    for is_set in [false, true] {
        assert_eq!(
            log_level_output(
                None,
                &json!({"type":"error", "message":"invalid log level"}),
                is_set
            ),
            Err("invalid log level".into())
        );
    }
}

#[test]
fn launch_log_level_parsing_and_trailing_extraction() {
    for level in ["off", "error", "warn", "info", "debug"] {
        for args in [
            vec!["launch", "--log-level", level, "demo"],
            vec!["launch", "demo", "--goal", "text", "--log-level", level],
            vec![
                "launch",
                "demo",
                "--goal",
                "text",
                "--log-level",
                level,
                "--model",
                "cmd/true",
            ],
        ] {
            let cli = Cli::try_parse_from(std::iter::once("gremlins").chain(args)).unwrap();
            let Some(Cmds::Launch {
                mut args,
                log_level,
                ..
            }) = cli.command
            else {
                panic!("expected launch")
            };
            assert_eq!(
                extract_log_level(&mut args, log_level).unwrap().as_deref(),
                Some(level)
            );
            assert!(!args.iter().any(|arg| arg == "--log-level"));
        }
    }
    for level in ["trace", "INFO", "invalid", "", "info,debug"] {
        assert!(Cli::try_parse_from(["gremlins", "launch", "--log-level", level, "demo"]).is_err());
        let mut args = vec![
            "--goal".into(),
            "text".into(),
            format!("--log-level={level}"),
        ];
        let original = args.clone();
        assert!(extract_log_level(&mut args, None).is_err());
        assert_eq!(args, original);
    }
    assert_eq!(extract_log_level(&mut vec![], None).unwrap(), None);
    assert!(extract_log_level(&mut vec!["--log-level".into()], None).is_err());
    assert!(extract_log_level(&mut vec!["--log-level=warn".into()], Some("info".into())).is_err());
}

#[test]
fn trailing_flags_reject_duplicates_and_empty_values_without_mutating_args() {
    for name in ["--model", "--log-level", "--custom"] {
        for tokens in [
            vec![name, ""],
            vec![name, "first", name],
            vec![name, "first", name, "second"],
        ] {
            let mut args: Vec<String> = tokens.into_iter().map(str::to_owned).collect();
            let original = args.clone();
            let error = extract_flag(&mut args, name, None, |_| Ok(())).unwrap_err();
            let expected = if original.len() == 2 {
                format!("{name} requires a value")
            } else {
                format!("{name} may only be supplied once")
            };
            assert_eq!(error, expected);
            assert_eq!(args, original);
        }
        let mut args = vec![format!("{name}=")];
        let original = args.clone();
        assert_eq!(
            extract_flag(&mut args, name, None, |_| Ok(())),
            Err(format!("{name} requires a value"))
        );
        assert_eq!(args, original);
    }
}

#[test]
fn invalid_log_levels_preserve_separate_and_cli_arguments() {
    for (mut args, cli_level) in [
        (
            vec![
                "--goal".into(),
                "text".into(),
                "--log-level".into(),
                "trace".into(),
            ],
            None,
        ),
        (vec!["--goal".into(), "text".into()], Some("trace".into())),
    ] {
        let original = args.clone();
        assert!(extract_log_level(&mut args, cli_level).is_err());
        assert_eq!(args, original);
    }
}

#[test]
fn per_run_log_level_output_is_text_and_errors_are_not_printed_as_success() {
    let response = json!({"type":"ok", "level":"debug", "previous":"info"});
    assert_eq!(
        log_level_output(Some("run"), &response, true).unwrap(),
        "run log level: info -> debug"
    );
    assert_eq!(
        log_level_output(Some("run"), &response, false).unwrap(),
        "run log level: debug"
    );
    let unchanged = json!({"type":"ok", "level":"debug", "previous":"debug"});
    assert_eq!(
        log_level_output(Some("run"), &unchanged, true).unwrap(),
        "run log level: debug -> debug"
    );
    for is_set in [false, true] {
        for message in [
            "accepted log levels: off, error, warn, info, debug",
            "gremlin ID is not running",
        ] {
            assert_eq!(
                log_level_output(
                    Some("run"),
                    &json!({"type":"error", "message":message}),
                    is_set
                ),
                Err(message.into())
            );
        }
        assert!(log_level_output(Some("run"), &json!({"type":"ok"}), is_set).is_err());
    }
}

#[test]
fn log_level_is_known_and_suggested_for_typos() {
    assert!(KNOWN_SUBCOMMANDS.contains(&"log-level"));
    assert_eq!(closest_subcommand("log-level"), None);
    assert_eq!(closest_subcommand("log-leve"), Some("log-level".into()));
}
