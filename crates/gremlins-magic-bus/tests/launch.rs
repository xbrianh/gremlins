use gremlins_magic_bus::{CorrId, ParseCorrIdError};

#[test]
fn launch_round_trips_in_canonical_order() {
    assert_eq!(CorrId::new().launch(), None);
    for value in ["launch", "parent.child", r"opaque:雪\:l:value", ":", "\\"] {
        let id = CorrId::new().with_launch(value);
        assert_eq!(id.launch(), Some(value));
        assert_eq!(id.to_string().parse::<CorrId>().unwrap(), id);
        assert_eq!(id.with_launch("replacement").launch(), Some("replacement"));
    }
    let id = CorrId::new()
        .with_run("R")
        .with_stage("S")
        .with_task("K")
        .with_launch(r"launch:child\leaf")
        .with_turn(3)
        .with_tool("C")
        .with_attempt(1)
        .with_stage_run_id("X")
        .with_turn_token("Q")
        .with_stage_type("Y");
    assert_eq!(
        id.to_string(),
        r"r:R:s:S:k:K:l:launch\:child\\leaf:t:3:c:C:a:1:x:X:q:Q:y:Y"
    );
    assert_eq!(id.to_string().parse::<CorrId>().unwrap(), id);
}

#[test]
fn launch_parser_validation() {
    for (input, expected) in [
        ("l:", ParseCorrIdError::EmptyValue),
        ("l:a:l:b", ParseCorrIdError::DuplicateTag),
        ("l:a:k:b", ParseCorrIdError::OutOfOrder),
        ("t:1:l:a", ParseCorrIdError::OutOfOrder),
        (r"l:a\z", ParseCorrIdError::InvalidEscape),
        (r"l:a\", ParseCorrIdError::InvalidEscape),
        ("l:a:", ParseCorrIdError::TrailingDelimiter),
        ("l", ParseCorrIdError::MissingColon),
    ] {
        assert_eq!(CorrId::try_parse(input).unwrap_err(), expected, "{input}");
    }
}

#[test]
#[should_panic(expected = "non-empty")]
fn empty_launch_is_rejected() {
    CorrId::new().with_launch("");
}

#[test]
fn launch_filter_is_optional_exact_and_combines_with_other_fields() {
    let prefix = CorrId::new().with_run("run").with_task("task");
    let event = CorrId::new()
        .with_run("run.child")
        .with_task("task.child")
        .with_launch("launch")
        .with_turn(3);
    assert!(event.matches_prefix(&prefix));
    assert!(event.matches_prefix(&prefix.clone().with_launch("launch")));
    for other in ["launc", "launch.child", "launch:child", "other"] {
        assert!(!event.matches_prefix(&prefix.clone().with_launch(other)));
    }
    assert!(!prefix.matches_prefix(&prefix.clone().with_launch("launch")));
    assert!(!event.matches_prefix(&prefix.clone().with_launch("launch").with_turn(4)));
    assert!(!event.matches_prefix(&prefix.with_launch("launch").with_stage("missing")));
    assert_ne!(CorrId::new(), CorrId::new().with_launch("launch"));
}
