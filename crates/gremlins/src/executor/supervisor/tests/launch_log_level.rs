use super::*;
use serde_json::json;

#[test]
fn omitted_level_stays_absent_and_explicit_levels_round_trip() {
    assert_eq!(parse_launch_log_level(&json!({})), Ok(None));
    for level in ["off", "error", "warn", "info", "debug"] {
        let parsed = parse_launch_log_level(&json!({"log_level": level}))
            .unwrap()
            .unwrap();
        assert_eq!(parsed.to_string(), level);
    }
}

#[test]
fn rejects_invalid_strings_and_all_non_string_types() {
    for value in [
        json!(null),
        json!(false),
        json!(1),
        json!([]),
        json!({}),
        json!(""),
        json!("trace"),
        json!("INFO"),
        json!(" info"),
    ] {
        assert!(parse_launch_log_level(&json!({"log_level": value})).is_err());
    }
}
