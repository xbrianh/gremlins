//! Persisted field defaults, updates, and timestamps.
use serde_json::{Map, Value};

/// Apply an entry update in place; removals never create or repair a map.
pub(super) fn patch_map(
    data: &mut Map<String, Value>,
    key: &str,
    entry_id: &str,
    value: Option<Value>,
) {
    match value {
        Some(value) => {
            let field = data.entry(key).or_insert_with(|| Value::Object(Map::new()));
            if !field.is_object() {
                *field = Value::Object(Map::new());
            }
            if let Some(entries) = field.as_object_mut() {
                entries.insert(entry_id.into(), value);
            }
        }
        None => {
            if let Some(entries) = data.get_mut(key).and_then(Value::as_object_mut) {
                entries.remove(entry_id);
            }
        }
    }
}

fn now_utc() -> libc::tm {
    let mut t: libc::time_t = 0;
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    unsafe {
        libc::time(std::ptr::addr_of_mut!(t));
        libc::gmtime_r(std::ptr::addr_of!(t), std::ptr::addr_of_mut!(tm));
    }
    tm
}

/// `%Y-%m-%dT%H:%M:%SZ` — second precision, UTC.
pub fn now_stamp() -> String {
    let tm = now_utc();
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        tm.tm_year + 1900,
        tm.tm_mon + 1,
        tm.tm_mday,
        tm.tm_hour,
        tm.tm_min,
        tm.tm_sec,
    )
}

pub fn default_for(name: &str) -> Option<Value> {
    Some(match name {
        "attempt" | "kind" | "project_root" | "workdir" | "status" | "started_at"
        | "description" | "parent_id" | "model" | "definition_path" | "stage" | "group_name"
        | "child_key" => Value::String(String::new()),
        "definition_args" => Value::Array(Vec::new()),
        "stage_inputs" | "metadata" => Value::Object(Map::new()),
        "pid" | "pid_recorded_at" | "exit_code" => Value::Null,
        _ => return None,
    })
}

pub fn field_names() -> [&'static str; 19] {
    [
        "attempt",
        "kind",
        "project_root",
        "workdir",
        "status",
        "started_at",
        "description",
        "parent_id",
        "definition_args",
        "model",
        "definition_path",
        "stage",
        "pid",
        "pid_recorded_at",
        "stage_inputs",
        "metadata",
        "group_name",
        "child_key",
        "exit_code",
    ]
}

pub(super) fn as_i64(v: &Value) -> i64 {
    match v {
        Value::Number(n) => n
            .as_i64()
            .or_else(|| n.as_f64().map(|f| f as i64))
            .unwrap_or(0),
        Value::String(s) => s.parse().unwrap_or(0),
        _ => 0,
    }
}
