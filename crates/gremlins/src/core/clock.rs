//! UTC wall-clock stamps.
use std::time::{Duration, SystemTime, UNIX_EPOCH};

struct Utc {
    date: String,
    time: String,
    since_epoch: Duration,
}

impl Utc {
    fn now() -> Self {
        Self::at(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default(),
        )
    }

    fn at(since_epoch: Duration) -> Self {
        let secs = since_epoch.as_secs();
        let (year, month, day) = civil_from_days((secs / 86_400) as i64);
        let of_day = secs % 86_400;
        Self {
            date: format!("{year:04}-{month:02}-{day:02}"),
            time: format!(
                "{:02}:{:02}:{:02}",
                of_day / 3600,
                of_day % 3600 / 60,
                of_day % 60
            ),
            since_epoch,
        }
    }
}

/// Proleptic Gregorian date of a day count since 1970-01-01.
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let shifted = days + 719_468;
    let era = shifted.div_euclid(146_097);
    let day_of_era = shifted.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    let month = if shifted_month < 10 {
        shifted_month + 3
    } else {
        shifted_month - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month as u32, day as u32)
}

/// `%Y-%m-%dT%H:%M:%SZ`: second precision.
pub(crate) fn now_stamp() -> String {
    let now = Utc::now();
    format!("{}T{}Z", now.date, now.time)
}

/// `[YYYY-MM-DDTHH:MM:SS.sssZ]`, matching `env_logger`'s `format_timestamp_millis()`.
pub(crate) fn now_stamp_millis() -> String {
    bracketed_millis(Utc::now())
}

/// [`now_stamp_millis`]'s format for a captured epoch-millisecond timestamp.
pub(crate) fn stamp_from_epoch_millis(epoch_millis: u64) -> String {
    bracketed_millis(Utc::at(Duration::from_millis(epoch_millis)))
}

fn bracketed_millis(at: Utc) -> String {
    format!(
        "[{}T{}.{:03}Z]",
        at.date,
        at.time,
        at.since_epoch.subsec_millis()
    )
}

/// ISO-8601 with microseconds and `+00:00`, matching Python `datetime.isoformat()`.
pub(crate) fn now_iso() -> String {
    let now = Utc::now();
    format!(
        "{}T{}.{:06}+00:00",
        now.date,
        now.time,
        now.since_epoch.subsec_micros()
    )
}
