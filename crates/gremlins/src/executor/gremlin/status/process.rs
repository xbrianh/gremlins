/// Returns true when `pid` is demonstrably no longer the process that recorded the run.
pub(super) fn is_gone(pid: u64, started_at: &str) -> bool {
    // Narrow once to the platform PID type; unrepresentable IDs prove nothing.
    let Ok(pid) = libc::pid_t::try_from(pid) else {
        return false;
    };
    if pid <= 0 {
        return false;
    }
    is_missing(pid) || started_after(pid, started_at)
}

fn is_missing(pid: libc::pid_t) -> bool {
    // Only ESRCH proves absence; EPERM and other errors remain inconclusive.
    (unsafe { libc::kill(pid, 0) }) == -1
        && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
}

fn started_after(pid: libc::pid_t, stamp: &str) -> bool {
    match (start_seconds(pid), parse_stamp(stamp)) {
        // State timestamps have second precision: subsecond differences prove nothing.
        (Some(actual), Some(recorded)) => actual > recorded,
        _ => false,
    }
}

fn parse_stamp(stamp: &str) -> Option<i64> {
    if stamp.len() != 20 {
        return None;
    }
    let input = std::ffi::CString::new(stamp).ok()?;
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    let end = unsafe { libc::strptime(input.as_ptr(), c"%Y-%m-%dT%H:%M:%SZ".as_ptr(), &mut tm) };
    if end.is_null() || unsafe { *end } != 0 {
        return None;
    }
    let original = (
        tm.tm_year, tm.tm_mon, tm.tm_mday, tm.tm_hour, tm.tm_min, tm.tm_sec,
    );
    // timegm normalizes invalid dates; reject any changed calendar fields.
    let seconds = unsafe { libc::timegm(&mut tm) };
    let normalized = (
        tm.tm_year, tm.tm_mon, tm.tm_mday, tm.tm_hour, tm.tm_min, tm.tm_sec,
    );
    (original == normalized).then_some(seconds as i64)
}

/// Read start time from `/proc/<pid>/stat` field 22, relative to `/proc/stat` btime.
#[cfg(target_os = "linux")]
fn start_seconds(pid: libc::pid_t) -> Option<i64> {
    let stat = std::fs::read(format!("/proc/{pid}/stat")).ok()?;
    let ticks = start_ticks(&stat)?;
    let stat = std::fs::read_to_string("/proc/stat").ok()?;
    let boot: u64 = stat
        .lines()
        .find_map(|line| line.strip_prefix("btime "))?
        .trim()
        .parse()
        .ok()?;
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    if hz <= 0 {
        return None;
    }
    // Truncate to whole seconds conservatively: this may under-report the start
    // time, making PID reuse harder to prove rather than producing false positives.
    i64::try_from(boot.checked_add(ticks / hz as u64)?).ok()
}

#[cfg(target_os = "linux")]
fn start_ticks(stat: &[u8]) -> Option<u64> {
    // comm may contain arbitrary bytes, spaces, and closing parentheses.
    // Decode only starttime (field 22), after the final closing parenthesis.
    let end = stat.iter().rposition(|&byte| byte == b')')?;
    let ticks = stat[end + 1..]
        .split(|byte| byte.is_ascii_whitespace())
        .filter(|field| !field.is_empty())
        .nth(19)?;
    std::str::from_utf8(ticks).ok()?.parse().ok()
}

/// Read start time from proc_pidinfo's PROC_PIDTBSDINFO record.
#[cfg(target_os = "macos")]
fn start_seconds(pid: libc::pid_t) -> Option<i64> {
    let mut info = std::mem::MaybeUninit::<libc::proc_bsdinfo>::zeroed();
    let size = std::mem::size_of::<libc::proc_bsdinfo>() as libc::c_int;
    let read = unsafe {
        libc::proc_pidinfo(
            pid,
            libc::PROC_PIDTBSDINFO,
            0,
            info.as_mut_ptr().cast(),
            size,
        )
    };
    if read != size {
        return None;
    }
    let info = unsafe { info.assume_init() };
    i64::try_from(info.pbi_start_tvsec).ok()
}

/// No supported start-time source on other platforms.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn start_seconds(_pid: libc::pid_t) -> Option<i64> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn stat_start_ticks_accepts_non_utf8_process_names() {
        let mut stat = b"123 (name ) \xff) S".to_vec();
        for _ in 4..22 {
            stat.extend_from_slice(b" 0");
        }
        stat.extend_from_slice(b" 12345 0\n");
        assert_eq!(start_ticks(&stat), Some(12345));
        assert_eq!(start_ticks(b"missing delimiter"), None);
        assert_eq!(start_ticks(b"123 (name) S"), None);
    }

    #[test]
    fn current_process_and_invalid_stamp() {
        let pid = u64::from(std::process::id());
        assert!(!is_gone(pid, "invalid"));
        assert!(!is_gone(pid, "9999-12-31T23:59:59Z"));
    }

    #[test]
    fn invalid_pids_are_conservative() {
        assert!(!is_gone(0, "1970-01-01T00:00:00Z"));
        assert!(!is_gone(u64::MAX, "1970-01-01T00:00:00Z"));
        assert!(!is_gone(i32::MAX as u64 + 1, "1970-01-01T00:00:00Z"));
        assert!(!is_gone(u64::from(u32::MAX), "1970-01-01T00:00:00Z"));
    }

    #[test]
    fn waited_child_is_gone() {
        let mut child = std::process::Command::new("sh")
            .args(["-c", "exit 0"])
            .spawn()
            .unwrap();
        let pid = u64::from(child.id());
        child.wait().unwrap();
        assert!(is_gone(pid, "invalid"));
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn earlier_and_later_recorded_times() {
        let pid = u64::from(std::process::id());
        assert!(start_seconds(pid as libc::pid_t).is_some());
        assert!(is_gone(pid, "1970-01-01T00:00:00Z"));
        assert!(!is_gone(pid, "9999-12-31T23:59:59Z"));
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn same_second_is_not_reuse() {
        let pid = u64::from(std::process::id());
        let seconds = start_seconds(pid as libc::pid_t).unwrap() as libc::time_t;
        let mut tm: libc::tm = unsafe { std::mem::zeroed() };
        assert!(!unsafe { libc::gmtime_r(&seconds, &mut tm) }.is_null());
        let stamp = format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
            tm.tm_year + 1900,
            tm.tm_mon + 1,
            tm.tm_mday,
            tm.tm_hour,
            tm.tm_min,
            tm.tm_sec
        );
        assert!(!is_gone(pid, &stamp));
    }

    #[test]
    fn parser_accepts_state_format_and_rejects_bad_dates() {
        assert_eq!(parse_stamp("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(parse_stamp("2024-02-29T12:34:56Z"), Some(1_709_210_096));
        for invalid in [
            "",
            "2026-01-01",
            "2025-02-29T00:00:00Z",
            "2026-01-01T24:00:00Z",
            "2026-01-01T00:00:00X",
        ] {
            assert_eq!(parse_stamp(invalid), None, "{invalid}");
        }
    }
}
