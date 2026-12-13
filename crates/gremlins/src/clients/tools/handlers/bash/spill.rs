use std::ffi::CString;
use std::fs::{File, OpenOptions};
use std::io;
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use tokio::io::AsyncWriteExt;

use crate::clients::tools::util::{truncate_to_bytes, truncate_with_marker};

fn spill_path(dir: &Path, id: &str) -> PathBuf {
    let mut safe_id: String = id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect();
    if safe_id.is_empty() {
        safe_id.push_str("unknown");
    }
    dir.join(".spill").join(format!("bash-{safe_id}.txt"))
}

/// Resolve both spill components relative to directory handles, never through symlinks.
fn create_spill(dir: &Path, name: &CString) -> io::Result<(File, File)> {
    let root = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(dir)?;
    let spill = c".spill";
    // SAFETY: root is live and spill is a valid NUL-terminated name.
    if unsafe { libc::mkdirat(root.as_raw_fd(), spill.as_ptr(), 0o700) } < 0 {
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::AlreadyExists {
            return Err(error);
        }
    }
    let flags = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC;
    // SAFETY: root is live and spill is a valid NUL-terminated name.
    let fd = unsafe { libc::openat(root.as_raw_fd(), spill.as_ptr(), flags) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: openat returned a new, owned descriptor.
    let spill = unsafe { File::from_raw_fd(fd) };
    let flags = libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC;
    // SAFETY: spill is live and name is NUL-terminated; mode accompanies O_CREAT.
    let fd = unsafe { libc::openat(spill.as_raw_fd(), name.as_ptr(), flags, 0o600) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: openat returned a new, owned descriptor.
    Ok((spill, unsafe { File::from_raw_fd(fd) }))
}

async fn write_spill(dir: &Path, path: &Path, body: &str) -> io::Result<PathBuf> {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid spill filename"))?;
    let name = CString::new(name)?;
    let (spill_dir, file) = create_spill(dir, &name)?;
    let mut file = tokio::fs::File::from_std(file);
    let written = async {
        file.write_all(body.as_bytes()).await?;
        file.flush().await
    }
    .await;
    if let Err(error) = written {
        drop(file);
        // Remove the partial file relative to the already-opened spill
        // directory so a failed (e.g. ENOSPC) spill does not keep the disk full.
        // SAFETY: spill_dir is live and name is NUL-terminated.
        unsafe { libc::unlinkat(spill_dir.as_raw_fd(), name.as_ptr(), 0) };
        return Err(error);
    }
    Ok(path.to_path_buf())
}

struct SpillFormat {
    hint: String,
    marker: String,
    body_cap: usize,
}

impl SpillFormat {
    fn render(self, prefix: &str, body: &str) -> String {
        let body = truncate_with_marker(body, self.body_cap, &self.marker);
        format!("{prefix}{}{body}", self.hint)
    }
}

fn prepare_spill(prefix: &str, body_len: usize, cap: usize, path: &Path) -> Option<SpillFormat> {
    let hint = format!(
        "[output exceeded {cap} bytes; raw output ({} bytes) saved to {} — use Read to view it]\n",
        body_len,
        path.display()
    );
    let marker = format!("\n[...truncated at {cap} bytes...]");
    let overhead = prefix.len() + hint.len() + marker.len();
    if overhead > cap {
        return None;
    }
    let body_cap = cap - prefix.len() - hint.len();
    Some(SpillFormat {
        hint,
        marker,
        body_cap,
    })
}

fn format_fallback(prefix: &str, body: &str, cap: usize) -> String {
    let marker = format!("\n[...truncated at {cap} bytes...]");
    let keep = cap.saturating_sub(marker.len());
    let mut excerpt = truncate_to_bytes(prefix, keep);
    if excerpt.len() == prefix.len() {
        excerpt.push_str(&truncate_to_bytes(body, keep - excerpt.len()));
    }
    truncate_with_marker(&excerpt, cap, &marker)
}

/// Cap a result that is never spilled (timeouts, spawn/read errors).
pub(super) fn cap_plain(text: String) -> String {
    let cap = crate::config::max_tool_output_bytes();
    if cap == 0 || text.len() as u64 <= cap {
        return text;
    }
    let cap = cap as usize;
    format_fallback("", &text, cap)
}

pub(super) async fn finalize_output(
    artifact_dir: Option<&Path>,
    id: &str,
    body: String,
    code: i32,
) -> String {
    let prefix = if code == 0 {
        String::new()
    } else {
        format!("[exit {code}]\n")
    };
    let cap = crate::config::max_tool_output_bytes();
    if cap == 0 || (prefix.len() + body.len()) as u64 <= cap {
        return if prefix.is_empty() {
            body
        } else {
            format!("{prefix}{body}")
        };
    }
    let cap = cap as usize;
    // Absolutize against the harness cwd (where the file is created) so the
    // advertised path is readable regardless of the tool's `cwd`.
    let artifact_dir = artifact_dir.and_then(|dir| std::path::absolute(dir).ok());
    if let Some(dir) = artifact_dir.as_deref() {
        let base = spill_path(dir, id);
        let mut path = base.clone();
        for _ in 0..16 {
            // Check the full hint budget before creating any file or directory.
            let Some(format) = prepare_spill(&prefix, body.len(), cap, &path) else {
                break;
            };
            match write_spill(dir, &path, &body).await {
                Ok(_) => return format.render(&prefix, &body),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    path = base.with_file_name(format!(
                        "{}-{}.txt",
                        base.file_stem()
                            .and_then(|stem| stem.to_str())
                            .unwrap_or("bash-unknown"),
                        uuid::Uuid::new_v4()
                    ));
                }
                Err(error) => {
                    log::warn!("Failed to spill Bash output to {}: {error}", path.display());
                    break;
                }
            }
        }
    }
    format_fallback(&prefix, &body, cap)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn format_spill(prefix: &str, body: &str, cap: usize, path: &Path) -> Option<String> {
        prepare_spill(prefix, body.len(), cap, path).map(|format| format.render(prefix, body))
    }

    #[test]
    fn fallback_matches_combined_output_for_all_budgets() {
        let body = "aé🦀".repeat(1000);
        for prefix in ["", "[exit 7]\n", "é🦀"] {
            for cap in 0..256 {
                let marker = format!("\n[...truncated at {cap} bytes...]");
                assert_eq!(
                    format_fallback(prefix, &body, cap),
                    truncate_with_marker(&format!("{prefix}{body}"), cap, &marker)
                );
            }
        }
    }

    #[test]
    fn spill_path_sanitizes_id() {
        let dir = Path::new("artifacts");
        assert_eq!(spill_path(dir, ""), dir.join(".spill/bash-unknown.txt"));
        assert_eq!(
            spill_path(dir, "aZ09_-/.é\\\0"),
            dir.join(".spill/bash-aZ09_-_____.txt")
        );
    }

    #[test]
    fn formatter_preserves_exact_layout_and_cap_wording() {
        let body = "x".repeat(1000);
        let output =
            format_spill("[exit 7]\n", &body, 256, Path::new("a/.spill/bash-id.txt")).unwrap();
        let hint = "[output exceeded 256 bytes; raw output (1000 bytes) saved to a/.spill/bash-id.txt — use Read to view it]\n";
        let marker = "\n[...truncated at 256 bytes...]";
        let keep = 256 - "[exit 7]\n".len() - hint.len() - marker.len();
        assert_eq!(
            output,
            format!("[exit 7]\n{hint}{}{marker}", "x".repeat(keep))
        );
        assert_eq!(output.len(), 256);
    }

    #[test]
    fn formatter_respects_utf8_and_byte_budget() {
        let body = "🦀".repeat(1000);
        let path = Path::new("a/.spill/bash-id.txt");
        for cap in 180..260 {
            let output = format_spill("", &body, cap, path).unwrap();
            assert!(output.len() <= cap);
            assert!(cap - output.len() < 4);
            assert!(output.ends_with(&format!("\n[...truncated at {cap} bytes...]")));
            assert!(output.contains("raw output (4000 bytes)"));
        }
    }

    #[test]
    fn formatter_accepts_exact_overhead_only() {
        let prefix = "[exit 1]\n";
        let body = "x".repeat(1000);
        let path = Path::new("a/.spill/bash-id.txt");
        // All budgets here have three digits, keeping the hint and marker lengths fixed.
        let hint = "[output exceeded 200 bytes; raw output (1000 bytes) saved to a/.spill/bash-id.txt — use Read to view it]\n";
        let marker = "\n[...truncated at 200 bytes...]";
        let overhead = prefix.len() + hint.len() + marker.len();
        assert!(format_spill(prefix, &body, overhead - 1, path).is_none());
        let output = format_spill(prefix, &body, overhead, path).unwrap();
        assert_eq!(output.len(), overhead);
        assert_eq!(
            output,
            format!(
                "{prefix}{}{}",
                hint.replace("200", &overhead.to_string()),
                marker.replace("200", &overhead.to_string())
            )
        );
    }
}
