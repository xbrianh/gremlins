use std::fs::File;
use std::io::Read;

/// Unpredictable hex token from the OS entropy source; fails rather than
/// falling back to a guessable value.
pub(crate) fn secure_token_hex(n_bytes: usize) -> std::io::Result<String> {
    let mut buf = vec![0u8; n_bytes];
    File::open("/dev/urandom")?.read_exact(&mut buf)?;
    Ok(buf.iter().map(|b| format!("{b:02x}")).collect())
}

/// Hex token for names that must not collide, from the OS entropy source when
/// it is readable and the clock otherwise. Never use it for secrets.
pub(crate) fn token_hex(n_bytes: usize) -> String {
    let mut buf = vec![0u8; n_bytes];
    let filled = File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut buf))
        .is_ok();
    if !filled {
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        for (i, b) in buf.iter_mut().enumerate() {
            *b = (seed >> ((i % 16) * 8)) as u8;
        }
    }
    buf.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::secure_token_hex;
    use std::collections::HashSet;

    #[test]
    fn token_length_matches_requested_bytes() {
        for n_bytes in [1, 8, 16, 32, 64] {
            assert_eq!(secure_token_hex(n_bytes).unwrap().len(), n_bytes * 2);
        }
    }

    #[test]
    fn token_is_lowercase_hex() {
        let token = secure_token_hex(64).unwrap();
        assert!(token
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)));
    }

    #[test]
    fn tokens_are_unique() {
        let mut tokens = HashSet::new();
        for _ in 0..128 {
            assert!(tokens.insert(secure_token_hex(32).unwrap()));
        }
    }
}
