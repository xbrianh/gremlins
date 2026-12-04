use std::fs::File;
use std::io::Read;

/// Unpredictable hex token from the OS entropy source; fails rather than
/// falling back to a guessable value.
pub fn secure_token_hex(n_bytes: usize) -> std::io::Result<String> {
    let mut buf = vec![0u8; n_bytes];
    File::open("/dev/urandom")?.read_exact(&mut buf)?;
    Ok(buf.iter().map(|b| format!("{b:02x}")).collect())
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
    fn zero_bytes_produces_empty_token() {
        assert_eq!(secure_token_hex(0).unwrap(), "");
    }

    #[test]
    fn tokens_are_unique() {
        let mut tokens = HashSet::new();
        for _ in 0..128 {
            assert!(tokens.insert(secure_token_hex(32).unwrap()));
        }
    }
}
