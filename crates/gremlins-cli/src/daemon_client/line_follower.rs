use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};

/// An owned byte reader that retains incomplete lines between reads.
pub struct LineFollower<R: Read + Seek> {
    reader: BufReader<R>,
    pos: u64,
    partial: Vec<u8>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ReadNew {
    Lines(Vec<String>),
    Truncated,
}

impl<R: Read + Seek> LineFollower<R> {
    /// Start at the beginning.
    pub fn new(blob: R) -> Self {
        Self {
            reader: BufReader::new(blob),
            pos: 0,
            partial: Vec::new(),
        }
    }

    /// Read the last `n` complete lines, retaining any trailing fragment.
    pub fn tail(mut blob: R, n: usize) -> io::Result<(Self, Vec<String>)> {
        let end = blob.seek(SeekFrom::End(0))?;
        let mut cursor = end;
        let mut remaining = n;
        let mut start = 0;
        let mut chunk = [0; 8192];
        'scan: while cursor > 0 {
            let len = cursor.min(chunk.len() as u64) as usize;
            cursor -= len as u64;
            blob.seek(SeekFrom::Start(cursor))?;
            blob.read_exact(&mut chunk[..len])?;
            for i in (0..len).rev() {
                if chunk[i] == b'\n' {
                    if remaining == 0 {
                        start = cursor + i as u64 + 1;
                        break 'scan;
                    }
                    remaining -= 1;
                }
            }
        }
        let mut follower = Self::new(blob);
        follower.pos = start;
        if follower.reader.seek(SeekFrom::End(0))? < end {
            return Err(io::Error::other("source truncated while tailing"));
        }
        // Leave bytes appended since the backward scan for the next read.
        let lines = follower.read_bytes(end - start)?;
        Ok((follower, lines))
    }

    /// Scan complete lines through the current EOF without collecting the log.
    /// Keep a trailing fragment and defer concurrent appends to the next read.
    pub fn scan(blob: R, mut visit: impl FnMut(String)) -> io::Result<Self> {
        let mut follower = Self::new(blob);
        let end = follower.reader.seek(SeekFrom::End(0))?;
        follower.read_bytes_into(end, &mut visit)?;
        Ok(follower)
    }

    /// Read appended bytes, returning complete lines only.
    pub fn read_new(&mut self) -> io::Result<ReadNew> {
        if self.reader.seek(SeekFrom::End(0))? < self.position() {
            self.pos = 0;
            self.partial.clear();
            self.reader.seek(SeekFrom::Start(0))?;
            return Ok(ReadNew::Truncated);
        }
        Ok(ReadNew::Lines(self.read_bytes(u64::MAX)?))
    }

    pub(super) fn end_position(&mut self) -> io::Result<u64> {
        self.reader.seek(SeekFrom::End(0))
    }

    /// Read at most `limit` bytes, stopping at a previously captured boundary.
    pub(super) fn read_chunk(&mut self, limit: u64, end: u64) -> io::Result<(Vec<String>, bool)> {
        let current_end = self.end_position()?;
        if current_end < self.pos {
            self.pos = 0;
            self.partial.clear();
        }
        let end = end.min(current_end);
        let lines = self.read_bytes(limit.min(end.saturating_sub(self.pos)))?;
        Ok((lines, self.pos >= end))
    }

    fn read_bytes(&mut self, limit: u64) -> io::Result<Vec<String>> {
        let mut lines = Vec::new();
        self.read_bytes_into(limit, &mut |line| lines.push(line))?;
        Ok(lines)
    }

    fn read_bytes_into(&mut self, limit: u64, visit: &mut impl FnMut(String)) -> io::Result<()> {
        self.reader.seek(SeekFrom::Start(self.pos))?;
        let mut reader = self.reader.by_ref().take(limit);
        loop {
            let count = reader.read_until(b'\n', &mut self.partial)?;
            self.pos += count as u64;
            if count == 0 {
                break;
            }
            if self.partial.last() == Some(&b'\n') {
                self.partial.pop();
                visit(String::from_utf8_lossy(&self.partial).into_owned());
                self.partial.clear();
            }
        }
        Ok(())
    }

    pub fn position(&self) -> u64 {
        self.pos
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs::{File, OpenOptions},
        io::Write,
    };

    fn fixture() -> (tempfile::TempDir, File, File) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bytes");
        let writer = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&path)
            .unwrap();
        let reader = File::open(path).unwrap();
        (dir, writer, reader)
    }

    #[test]
    fn tail_then_follow() {
        for (limit, expected) in [
            (0, vec![]),
            (3, (8..=10).map(|n| n.to_string()).collect()),
            (20, (1..=10).map(|n| n.to_string()).collect()),
        ] {
            let (_dir, mut writer, reader) = fixture();
            for n in 1..=10 {
                writeln!(writer, "{n}").unwrap();
            }
            let (mut follower, lines) = LineFollower::tail(reader, limit).unwrap();
            assert_eq!(lines, expected);
            writeln!(writer, "11\n12").unwrap();
            assert_eq!(
                follower.read_new().unwrap(),
                ReadNew::Lines(vec!["11".into(), "12".into()])
            );
            assert_eq!(follower.position(), writer.stream_position().unwrap());
            assert_eq!(follower.read_new().unwrap(), ReadNew::Lines(vec![]));
        }
    }

    #[test]
    fn scan_visits_lines_and_retains_fragment_for_follow() {
        let (_dir, mut writer, reader) = fixture();
        writer.write_all(b"one\ntwo\nfrag").unwrap();
        let mut lines = Vec::new();
        let mut follower = LineFollower::scan(reader, |line| lines.push(line)).unwrap();
        assert_eq!(lines, ["one", "two"]);
        assert_eq!(follower.position(), 12);
        writer.write_all(b"ment\nthree\n").unwrap();
        assert_eq!(
            follower.read_new().unwrap(),
            ReadNew::Lines(vec!["fragment".into(), "three".into()])
        );
    }

    #[test]
    fn partial_line() {
        let (_dir, mut writer, reader) = fixture();
        let mut follower = LineFollower::new(reader);
        writer.write_all(b"abc").unwrap();
        assert_eq!(follower.read_new().unwrap(), ReadNew::Lines(vec![]));
        writer.write_all(b"def\n").unwrap();
        assert_eq!(
            follower.read_new().unwrap(),
            ReadNew::Lines(vec!["abcdef".into()])
        );
    }

    #[test]
    fn tail_defers_concurrent_append_until_next_read() {
        struct AppendOnRead {
            inner: io::Cursor<Vec<u8>>,
            append: Option<&'static [u8]>,
        }

        impl Read for AppendOnRead {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                if let Some(bytes) = self.append.take() {
                    self.inner.get_mut().extend_from_slice(bytes);
                }
                self.inner.read(buf)
            }
        }

        impl Seek for AppendOnRead {
            fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
                self.inner.seek(pos)
            }
        }

        let initial = b"one\ntwo\nfrag";
        let appended = b"ment\nthree\n";
        let reader = AppendOnRead {
            inner: io::Cursor::new(initial.to_vec()),
            // Append after tail captures EOF, when the backward scan reads.
            append: Some(appended),
        };
        let (mut follower, lines) = LineFollower::tail(reader, 1).unwrap();
        assert_eq!(lines, ["two"]);
        assert_eq!(follower.position(), initial.len() as u64);
        assert_eq!(
            follower.read_new().unwrap(),
            ReadNew::Lines(vec!["fragment".into(), "three".into()])
        );
        assert_eq!(follower.position(), (initial.len() + appended.len()) as u64);
        assert_eq!(follower.read_new().unwrap(), ReadNew::Lines(vec![]));
    }

    #[test]
    fn truncation_resets_partial_and_position() {
        let (_dir, mut writer, reader) = fixture();
        writer.write_all(b"old\nfragment").unwrap();
        let (mut follower, _) = LineFollower::tail(reader, 3).unwrap();
        writer.set_len(0).unwrap();
        writer.seek(SeekFrom::Start(0)).unwrap();
        writer.write_all(b"new\n").unwrap();
        assert_eq!(follower.read_new().unwrap(), ReadNew::Truncated);
        assert_eq!(follower.position(), 0);
        assert_eq!(
            follower.read_new().unwrap(),
            ReadNew::Lines(vec!["new".into()])
        );
    }

    #[test]
    fn tail_crosses_chunks_and_decodes_lossily() {
        let (_dir, mut writer, reader) = fixture();
        let long = "x".repeat(20_000);
        writeln!(writer, "ignored\n{long}").unwrap();
        writer.write_all(b"invalid \xff\nfragment").unwrap();
        let (mut follower, lines) = LineFollower::tail(reader, 2).unwrap();
        assert_eq!(lines, [long, "invalid \u{fffd}".into()]);
        writer.write_all(b" done\n").unwrap();
        assert_eq!(
            follower.read_new().unwrap(),
            ReadNew::Lines(vec!["fragment done".into()])
        );
    }

    #[test]
    fn long_burst_exactly_once_in_order() {
        let (_dir, mut writer, reader) = fixture();
        let mut follower = LineFollower::new(reader);
        let expected: Vec<_> = (0..100_000).map(|n| n.to_string()).collect();
        writer
            .write_all(format!("{}\n", expected.join("\n")).as_bytes())
            .unwrap();
        assert_eq!(follower.read_new().unwrap(), ReadNew::Lines(expected));
        assert_eq!(follower.read_new().unwrap(), ReadNew::Lines(vec![]));
    }
}
