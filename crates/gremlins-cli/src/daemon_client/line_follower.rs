use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};

/// An owned byte reader that retains incomplete lines between reads.
pub struct LineFollower<R: Read + Seek> {
    reader: BufReader<R>,
    pos: u64,
    partial: Vec<u8>,
    record_budget: Option<usize>,
    discarding: bool,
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
            record_budget: None,
            discarding: false,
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

    /// Scan Watch history backwards without a total byte limit. Each callback
    /// receives one block's completed records, newest first, without accumulation.
    /// An initial empty callback may decline history; the trailing fragment is
    /// still resolved (or discarded at the record limit) for subsequent reads.
    pub(super) fn watch_tail(
        mut blob: R,
        record_budget: usize,
        mut cancelled: impl FnMut() -> bool,
        mut enough: impl FnMut(&[String]) -> bool,
    ) -> io::Result<Self> {
        let end = blob.seek(SeekFrom::End(0))?;
        let mut follower = Self::new(blob);
        follower.pos = end;
        follower.record_budget = Some(record_budget);
        let mut start = end;
        let mut pending = Vec::new();
        let mut trailing = true;
        let mut oversized = false;
        let mut block = [0; 8192];
        if cancelled() {
            return Err(io::ErrorKind::Interrupted.into());
        }
        let mut stop = enough(&[]);
        loop {
            if start == 0 {
                break;
            }
            let len = start.min(block.len() as u64) as usize;
            start -= len as u64;
            // Do not prefetch beyond the captured EOF.
            let source = follower.reader.get_mut();
            source.seek(SeekFrom::Start(start))?;
            source.read_exact(&mut block[..len])?;
            let mut lines = Vec::new();
            for byte in block[..len]
                .iter()
                .rev()
                .copied()
                .chain((start == 0).then_some(b'\n'))
            {
                if byte == b'\n' {
                    pending.reverse();
                    if trailing {
                        follower.partial = std::mem::take(&mut pending);
                        follower.discarding = oversized;
                        trailing = false;
                    } else if !oversized {
                        lines.push(String::from_utf8_lossy(&pending).into_owned());
                    }
                    pending.clear();
                    oversized = false;
                } else if !oversized {
                    if pending.len() < record_budget {
                        pending.push(byte);
                    } else {
                        pending.clear();
                        oversized = true;
                        if trailing {
                            follower.discarding = true;
                        }
                    }
                }
                if stop && (!trailing || oversized) {
                    return Ok(follower);
                }
            }
            stop |= enough(&lines);
            if stop && (!trailing || oversized) {
                break;
            }
            if start > 0 && cancelled() {
                return Err(io::ErrorKind::Interrupted.into());
            }
        }
        Ok(follower)
    }

    #[cfg(test)]
    pub(crate) fn watch_tail_for_test(
        blob: R,
        cancelled: impl FnMut() -> bool,
        enough: impl FnMut(&[String]) -> bool,
    ) -> io::Result<Self> {
        Self::watch_tail(blob, 1024 * 1024, cancelled, enough)
    }

    /// Read a bounded suffix for Watch. Each callback receives only newly
    /// completed records, newest first. The returned records are chronological.
    /// Stop requests apply only after the trailing fragment's beginning is known.
    #[cfg(test)]
    pub(super) fn bounded_tail(
        mut blob: R,
        budget: usize,
        mut enough: impl FnMut(&[String]) -> bool,
    ) -> io::Result<(Self, Vec<String>)> {
        let end = blob.seek(SeekFrom::End(0))?;
        let mut follower = Self::new(blob);
        follower.record_budget = Some(budget);
        follower.pos = end;
        follower.discarding = end != 0;
        let mut start = end;
        let mut scanned = 0;
        let mut pending = Vec::new();
        let mut trailing = true;
        let mut lines = Vec::new();
        while start > 0 && scanned < budget {
            let len = start.min(8192).min((budget - scanned) as u64) as usize;
            start -= len as u64;
            scanned += len;
            let mut block = vec![0; len];
            // Bypass BufReader: prefetch must not escape the captured suffix.
            let source = follower.reader.get_mut();
            source.seek(SeekFrom::Start(start))?;
            source.read_exact(&mut block)?;
            let first = lines.len();
            for &byte in block.iter().rev() {
                if byte != b'\n' {
                    pending.push(byte);
                    continue;
                }
                pending.reverse();
                if trailing {
                    follower.partial = std::mem::take(&mut pending);
                    follower.discarding = false;
                    trailing = false;
                } else {
                    lines.push(String::from_utf8_lossy(&pending).into_owned());
                    pending.clear();
                }
            }
            if start == 0 {
                pending.reverse();
                if trailing {
                    follower.partial = std::mem::take(&mut pending);
                    follower.discarding = false;
                    trailing = false;
                } else {
                    lines.push(String::from_utf8_lossy(&pending).into_owned());
                }
            }
            if !trailing && enough(&lines[first..]) {
                break;
            }
        }
        lines.reverse();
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
            self.discarding = false;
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
            self.discarding = false;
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
        if self.record_budget.is_some() {
            return self.read_bounded_into(limit, visit);
        }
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

    fn read_bounded_into(
        &mut self,
        mut limit: u64,
        visit: &mut impl FnMut(String),
    ) -> io::Result<()> {
        let mut block = [0; 8192];
        while limit > 0 {
            let len = limit.min(block.len() as u64) as usize;
            let count = self.reader.get_mut().read(&mut block[..len])?;
            if count == 0 {
                break;
            }
            self.pos += count as u64;
            limit -= count as u64;
            self.consume_bounded(&block[..count], visit);
        }
        Ok(())
    }

    fn consume_bounded(&mut self, bytes: &[u8], visit: &mut impl FnMut(String)) {
        let budget = self.record_budget.expect("bounded reader");
        for &byte in bytes {
            if byte == b'\n' {
                if !self.discarding {
                    visit(String::from_utf8_lossy(&self.partial).into_owned());
                }
                self.partial.clear();
                self.discarding = false;
            } else if !self.discarding {
                if self.partial.len() < budget {
                    self.partial.push(byte);
                } else {
                    self.partial.clear();
                    self.discarding = true;
                }
            }
        }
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

    #[derive(Default)]
    struct Counts {
        reads: Vec<(u64, usize)>,
        ends: usize,
    }

    struct CountingSource {
        inner: io::Cursor<Vec<u8>>,
        counts: std::rc::Rc<std::cell::RefCell<Counts>>,
        append: Option<Vec<u8>>,
    }

    impl Read for CountingSource {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.counts
                .borrow_mut()
                .reads
                .push((self.inner.position(), buf.len()));
            if let Some(bytes) = self.append.take() {
                self.inner.get_mut().extend(bytes);
            }
            self.inner.read(buf)
        }
    }

    impl Seek for CountingSource {
        fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
            if matches!(pos, SeekFrom::End(_)) {
                self.counts.borrow_mut().ends += 1;
            }
            self.inner.seek(pos)
        }
    }

    fn counting(bytes: Vec<u8>) -> CountingSource {
        CountingSource {
            inner: io::Cursor::new(bytes),
            counts: Default::default(),
            append: None,
        }
    }

    #[test]
    fn watch_tail_stops_after_one_block() {
        let source = counting(b"row\n".repeat(20_000));
        let counts = source.counts.clone();
        let mut calls = 0;
        let follower = LineFollower::watch_tail(
            source,
            16,
            || false,
            |lines| {
                calls += 1;
                assert!(lines.iter().all(|line| line == "row"));
                !lines.is_empty()
            },
        )
        .unwrap();
        assert_eq!(calls, 2);
        assert_eq!(follower.position(), 80_000);
        assert_eq!(counts.borrow().ends, 1);
        assert_eq!(counts.borrow().reads, [(80_000 - 8192, 8192)]);
    }

    #[test]
    fn watch_tail_skips_oversized_records_and_visits_once_newest_first() {
        let expected: Vec<_> = (0..6000)
            .map(|n| format!("{n}:{}", "x".repeat(19)))
            .collect();
        let bytes = format!("{}\n{}\nnew\n", expected.join("\n"), "z".repeat(30_000));
        let source = counting(bytes.into_bytes());
        let counts = source.counts.clone();
        let mut visited = Vec::new();
        let follower = LineFollower::watch_tail(
            source,
            32,
            || false,
            |lines| {
                visited.extend_from_slice(lines);
                false
            },
        )
        .unwrap();
        let mut wanted = vec!["new".to_owned()];
        wanted.extend(expected.into_iter().rev());
        assert_eq!(visited, wanted);
        assert!(follower.partial.is_empty());
        let counts = counts.borrow();
        assert_eq!(counts.ends, 1);
        assert!(counts.reads.len() > 4);
        assert_eq!(counts.reads.last().unwrap().0, 0);
        assert!(counts.reads.iter().all(|(_, len)| *len <= 8192));
    }

    #[test]
    fn watch_tail_cancels_between_blocks_without_matching_records() {
        let source = counting(format!("old\n{}\n", "x".repeat(40_000)).into_bytes());
        let counts = source.counts.clone();
        let mut checks = 0;
        let mut calls = 0;
        let result = LineFollower::watch_tail(
            source,
            16,
            || {
                checks += 1;
                checks == 3
            },
            |lines| {
                calls += 1;
                assert!(lines.is_empty());
                false
            },
        );
        assert_eq!(result.err().unwrap().kind(), io::ErrorKind::Interrupted);
        assert_eq!(counts.borrow().reads.len(), 2);
        assert_eq!(calls, 3);

        let source = counting(vec![]);
        let counts = source.counts.clone();
        let result = LineFollower::watch_tail(source, 16, || true, |_| panic!("cancelled"));
        assert_eq!(result.err().unwrap().kind(), io::ErrorKind::Interrupted);
        assert!(counts.borrow().reads.is_empty());
    }

    #[test]
    fn watch_tail_zero_history_resolves_partial_and_defers_append_once() {
        for (length, budget) in [(4, 16), (20_000, 25_000), (30_000, 10_000), (1, 0), (0, 0)] {
            let initial = format!("old\n{}", "x".repeat(length)).into_bytes();
            let mut source = counting(initial.clone());
            source.append = Some(b"done\nnext\n".to_vec());
            let counts = source.counts.clone();
            let mut follower = LineFollower::watch_tail(
                source,
                budget,
                || false,
                |lines| {
                    assert!(lines.is_empty());
                    true
                },
            )
            .unwrap();
            assert_eq!(follower.position(), initial.len() as u64);
            assert_eq!(
                follower.partial.len(),
                if length <= budget { length } else { 0 }
            );
            assert_eq!(follower.discarding, length > budget);
            {
                let counts = counts.borrow();
                assert_eq!(counts.ends, 1);
                assert!(counts
                    .reads
                    .iter()
                    .all(|(pos, len)| pos + *len as u64 <= initial.len() as u64));
            }
            let mut expected = Vec::new();
            if length + 4 <= budget {
                expected.push(format!("{}done", "x".repeat(length)));
            }
            if budget >= 4 {
                expected.push("next".into());
            }
            assert_eq!(follower.read_new().unwrap(), ReadNew::Lines(expected));
            assert_eq!(follower.read_new().unwrap(), ReadNew::Lines(vec![]));
        }
    }

    #[test]
    fn watch_tail_handles_empty_source_and_partial_without_delimiter() {
        for bytes in [vec![], b"abcd".to_vec(), b"abcde".to_vec()] {
            let source = counting(bytes.clone());
            let counts = source.counts.clone();
            let mut checks = 0;
            let follower = LineFollower::watch_tail(
                source,
                4,
                || {
                    checks += 1;
                    false
                },
                |lines| {
                    assert!(lines.is_empty());
                    true
                },
            )
            .unwrap();
            assert_eq!(checks, 1);
            assert_eq!(counts.borrow().ends, 1);
            assert_eq!(follower.discarding, bytes.len() > 4);
            assert_eq!(
                follower.partial,
                if bytes.len() <= 4 { bytes } else { vec![] }
            );
        }
    }

    #[test]
    fn watch_tail_defers_concurrent_append_with_history() {
        let mut source = counting(b"one\nfrag".to_vec());
        source.append = Some(b"ment\nnext\n".to_vec());
        let counts = source.counts.clone();
        let mut visited = Vec::new();
        let mut follower = LineFollower::watch_tail(
            source,
            16,
            || false,
            |lines| {
                visited.extend_from_slice(lines);
                false
            },
        )
        .unwrap();
        assert_eq!(visited, ["one"]);
        assert_eq!(counts.borrow().ends, 1);
        assert_eq!(counts.borrow().reads, [(0, 8)]);
        assert_eq!(
            follower.read_new().unwrap(),
            ReadNew::Lines(vec!["fragment".into(), "next".into()])
        );
        assert_eq!(follower.read_new().unwrap(), ReadNew::Lines(vec![]));
    }

    #[test]
    fn bounded_tail_stops_early_and_never_reads_outside_budget() {
        for (budget, stop, expected_bytes) in [(20_000, true, 8192), (10_000, false, 10_000)] {
            let source = counting(b"row\n".repeat(20_000));
            let counts = source.counts.clone();
            let mut calls = 0;
            let (follower, lines) = LineFollower::bounded_tail(source, budget, |lines| {
                calls += 1;
                assert!(lines.iter().all(|line| line == "row"));
                stop
            })
            .unwrap();
            assert_eq!(calls, if stop { 1 } else { 2 });
            assert!(!lines.is_empty());
            assert_eq!(follower.position(), 80_000);
            let counts = counts.borrow();
            assert_eq!(counts.ends, 1);
            assert_eq!(
                counts.reads.iter().map(|(_, len)| len).sum::<usize>(),
                expected_bytes
            );
            for &(pos, len) in &counts.reads {
                assert!(len <= 8192);
                assert!(pos >= 80_000 - budget as u64);
                assert!(pos + len as u64 <= 80_000);
            }
        }
    }

    #[test]
    fn bounded_tail_visits_each_record_once_across_blocks() {
        let expected: Vec<_> = (0..6000)
            .map(|n| format!("{n}:{}", "x".repeat(19)))
            .collect();
        let bytes = format!("{}\n", expected.join("\n")).into_bytes();
        let mut visited = Vec::new();
        let (_, lines) = LineFollower::bounded_tail(counting(bytes.clone()), bytes.len(), |new| {
            visited.extend_from_slice(new);
            false
        })
        .unwrap();
        assert_eq!(lines, expected);
        visited.reverse();
        assert_eq!(visited, expected);
    }

    #[test]
    fn bounded_stop_retains_long_trailing_partial_until_known_or_budget() {
        for (length, budget, retained) in [(20_000, 30_000, true), (30_000, 20_000, false)] {
            let (_dir, mut writer, reader) = fixture();
            writer.write_all(b"old\n").unwrap();
            writer.write_all(&vec![b'x'; length]).unwrap();
            let (mut follower, lines) =
                LineFollower::bounded_tail(reader, budget, |_| true).unwrap();
            assert_eq!(lines, if retained { vec!["old"] } else { vec![] });
            assert_eq!(follower.partial.len(), if retained { length } else { 0 });
            assert_eq!(follower.discarding, !retained);
            writer.write_all(b"done\nnext\n").unwrap();
            let mut expected = Vec::new();
            if retained {
                expected.push(format!("{}done", "x".repeat(length)));
            }
            expected.push("next".into());
            assert_eq!(follower.read_new().unwrap(), ReadNew::Lines(expected));
        }
    }

    #[test]
    fn bounded_tail_drops_cut_record_even_at_line_boundary() {
        for bytes in [b"old\ncut\nok\n".as_slice(), b"old!cut\nok\n"] {
            let (_, lines) =
                LineFollower::bounded_tail(counting(bytes.to_vec()), 7, |_| false).unwrap();
            assert_eq!(lines, ["ok"]);
        }
        let (_, lines) =
            LineFollower::bounded_tail(counting(b"a\n\xff\n".to_vec()), 10, |_| false).unwrap();
        assert_eq!(lines, ["a", "\u{fffd}"]);
    }

    #[test]
    fn bounded_pending_discards_whole_oversized_record() {
        let (_dir, mut writer, reader) = fixture();
        writer.write_all(b"unknown beginning").unwrap();
        let (mut follower, lines) = LineFollower::bounded_tail(reader, 4, |_| false).unwrap();
        assert!(lines.is_empty());
        assert!(follower.partial.is_empty());
        writer.write_all(b"suffix\nok\nabcd").unwrap();
        assert_eq!(
            follower.read_new().unwrap(),
            ReadNew::Lines(vec!["ok".into()])
        );
        assert_eq!(follower.partial, b"abcd");
        writer.write_all(b"e").unwrap();
        assert_eq!(follower.read_new().unwrap(), ReadNew::Lines(vec![]));
        assert!(follower.partial.is_empty());
        writer.write_all(b"suffix\nyes\n1234\n").unwrap();
        assert_eq!(
            follower.read_new().unwrap(),
            ReadNew::Lines(vec!["yes".into(), "1234".into()])
        );
    }

    #[test]
    fn bounded_tail_defers_concurrent_completion_exactly_once() {
        let initial = b"one\nfrag";
        let mut source = counting(initial.to_vec());
        source.append = Some(b"ment\nnext\n".to_vec());
        let counts = source.counts.clone();
        let (mut follower, lines) = LineFollower::bounded_tail(source, 64, |_| false).unwrap();
        assert_eq!(lines, ["one"]);
        assert_eq!(follower.position(), initial.len() as u64);
        assert_eq!(counts.borrow().reads, [(0, initial.len())]);
        assert_eq!(counts.borrow().ends, 1);
        assert_eq!(
            follower.read_new().unwrap(),
            ReadNew::Lines(vec!["fragment".into(), "next".into()])
        );
        assert_eq!(follower.read_new().unwrap(), ReadNew::Lines(vec![]));
    }

    #[test]
    fn bounded_zero_budget_discards_existing_partial_but_empty_source_is_known() {
        let source = counting(b"unknown".to_vec());
        let counts = source.counts.clone();
        let (follower, lines) =
            LineFollower::bounded_tail(source, 0, |_| panic!("no bytes")).unwrap();
        assert!(lines.is_empty());
        assert!(counts.borrow().reads.is_empty());
        assert!(follower.discarding);
        let (follower, _) = LineFollower::bounded_tail(counting(vec![]), 4, |_| false).unwrap();
        assert!(!follower.discarding);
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
