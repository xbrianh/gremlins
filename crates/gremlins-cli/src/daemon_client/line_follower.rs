use std::{future::Future, io, ops::Range};

use gremlins::{
    executor::state::contracts::{StateError, StreamChunk},
    StreamReader,
};

pub(crate) trait RangeSource {
    fn chunk(&mut self, range: Range<u64>) -> impl Future<Output = io::Result<StreamChunk>> + Send;
}

impl RangeSource for StreamReader {
    async fn chunk(&mut self, range: Range<u64>) -> io::Result<StreamChunk> {
        StreamReader::chunk(self, range)
            .await
            .map_err(|error| match error {
                StateError::Io(error) => error,
                error => io::Error::other(error),
            })
    }
}

async fn read_chunk<R: RangeSource>(source: &mut R, range: Range<u64>) -> io::Result<StreamChunk> {
    loop {
        match source.chunk(range.clone()).await {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            result => return result,
        }
    }
}

/// An owned byte reader that retains incomplete lines between reads.
pub struct LineFollower<R: RangeSource> {
    source: R,
    buffer: Vec<u8>,
    buffered: usize,
    pos: u64,
    partial: Vec<u8>,
    record_budget: Option<usize>,
    discarding: bool,
}

struct BackwardBlocks<'a, R> {
    source: &'a mut R,
    start: u64,
    block: Vec<u8>,
}

impl<'a, R: RangeSource> BackwardBlocks<'a, R> {
    fn new(source: &'a mut R, end: u64) -> Self {
        Self {
            source,
            start: end,
            block: Vec::new(),
        }
    }

    async fn next(&mut self) -> io::Result<Option<(&[u8], bool)>> {
        if self.start == 0 {
            return Ok(None);
        }
        let len = self.start.min(8192) as usize;
        self.start -= len as u64;
        // Do not prefetch beyond the captured EOF.
        self.block = read_chunk(self.source, self.start..self.start + len as u64)
            .await?
            .bytes;
        if self.block.len() != len {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        Ok(Some((&self.block[..len], self.start == 0)))
    }
}

struct BackwardRecords {
    pending: Vec<u8>,
    trailing: bool,
    oversized: bool,
    budget: usize,
    partial: Vec<u8>,
    discarding: bool,
}

impl BackwardRecords {
    fn new(budget: usize) -> Self {
        Self {
            pending: Vec::new(),
            trailing: true,
            oversized: false,
            budget,
            partial: Vec::new(),
            discarding: false,
        }
    }

    fn trailing_resolved(&self) -> bool {
        !self.trailing || self.oversized
    }

    fn consume(&mut self, block: &[u8], beginning: bool, stop: bool) -> Vec<String> {
        let mut lines = Vec::new();
        for byte in block
            .iter()
            .rev()
            .copied()
            .chain(beginning.then_some(b'\n'))
        {
            if byte == b'\n' {
                self.pending.reverse();
                if self.trailing {
                    self.partial = std::mem::take(&mut self.pending);
                    self.discarding = self.oversized;
                    self.trailing = false;
                } else if !self.oversized {
                    lines.push(String::from_utf8_lossy(&self.pending).into_owned());
                }
                self.pending.clear();
                self.oversized = false;
            } else {
                retain_byte(&mut self.pending, &mut self.oversized, self.budget, byte);
                if self.trailing && self.oversized {
                    self.discarding = true;
                }
            }
            if stop && self.trailing_resolved() {
                break;
            }
        }
        lines
    }
}

fn retain_byte(partial: &mut Vec<u8>, discarding: &mut bool, budget: usize, byte: u8) {
    if *discarding {
        return;
    }
    if partial.len() < budget {
        partial.push(byte);
    } else {
        partial.clear();
        *discarding = true;
    }
}

impl<R: RangeSource> LineFollower<R> {
    /// Start at the beginning.
    pub fn new(blob: R) -> Self {
        Self {
            source: blob,
            buffer: Vec::new(),
            buffered: 0,
            pos: 0,
            partial: Vec::new(),
            record_budget: None,
            discarding: false,
        }
    }

    /// Scan Watch history backwards without a total byte limit. Each callback
    /// receives one block's completed records, newest first, without accumulation.
    /// An initial empty callback may decline history; the trailing fragment is
    /// still resolved (or discarded at the record limit) for subsequent reads.
    pub(super) async fn watch_tail(
        mut blob: R,
        record_budget: usize,
        mut cancelled: impl FnMut() -> bool,
        mut enough: impl FnMut(&[String]) -> bool,
    ) -> io::Result<Self> {
        let end = blob.chunk(0..0).await?.len;
        let mut follower = Self::new(blob);
        follower.pos = end;
        follower.record_budget = Some(record_budget);
        let mut blocks = BackwardBlocks::new(&mut follower.source, end);
        let mut records = BackwardRecords::new(record_budget);
        if cancelled() {
            return Err(io::ErrorKind::Interrupted.into());
        }
        let mut stop = enough(&[]);
        while let Some((block, beginning)) = blocks.next().await? {
            let lines = records.consume(block, beginning, stop);
            if stop && records.trailing_resolved() {
                break;
            }
            stop |= enough(&lines);
            if stop && records.trailing_resolved() {
                break;
            }
            if !beginning && cancelled() {
                return Err(io::ErrorKind::Interrupted.into());
            }
        }
        follower.partial = records.partial;
        follower.discarding = records.discarding;
        Ok(follower)
    }

    /// Scan late Watch output forward through one captured EOF.
    pub(super) async fn watch_scan(
        blob: R,
        record_budget: usize,
        cancelled: impl FnMut() -> bool,
        mut visit: impl FnMut(String),
    ) -> io::Result<Self> {
        let mut follower = Self::new(blob);
        follower.record_budget = Some(record_budget);
        let end = follower.end_position().await?;
        follower
            .read_bounded_into(end, cancelled, &mut visit)
            .await?;
        Ok(follower)
    }

    #[cfg(test)]
    pub(crate) async fn watch_tail_for_test(
        blob: R,
        cancelled: impl FnMut() -> bool,
        enough: impl FnMut(&[String]) -> bool,
    ) -> io::Result<Self> {
        Self::watch_tail(blob, 1024 * 1024, cancelled, enough).await
    }

    /// Scan complete lines through the current EOF without collecting the log.
    /// Keep a trailing fragment and defer concurrent appends to the next read.
    pub async fn scan(blob: R, mut visit: impl FnMut(String)) -> io::Result<Self> {
        let mut follower = Self::new(blob);
        let end = follower.end_position().await?;
        follower.read_bytes_into(end, &mut visit).await?;
        Ok(follower)
    }

    /// Return the next complete raw line and its starting byte offset.
    /// Incomplete bytes, including those read before an error, stay owned here.
    pub(super) async fn next_line(&mut self) -> io::Result<Option<(u64, Vec<u8>)>> {
        let start = self.pos - self.partial.len() as u64;
        loop {
            if self.buffered == self.buffer.len() {
                self.buffer = read_chunk(&mut self.source, self.pos..self.pos.saturating_add(8192))
                    .await?
                    .bytes;
                self.buffered = 0;
                if self.buffer.is_empty() {
                    break;
                }
            }
            let available = &self.buffer[self.buffered..];
            let count = available
                .iter()
                .position(|&byte| byte == b'\n')
                .map_or(available.len(), |offset| offset + 1);
            self.partial.extend_from_slice(&available[..count]);
            self.buffered += count;
            self.pos += count as u64;
            if self.partial.last() == Some(&b'\n') {
                break;
            }
        }
        if self.partial.last() != Some(&b'\n') {
            return Ok(None);
        }
        self.partial.pop();
        Ok(Some((start, std::mem::take(&mut self.partial))))
    }

    /// Read appended bytes, returning complete lines only.
    pub async fn read_new(&mut self) -> io::Result<Vec<String>> {
        self.read_bytes(u64::MAX).await
    }

    pub(super) async fn end_position(&mut self) -> io::Result<u64> {
        Ok(self.source.chunk(0..0).await?.len)
    }

    /// Read at most `limit` bytes, stopping at a previously captured boundary.
    pub(super) async fn read_chunk(
        &mut self,
        limit: u64,
        end: u64,
    ) -> io::Result<(Vec<String>, bool)> {
        let lines = self
            .read_bytes(limit.min(end.saturating_sub(self.pos)))
            .await?;
        Ok((lines, self.pos >= end))
    }

    async fn read_bytes(&mut self, limit: u64) -> io::Result<Vec<String>> {
        let mut lines = Vec::new();
        self.read_bytes_into(limit, &mut |line| lines.push(line))
            .await?;
        Ok(lines)
    }

    async fn read_bytes_into(
        &mut self,
        limit: u64,
        visit: &mut impl FnMut(String),
    ) -> io::Result<()> {
        self.buffer.clear();
        self.buffered = 0;
        if self.record_budget.is_some() {
            return self.read_bounded_into(limit, || false, visit).await;
        }
        let mut remaining = limit;
        while remaining > 0 {
            let bytes = read_chunk(
                &mut self.source,
                self.pos..self.pos.saturating_add(remaining.min(8192)),
            )
            .await?
            .bytes;
            if bytes.is_empty() {
                break;
            }
            self.pos += bytes.len() as u64;
            remaining -= bytes.len() as u64;
            for byte in bytes {
                if byte == b'\n' {
                    visit(String::from_utf8_lossy(&self.partial).into_owned());
                    self.partial.clear();
                } else {
                    self.partial.push(byte);
                }
            }
        }
        Ok(())
    }

    async fn read_bounded_into(
        &mut self,
        mut limit: u64,
        mut cancelled: impl FnMut() -> bool,
        visit: &mut impl FnMut(String),
    ) -> io::Result<()> {
        loop {
            if cancelled() {
                return Err(io::ErrorKind::Interrupted.into());
            }
            if limit == 0 {
                break;
            }
            let len = limit.min(8192);
            let block = self
                .source
                .chunk(self.pos..self.pos.saturating_add(len))
                .await?
                .bytes;
            let count = block.len();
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
            } else {
                retain_byte(&mut self.partial, &mut self.discarding, budget, byte);
            }
        }
    }

    #[cfg(test)]
    pub fn position(&self) -> u64 {
        self.pos
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs::{File, OpenOptions},
        io::{Read, Seek, SeekFrom, Write},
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
        counts: std::sync::Arc<std::sync::Mutex<Counts>>,
        append: Option<Vec<u8>>,
    }

    impl RangeSource for File {
        async fn chunk(&mut self, range: Range<u64>) -> io::Result<StreamChunk> {
            let len = self.metadata()?.len();
            self.seek(SeekFrom::Start(range.start))?;
            let mut bytes = vec![
                0;
                range
                    .end
                    .saturating_sub(range.start)
                    .min(len.saturating_sub(range.start)) as usize
            ];
            self.read_exact(&mut bytes)?;
            Ok(StreamChunk { bytes, len })
        }
    }

    impl RangeSource for CountingSource {
        async fn chunk(&mut self, range: Range<u64>) -> io::Result<StreamChunk> {
            if range == (0..0) {
                self.counts.lock().unwrap().ends += 1;
            } else {
                self.counts
                    .lock()
                    .unwrap()
                    .reads
                    .push((range.start, (range.end - range.start) as usize));
                if let Some(bytes) = self.append.take() {
                    self.inner.get_mut().extend(bytes);
                }
            }
            let len = self.inner.get_ref().len() as u64;
            let start = range.start.min(len) as usize;
            let end = range.end.min(len) as usize;
            Ok(StreamChunk {
                bytes: self.inner.get_ref()[start..end].to_vec(),
                len,
            })
        }
    }

    fn counting(bytes: Vec<u8>) -> CountingSource {
        CountingSource {
            inner: io::Cursor::new(bytes),
            counts: Default::default(),
            append: None,
        }
    }

    #[tokio::test]
    async fn watch_tail_stops_after_one_block() {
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
        .await
        .unwrap();
        assert_eq!(calls, 2);
        assert_eq!(follower.position(), 80_000);
        assert_eq!(counts.lock().unwrap().ends, 1);
        assert_eq!(counts.lock().unwrap().reads, [(80_000 - 8192, 8192)]);
    }

    #[tokio::test]
    async fn watch_tail_skips_oversized_records_and_visits_once_newest_first() {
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
        .await
        .unwrap();
        let mut wanted = vec!["new".to_owned()];
        wanted.extend(expected.into_iter().rev());
        assert_eq!(visited, wanted);
        assert!(follower.partial.is_empty());
        let counts = counts.lock().unwrap();
        assert_eq!(counts.ends, 1);
        assert!(counts.reads.len() > 4);
        assert_eq!(counts.reads.last().unwrap().0, 0);
        assert!(counts.reads.iter().all(|(_, len)| *len <= 8192));
    }

    #[tokio::test]
    async fn watch_tail_cancels_between_blocks_without_matching_records() {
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
        )
        .await;
        assert_eq!(result.err().unwrap().kind(), io::ErrorKind::Interrupted);
        assert_eq!(counts.lock().unwrap().reads.len(), 2);
        assert_eq!(calls, 3);

        let source = counting(vec![]);
        let counts = source.counts.clone();
        let result = LineFollower::watch_tail(source, 16, || true, |_| panic!("cancelled")).await;
        assert_eq!(result.err().unwrap().kind(), io::ErrorKind::Interrupted);
        assert!(counts.lock().unwrap().reads.is_empty());
    }

    #[tokio::test]
    async fn watch_tail_zero_history_resolves_partial_and_defers_append_once() {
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
            .await
            .unwrap();
            assert_eq!(follower.position(), initial.len() as u64);
            assert_eq!(
                follower.partial.len(),
                if length <= budget { length } else { 0 }
            );
            assert_eq!(follower.discarding, length > budget);
            {
                let counts = counts.lock().unwrap();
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
            assert_eq!(follower.read_new().await.unwrap(), expected);
            assert_eq!(follower.read_new().await.unwrap(), Vec::<String>::new());
        }
    }

    #[tokio::test]
    async fn watch_tail_handles_empty_source_and_partial_without_delimiter() {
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
            .await
            .unwrap();
            assert_eq!(checks, 1);
            assert_eq!(counts.lock().unwrap().ends, 1);
            assert_eq!(follower.discarding, bytes.len() > 4);
            assert_eq!(
                follower.partial,
                if bytes.len() <= 4 { bytes } else { vec![] }
            );
        }
    }

    #[tokio::test]
    async fn watch_tail_defers_concurrent_append_with_history() {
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
        .await
        .unwrap();
        assert_eq!(visited, ["one"]);
        assert_eq!(counts.lock().unwrap().ends, 1);
        assert_eq!(counts.lock().unwrap().reads, [(0, 8)]);
        assert_eq!(
            follower.read_new().await.unwrap(),
            vec!["fragment".to_string(), "next".to_string()]
        );
        assert_eq!(follower.read_new().await.unwrap(), Vec::<String>::new());
    }

    #[tokio::test]
    async fn scan_visits_lines_and_retains_fragment_for_follow() {
        let (_dir, mut writer, reader) = fixture();
        writer.write_all(b"one\ntwo\nfrag").unwrap();
        let mut lines = Vec::new();
        let mut follower = LineFollower::scan(reader, |line| lines.push(line))
            .await
            .unwrap();
        assert_eq!(lines, ["one", "two"]);
        assert_eq!(follower.position(), 12);
        writer.write_all(b"ment\nthree\n").unwrap();
        assert_eq!(
            follower.read_new().await.unwrap(),
            vec!["fragment".to_string(), "three".to_string()]
        );
    }

    #[tokio::test]
    async fn read_resumes_once_after_mid_line_error() {
        struct FailingSource {
            inner: io::Cursor<Vec<u8>>,
            failed: bool,
        }

        impl RangeSource for FailingSource {
            async fn chunk(&mut self, range: Range<u64>) -> io::Result<StreamChunk> {
                if range.start == 3 && !self.failed {
                    self.failed = true;
                    return Err(io::Error::other("read failed mid-line"));
                }
                let len = self.inner.get_ref().len() as u64;
                let end = if self.failed {
                    range.end
                } else {
                    range.end.min(range.start + 3)
                }
                .min(len);
                let start = range.start.min(len);
                Ok(StreamChunk {
                    bytes: self.inner.get_ref()[start as usize..end as usize].to_vec(),
                    len,
                })
            }
        }

        let mut follower = LineFollower::new(FailingSource {
            inner: io::Cursor::new(b"abcdef\n".to_vec()),
            failed: false,
        });
        assert!(follower.read_new().await.is_err());
        assert_eq!(follower.read_new().await.unwrap(), ["abcdef"]);
        assert!(follower.read_new().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn partial_line() {
        let (_dir, mut writer, reader) = fixture();
        let mut follower = LineFollower::new(reader);
        writer.write_all(b"abc").unwrap();
        assert_eq!(follower.read_new().await.unwrap(), Vec::<String>::new());
        writer.write_all(b"def\n").unwrap();
        assert_eq!(
            follower.read_new().await.unwrap(),
            vec!["abcdef".to_string()]
        );
    }

    #[tokio::test]
    async fn long_burst_exactly_once_in_order() {
        let (_dir, mut writer, reader) = fixture();
        let mut follower = LineFollower::new(reader);
        let expected: Vec<_> = (0..100_000).map(|n| n.to_string()).collect();
        writer
            .write_all(format!("{}\n", expected.join("\n")).as_bytes())
            .unwrap();
        assert_eq!(follower.read_new().await.unwrap(), expected);
        assert_eq!(follower.read_new().await.unwrap(), Vec::<String>::new());
    }
}
