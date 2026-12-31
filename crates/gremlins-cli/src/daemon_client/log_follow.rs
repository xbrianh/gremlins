use super::LineFollower;
use gremlins::events::CorrId;
use gremlins::executor::gremlin::GremlinView;
use gremlins::{log_record::LogRecord, StreamReader};
use std::{
    collections::VecDeque,
    str::FromStr,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

const WATCH_RECORD_BUDGET: usize = 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    Text,
    Json,
}

impl Format {
    pub fn render(self, record: &LogRecord, owner: &str, mut emit: impl FnMut(String)) {
        match self {
            Self::Text => record.render_text_lines(owner).for_each(emit),
            Self::Json => {
                emit(serde_json::to_string(record).expect("decoded log record must serialize"));
            }
        }
    }
}

#[derive(Debug)]
struct LogFilter {
    corr: Option<CorrId>,
    /// Admit only records whose run is exactly the filter's run (no child runs).
    exact_run: bool,
}

impl LogFilter {
    fn parse(owner: &str, filter: Option<&str>) -> Result<Self, String> {
        filter
            .map(|value| {
                CorrId::from_str(value)
                    .map_err(|error| format!("invalid correlation filter {value:?}: {error}"))
            })
            .transpose()
            .and_then(|corr| Self::typed(owner, corr, false))
    }

    fn typed(owner: &str, corr: Option<CorrId>, exact_run: bool) -> Result<Self, String> {
        corr.map(|corr| {
            let value = corr.to_string();
            if corr.daemon().is_some() {
                return Err(format!(
                    "correlation filter {value:?} is daemon-scoped and outside this gremlin's log"
                ));
            }
            match corr.run() {
                None => Ok(corr.with_run(owner)),
                Some(run) if gremlins::run_identity::relative_run(owner, run).is_some() => Ok(corr),
                Some(_) => Err(format!(
                    "correlation filter {value:?} is outside this gremlin's log"
                )),
            }
        })
        .transpose()
        .map(|corr| Self { corr, exact_run })
    }

    fn admits(&self, record: &LogRecord) -> bool {
        match &self.corr {
            Some(filter) => {
                record.corr_id.matches_prefix(filter)
                    && (!self.exact_run || record.corr_id.run() == filter.run())
            }
            None => true,
        }
    }
}

fn emit_record(
    raw_line: &str,
    format: Format,
    owner: &str,
    filter: &LogFilter,
    record_admission: fn(&LogRecord) -> bool,
    sink: impl FnMut(String),
) {
    if let Ok(record) = LogRecord::decode(raw_line) {
        if filter.admits(&record) && record_admission(&record) {
            format.render(&record, owner, sink);
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum End {
    Finished(Option<i32>),
    Error(String),
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Tick {
    pub lines: Vec<String>,
    pub end: Option<End>,
}

/// Follows a persisted run through a read-only view, rendering lines and terminal status.
pub struct LogFollow {
    gremlin: GremlinView,
    follower: Option<LineFollower<StreamReader>>,
    ended: bool,
    tail: Option<usize>,
    format: Format,
    filter: LogFilter,
    record_admission: fn(&LogRecord) -> bool,
    watch: Option<fn(&[String], usize) -> bool>,
    cancelled: Arc<AtomicBool>,
}

/// A compact chronological seed. Adjacent agent deltas carry no independent
/// display state: retain their text, not one JSON envelope per token. Retain at
/// most the pane plus its oldest-fragment safety row within each text run.
///
/// Logical lines are retained whole, without byte truncation.
struct WatchHistory {
    records: VecDeque<HistoryRecord>,
    rows: usize,
    visible_rows: usize,
    formatter_states: usize,
}

struct HistoryRecord {
    record: LogRecord,
    text: Option<HistoryText>,
}

/// Backward scanning appends here, rather than repeatedly copying the newer
/// suffix. Only newly encountered characters need row accounting.
struct HistoryText {
    reversed: String,
    completed_rows: usize,
    row_visible: bool,
    rows: usize,
}

impl HistoryText {
    fn new(rows: usize) -> Self {
        Self {
            reversed: String::new(),
            completed_rows: 0,
            row_visible: false,
            rows,
        }
    }

    fn prepend(&mut self, text: &str) {
        for ch in text.chars().rev() {
            if self.completed_rows == self.rows {
                break;
            }
            self.reversed.push(ch);
            if ch == '\n' {
                self.completed_rows += usize::from(self.row_visible);
                self.row_visible = false;
            } else {
                self.row_visible |= !ch.is_whitespace();
            }
        }
    }

    fn text(&self) -> String {
        self.reversed.chars().rev().collect()
    }
}

impl WatchHistory {
    fn new(height: usize) -> Self {
        Self {
            records: VecDeque::new(),
            rows: height.saturating_add(1),
            visible_rows: 0,
            formatter_states: 0,
        }
    }

    fn prepend(&mut self, mut record: LogRecord) {
        use gremlins::events::EventKind;
        if let Some(newer) = self.records.front_mut() {
            if stream_identity(&record) == stream_identity(&newer.record) {
                let older = match (&record.event, &newer.record.event) {
                    (EventKind::StreamChunk { text }, EventKind::StreamChunk { .. })
                    | (EventKind::ReasoningChunk { text }, EventKind::ReasoningChunk { .. }) => {
                        Some(text)
                    }
                    _ => None,
                };
                if let Some(older) = older {
                    let text = newer.text.as_mut().expect("text run");
                    let before = text.completed_rows + usize::from(text.row_visible);
                    text.prepend(older);
                    self.visible_rows +=
                        text.completed_rows + usize::from(text.row_visible) - before;
                    return;
                }
            }
        }
        // Record count is not display progress: blank exec output may span
        // arbitrarily many blocks without adding a row or changing state.
        let invocation_changed = self
            .records
            .front()
            .is_none_or(|newer| stream_identity(&record) != stream_identity(&newer.record));
        match &record.event {
            EventKind::ExecOutput { text, .. } => {
                self.visible_rows += text.lines().filter(|line| !line.trim().is_empty()).count();
                self.formatter_states += usize::from(invocation_changed);
            }
            _ => self.formatter_states += 1,
        }
        let text = match &mut record.event {
            EventKind::StreamChunk { text } | EventKind::ReasoningChunk { text } => {
                let mut retained = HistoryText::new(self.rows);
                retained.prepend(text);
                self.visible_rows += retained.completed_rows + usize::from(retained.row_visible);
                // Drop the original allocation, including a potentially huge
                // discarded prefix; clear() would retain its capacity.
                *text = String::new();
                Some(retained)
            }
            _ => None,
        };
        self.records.push_front(HistoryRecord { record, text });
    }

    fn lines(&self) -> Vec<String> {
        self.records
            .iter()
            .map(|entry| {
                let mut record = entry.record.clone();
                if let Some(retained) = &entry.text {
                    use gremlins::events::EventKind;
                    match &mut record.event {
                        EventKind::StreamChunk { text } | EventKind::ReasoningChunk { text } => {
                            *text = retained.text();
                        }
                        _ => unreachable!("text run"),
                    }
                }
                serde_json::to_string(&record).expect("decoded log record must serialize")
            })
            .collect()
    }
}

// Match StreamPane's invocation identity, not task/turn/tool correlation fields.
fn stream_identity(record: &LogRecord) -> Option<(&str, &str, &str)> {
    Some((
        record.corr_id.run()?,
        record.corr_id.stage().unwrap_or_default(),
        record.corr_id.stage_run_id()?,
    ))
}

fn admit_all(_: &LogRecord) -> bool {
    true
}

#[derive(Default)]
struct HistoryProbe {
    admitted_bytes: usize,
    next_probe: usize,
    previous_shape: (usize, usize),
}

impl HistoryProbe {
    fn admit(&mut self, bytes: usize) {
        self.admitted_bytes = self.admitted_bytes.saturating_add(bytes);
    }

    fn ready(&mut self, history: &WatchHistory) -> bool {
        let shape = (history.visible_rows, history.formatter_states);
        // Probe row/boundary progress immediately, and byte-only growth geometrically.
        if shape == self.previous_shape && self.admitted_bytes < self.next_probe {
            return false;
        }
        self.previous_shape = shape;
        self.next_probe = self.admitted_bytes.saturating_mul(2);
        true
    }
}

impl LogFollow {
    pub async fn start(
        id: &str,
        tail: Option<usize>,
        format: Format,
        filter: Option<&str>,
    ) -> Result<(Self, Vec<String>), String> {
        let filter = LogFilter::parse(id, filter)?;
        let gremlin = Self::open_run(id).await?;
        let mut follow = Self {
            gremlin,
            follower: None,
            ended: false,
            tail,
            format,
            filter,
            record_admission: admit_all,
            watch: None,
            cancelled: Arc::default(),
        };
        let blob = follow
            .gremlin
            .open_log()
            .await
            .map_err(|error| error.to_string())?;
        tokio::task::spawn_blocking(move || {
            let lines = follow.open(blob)?;
            Ok((follow, lines))
        })
        .await
        .map_err(|error| error.to_string())?
    }

    /// Watch searches backward until it has enough formatted output rows.
    /// `enough` receives cached admitted JSON records in chronological order,
    /// on row/boundary progress, or geometric byte growth without row progress.
    pub async fn start_watch_cancellable(
        id: &str,
        height: usize,
        filter: Option<CorrId>,
        exact_run: bool,
        predicate: fn(&LogRecord) -> bool,
        enough: fn(&[String], usize) -> bool,
        cancelled: Arc<AtomicBool>,
    ) -> Result<(Self, Vec<String>), String> {
        let filter = LogFilter::typed(id, filter, exact_run)?;
        let gremlin = Self::open_run(id).await?;
        let mut follow = Self {
            gremlin,
            follower: None,
            ended: false,
            tail: Some(height),
            format: Format::Json,
            filter,
            record_admission: predicate,
            watch: Some(enough),
            cancelled,
        };
        let blob = follow
            .gremlin
            .open_log()
            .await
            .map_err(|error| error.to_string())?;
        tokio::task::spawn_blocking(move || {
            let lines = follow.open(blob)?;
            Ok((follow, lines))
        })
        .await
        .map_err(|error| error.to_string())?
    }

    fn emit(&self, raw_line: &str, sink: impl FnMut(String)) {
        emit_record(
            raw_line,
            self.format,
            self.id(),
            &self.filter,
            self.record_admission,
            sink,
        );
    }

    async fn open_run(id: &str) -> Result<GremlinView, String> {
        GremlinView::from(id)
            .await
            .map_err(|error| error.to_string())
    }

    fn open(&mut self, blob: Option<StreamReader>) -> Result<Vec<String>, String> {
        match blob {
            Some(blob) if self.watch.is_some() => self.open_watch(blob),
            Some(blob) => self.open_tail(blob),
            None => Ok(Vec::new()),
        }
    }

    fn open_watch(&mut self, blob: StreamReader) -> Result<Vec<String>, String> {
        let height = self.tail.unwrap_or_default();
        let enough = self.watch.expect("Watch callback");
        let mut history = WatchHistory::new(height);
        let mut probe = HistoryProbe::default();
        let follower = LineFollower::watch_tail(
            blob,
            WATCH_RECORD_BUDGET,
            || self.cancelled.load(Ordering::Relaxed),
            |records| {
                if height == 0 {
                    return true;
                }
                let mut changed = false;
                for raw in records {
                    if let Ok(record) = LogRecord::decode(raw) {
                        if self.filter.admits(&record) && (self.record_admission)(&record) {
                            probe.admit(raw.len());
                            history.prepend(record);
                            changed = true;
                        }
                    }
                }
                changed && probe.ready(&history) && enough(&history.lines(), height)
            },
        )
        .map_err(|error| error.to_string())?;
        let lines = history.lines();
        self.follower = Some(follower);
        Ok(lines)
    }

    fn open_tail(&mut self, blob: StreamReader) -> Result<Vec<String>, String> {
        // Rendered tails cannot use raw-record counts: one record can
        // produce many lines or none. Scan once, retaining only the tail.
        let tail = self.tail;
        let mut lines = VecDeque::new();
        let follower = LineFollower::scan(blob, |record| {
            // Still scan to EOF so subsequent ticks see only new records.
            if tail == Some(0) {
                return;
            }
            self.emit(&record, |line| {
                if tail == Some(lines.len()) {
                    lines.pop_front();
                }
                lines.push_back(line);
            });
        })
        .map_err(|error| error.to_string())?;
        self.follower = Some(follower);
        Ok(lines.into_iter().collect())
    }

    fn open_new(&mut self, blob: Option<StreamReader>) -> Result<Vec<String>, String> {
        let Some(blob) = blob else {
            return Ok(Vec::new());
        };
        let mut lines = Vec::new();
        let cancelled = self.watch.as_ref().map(|_| self.cancelled.as_ref());
        let follower = Self::initialize_reader(blob, cancelled, |raw| {
            self.emit(&raw, |line| lines.push(line))
        })?;
        self.follower = Some(follower);
        Ok(lines)
    }

    fn initialize_reader(
        blob: StreamReader,
        cancelled: Option<&AtomicBool>,
        mut visit: impl FnMut(String),
    ) -> Result<LineFollower<StreamReader>, String> {
        if let Some(cancelled) = cancelled {
            LineFollower::watch_scan(
                blob,
                WATCH_RECORD_BUDGET,
                || cancelled.load(Ordering::Relaxed),
                visit,
            )
            .map_err(|error| error.to_string())
        } else {
            let mut follower = LineFollower::new(blob);
            for raw in follower.read_new().map_err(|error| error.to_string())? {
                visit(raw);
            }
            Ok(follower)
        }
    }

    /// Retry a Watch reader whose log was initially absent.
    pub async fn retry_watch(self) -> Result<(Self, Vec<String>), String> {
        self.retry_watch_with(Self::open_new).await
    }

    async fn retry_watch_with(
        mut self,
        open: impl FnOnce(&mut Self, Option<StreamReader>) -> Result<Vec<String>, String>
            + Send
            + 'static,
    ) -> Result<(Self, Vec<String>), String> {
        let done = self
            .gremlin
            .is_finished()
            .await
            .map_err(|error| error.to_string())?;
        let blob = self
            .gremlin
            .open_log()
            .await
            .map_err(|error| error.to_string())?;
        tokio::task::spawn_blocking(move || {
            let lines = open(&mut self, blob)?;
            if !self.has_reader() && done {
                self.ended = true;
            }
            Ok((self, lines))
        })
        .await
        .map_err(|error| error.to_string())?
    }

    pub fn is_ended(&self) -> bool {
        self.ended
    }

    pub fn has_reader(&self) -> bool {
        self.follower.is_some()
    }

    pub fn id(&self) -> &str {
        self.gremlin.id().as_str()
    }

    async fn read_new(&mut self) -> Result<Vec<String>, String> {
        let mut follower = self.follower.take();
        let blob = if follower.is_none() {
            self.gremlin
                .open_log()
                .await
                .map_err(|error| error.to_string())?
        } else {
            None
        };
        let cancelled = self.watch.as_ref().map(|_| self.cancelled.clone());
        let (next, raw) = tokio::task::spawn_blocking(move || {
            let mut lines = Vec::new();
            if let Some(reader) = &mut follower {
                lines = reader.read_new().map_err(|error| error.to_string())?;
            } else if let Some(blob) = blob {
                follower = Some(Self::initialize_reader(
                    blob,
                    cancelled.as_deref(),
                    |line| lines.push(line),
                )?);
            }
            Ok::<_, String>((follower, lines))
        })
        .await
        .map_err(|error| error.to_string())??;
        self.follower = next;
        let mut lines = Vec::new();
        for raw in raw {
            self.emit(&raw, |line| lines.push(line));
        }
        Ok(lines)
    }

    pub async fn tick(&mut self) -> Tick {
        if self.ended {
            return Tick::default();
        }
        let done = match self.gremlin.is_finished().await {
            Ok(done) => done,
            Err(error) => {
                self.ended = true;
                return Tick {
                    lines: Vec::new(),
                    end: Some(End::Error(error.to_string())),
                };
            }
        };
        let result = self.read_new().await;
        let lines = match result {
            Ok(lines) => lines,
            Err(error) => {
                self.ended = true;
                return Tick {
                    lines: Vec::new(),
                    end: Some(End::Error(error)),
                };
            }
        };
        let end = if done {
            self.ended = true;
            Some(match self.gremlin.exit_code().await {
                Ok(code) => End::Finished(code),
                Err(error) => End::Error(error.to_string()),
            })
        } else {
            None
        };
        Tick { lines, end }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gremlins::{
        definition::StaticDefinition,
        events::EventKind,
        executor::gremlin::{Gremlin, GremlinConfig},
        store_test_support::{capture_run_replay_log, seed_deleted_replay, seed_replay_log},
    };
    use std::{fs, io::Write, process::Command};

    fn history_record(kind: &str, text: &str, invocation: &str) -> LogRecord {
        LogRecord::decode(
            &serde_json::json!({
                "ts": 1, "seq": 1,
                "corr_id": format!("r:R:s:inspect:x:{invocation}"),
                "event": {"type": kind, "text": text}
            })
            .to_string(),
        )
        .unwrap()
    }

    #[test]
    fn watch_history_coalesces_token_envelopes_and_retains_height() {
        let mut history = WatchHistory::new(2);
        for _ in 0..10_000 {
            history.prepend(history_record("stream_chunk", "token", "one"));
        }
        assert_eq!(history.records.len(), 1);
        let text = history
            .records
            .front()
            .unwrap()
            .text
            .as_ref()
            .unwrap()
            .text();
        assert_eq!(text.len(), 50_000);
        history.prepend(history_record(
            "stream_chunk",
            "zero\none\ntwo\nthree\n",
            "one",
        ));
        let text = history
            .records
            .front()
            .unwrap()
            .text
            .as_ref()
            .unwrap()
            .text();
        assert_eq!(text, format!("\ntwo\nthree\n{}", "token".repeat(10_000)));
    }

    #[test]
    fn watch_history_text_retention_is_incremental_and_unicode_safe() {
        let mut text = HistoryText::new(2);
        text.prepend("\n尾\n");
        text.prepend("\n \t\n前");
        assert_eq!(text.text(), "\n前\n尾\n");
        let capacity = text.reversed.capacity();
        for _ in 0..10_000 {
            text.prepend("discarded older text\n");
        }
        assert_eq!(text.text(), "\n前\n尾\n");
        assert_eq!(text.reversed.capacity(), capacity);
    }

    #[test]
    fn watch_history_newline_free_fragments_use_one_growing_buffer() {
        let mut text = HistoryText::new(3);
        for _ in 0..100_000 {
            text.prepend("é");
        }
        assert_eq!(text.text(), "é".repeat(100_000));
        assert_eq!(text.completed_rows, 0);
        assert!(text.row_visible);
        assert!(text.reversed.capacity() < 400_000);
    }

    #[test]
    fn watch_history_small_older_record_can_complete_next_probe() {
        let mut history = WatchHistory::new(2);
        // A large recent record supplies two rows, but the pane needs a third
        // safety row. A tiny older chunk supplies it without doubling bytes.
        history.prepend(history_record(
            "stream_chunk",
            &format!("{}\nrecent\n", "x".repeat(100_000)),
            "one",
        ));
        let before = history.lines()[0].len();
        history.prepend(history_record("stream_chunk", "old\n", "one"));
        let lines = history.lines();
        assert!(lines[0].len() < before * 2);
        let record = LogRecord::decode(&lines[0]).unwrap();
        let EventKind::StreamChunk { text } = record.event else {
            panic!("stream chunk")
        };
        assert_eq!(
            text.lines().filter(|line| !line.trim().is_empty()).count(),
            3
        );
    }

    #[test]
    fn watch_history_preserves_invocation_and_done_boundaries() {
        let mut history = WatchHistory::new(3);
        history.prepend(history_record("stream_chunk", "later", "two"));
        history.prepend(
            LogRecord::decode(
                &serde_json::json!({
                    "ts": 1, "seq": 1, "corr_id": "r:R:s:inspect:x:one",
                    "event": {"type": "done", "text": "fallback", "summary": ""}
                })
                .to_string(),
            )
            .unwrap(),
        );
        history.prepend(history_record("stream_chunk", "earlier", "one"));
        assert_eq!(history.records.len(), 3);
        assert!(matches!(
            history.records[1].record.event,
            gremlins::events::EventKind::Done { .. }
        ));
        assert!(history.lines()[0].contains("earlier"));
        assert!(history.lines()[2].contains("later"));
    }

    fn render(
        lines: Vec<String>,
        format: Format,
        owner: &str,
        filter: Option<&str>,
    ) -> Vec<String> {
        let filter = LogFilter::parse(owner, filter).unwrap();
        let mut rendered = Vec::new();
        for line in lines {
            emit_record(&line, format, owner, &filter, admit_all, |line| {
                rendered.push(line)
            });
        }
        rendered
    }

    #[test]
    fn log_filter_parsing_and_scope() {
        assert!(LogFilter::parse("P", None).unwrap().corr.is_none());
        let scoped = LogFilter::parse("P", Some("s:a")).unwrap();
        assert_eq!(scoped.corr.as_ref().unwrap().run(), Some("P"));
        for run in ["P", "P.g.1.C"] {
            let value = format!("r:{run}");
            let filter = LogFilter::parse("P", Some(&value)).unwrap();
            assert_eq!(filter.corr.as_ref().unwrap().run(), Some(run));
        }
        for value in ["r:Q", "r:Pother", "r:P-other"] {
            assert_eq!(
                LogFilter::parse("P", Some(value)).unwrap_err(),
                format!("correlation filter {value:?} is outside this gremlin's log")
            );
        }
        assert_eq!(
            LogFilter::parse("P", Some("d:config")).unwrap_err(),
            "correlation filter \"d:config\" is daemon-scoped and outside this gremlin's log"
        );
        let value = "not-a-correlation-filter";
        let error = CorrId::from_str(value).unwrap_err();
        assert_eq!(
            LogFilter::parse("P", Some(value)).unwrap_err(),
            format!("invalid correlation filter {value:?}: {error}")
        );
    }

    #[test]
    fn log_filter_admits_dot_hierarchies_but_exact_invocations() {
        for (filter, correlation, admitted) in [
            ("r:RUN", "r:RUN", true),
            ("r:RUN", "r:RUN.child", true),
            ("r:RUN", "r:RUN.child.grandchild", true),
            ("r:RUN", "r:RUNner", false),
            ("s:inspect", "r:RUN/s:inspect", true),
            ("s:inspect", "r:RUN/s:inspect.plan", true),
            ("s:inspect", "r:RUN/s:inspector", false),
            ("s:inspect.plan", "r:RUN/s:inspect.plan", true),
            ("s:inspect.plan", "r:RUN/s:inspect.plan.detail", true),
            ("s:inspect.plan", "r:RUN/s:inspect", false),
            ("s:inspect.plan", "r:RUN/s:inspect.planner", false),
            ("x:invoke", "r:RUN/x:invoke", true),
            ("x:invoke", "r:RUN/x:invoke.child", false),
            ("x:invoke", "r:RUN/x:invoker", false),
            ("k:task", "r:RUN/k:task", true),
            ("k:task", "r:RUN/k:task.child", true),
            ("k:task", "r:RUN/k:task.child.grandchild", true),
            ("k:task", "r:RUN/k:tasker", false),
            ("k:task.child", "r:RUN/k:task", false),
        ] {
            let scoped = LogFilter::parse("RUN", Some(filter)).unwrap();
            let mut record = LogRecord::decode(&log("line")).unwrap();
            record.corr_id = if let Some(field) = correlation.strip_prefix("r:RUN/") {
                CorrId::from_str(field).unwrap().with_run("RUN")
            } else {
                CorrId::from_str(correlation).unwrap()
            };
            assert_eq!(
                scoped.admits(&record),
                admitted,
                "filter {filter}, correlation {correlation}"
            );
        }
    }

    #[test]
    fn documented_combined_prefixes_select_stage_and_invocation() {
        for (prefix, stages, invocations) in [
            ("r:RUN", [true, true, true], [true, true]),
            ("r:RUN:s:inspect", [true, true, false], [true, true]),
            ("r:RUN:s:inspect.plan", [false, true, false], [true, true]),
            (
                "r:RUN:s:inspect.plan:x:ID",
                [false, true, false],
                [true, false],
            ),
            ("r:RUN:k:TASK", [true, true, true], [true, true]),
        ] {
            let filter = LogFilter::parse("RUN", Some(prefix)).unwrap();
            for run in ["RUN", "RUN.group.1.child", "OTHER"] {
                for (stage, stage_matches) in ["inspect", "inspect.plan", "other.plan"]
                    .into_iter()
                    .zip(stages)
                {
                    for (invocation, invocation_matches) in
                        ["ID", "OTHER"].into_iter().zip(invocations)
                    {
                        for task in ["TASK", "TASK.child", "TASKer"] {
                            let mut record = LogRecord::decode(&log("line")).unwrap();
                            record.corr_id = CorrId::new()
                                .with_run(run)
                                .with_stage(stage)
                                .with_task(task)
                                .with_stage_run_id(invocation);
                            let expected = run != "OTHER"
                                && stage_matches
                                && invocation_matches
                                && (prefix != "r:RUN:k:TASK" || task != "TASKer");
                            assert_eq!(
                                filter.admits(&record),
                                expected,
                                "prefix {prefix}, record {}",
                                record.corr_id
                            );
                        }
                    }
                }
            }
        }
    }

    fn record(event: EventKind) -> String {
        serde_json::to_string(&LogRecord {
            ts: 1234,
            seq: 1,
            corr_id: gremlins::events::CorrId::new(),
            model: None,
            task_kind: None,
            event,
        })
        .unwrap()
    }

    fn log(line: &str) -> String {
        record(EventKind::LogLine {
            level: gremlins::events::LogLevel::Info,
            line: line.into(),
        })
    }

    fn text(line: &str) -> String {
        LogRecord::decode(&log(line))
            .unwrap()
            .render_text("gr-render-test")
            .remove(0)
    }

    #[tokio::test]
    async fn multiline_stream_invalid_and_rendered_tail() {
        in_sandbox("multiline_stream_invalid_and_rendered_tail", || async {
            let fixture = seed_replay_log("gr-render-test");
            let multiline = log("one\ntwo");
            let stream = record(EventKind::StreamChunk {
                text: "hidden".into(),
            });
            fixture.write(format!("{multiline}\n{stream}\ninvalid\n").as_bytes());
            let (_, all) = LogFollow::start("gr-render-test", None, Format::Text, None)
                .await
                .unwrap();
            assert_eq!(all, vec![text("one"), text("two")]);
            let (mut follow, initial) =
                LogFollow::start("gr-render-test", Some(1), Format::Text, None)
                    .await
                    .unwrap();
            assert_eq!(initial, vec![text("two")]);
            let (_, json) = LogFollow::start("gr-render-test", None, Format::Json, None)
                .await
                .unwrap();
            assert_eq!(json, vec![multiline, stream.clone()]);
            let (mut json_follow, json_tail) =
                LogFollow::start("gr-render-test", Some(1), Format::Json, None)
                    .await
                    .unwrap();
            assert_eq!(json_tail, vec![stream]);
            let (mut zero_text, empty) =
                LogFollow::start("gr-render-test", Some(0), Format::Text, None)
                    .await
                    .unwrap();
            assert!(empty.is_empty());
            let (mut zero_json, empty) =
                LogFollow::start("gr-render-test", Some(0), Format::Json, None)
                    .await
                    .unwrap();
            assert!(empty.is_empty());
            let mut writer = fixture.append_existing();
            let next = log("three\nfour");
            writeln!(writer, "{next}").unwrap();
            assert_eq!(zero_json.tick().await.lines, vec![next]);
            assert_eq!(
                zero_text.tick().await.lines,
                vec![text("three"), text("four")]
            );
            assert_eq!(follow.tick().await.lines, vec![text("three"), text("four")]);
            let appended = json_follow.tick().await.lines;
            assert_eq!(appended.len(), 1);
            assert!(LogRecord::decode(&appended[0]).is_ok());
        })
        .await;
    }

    #[tokio::test]
    async fn large_multiline_record_keeps_only_rendered_tail() {
        in_sandbox(
            "large_multiline_record_keeps_only_rendered_tail",
            || async {
                let fixture = seed_replay_log("gr-large-tail");
                let body = (0..10_000)
                    .map(|index| index.to_string())
                    .collect::<Vec<_>>()
                    .join("\n");
                let hidden = record(EventKind::StreamChunk {
                    text: "hidden".into(),
                });
                fixture.write(format!("{}\n{hidden}\ninvalid\n", log(&body)).as_bytes());
                let (mut follow, initial) =
                    LogFollow::start("gr-large-tail", Some(2), Format::Text, None)
                        .await
                        .unwrap();
                assert_eq!(initial, vec![text("9998"), text("9999")]);
                assert!(follow.tick().await.lines.is_empty());
            },
        )
        .await;
    }

    // The library's env/sandbox helpers are cfg(test)-private, so isolate its
    // process-global state-root cache in a child test process.
    async fn in_sandbox<F: std::future::Future<Output = ()>>(name: &str, test: impl FnOnce() -> F) {
        const CHILD: &str = "GREMLINS_LOG_FOLLOW_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let sandbox = tempfile::tempdir().unwrap();
            let completed = sandbox.path().join("completed");
            let output = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    &format!("daemon_client::log_follow::tests::{name}"),
                    "--nocapture",
                ])
                .env(CHILD, &completed)
                .env("GREMLINS_SANDBOX_ROOT", sandbox.path())
                .output()
                .unwrap();
            assert!(
                output.status.success() && completed.is_file(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        test().await;
        fs::write(std::env::var_os(CHILD).unwrap(), b"completed").unwrap();
    }

    #[tokio::test]
    async fn follows_absent_log_through_appends_and_finished_exit_code() {
        in_sandbox(
            "follows_absent_log_through_appends_and_finished_exit_code",
            follows_run,
        )
        .await;
    }

    async fn follows_run() {
        assert!(LogFollow::start("gr-missing", None, Format::Text, None)
            .await
            .is_err());
        let root = std::path::PathBuf::from(std::env::var_os("GREMLINS_SANDBOX_ROOT").unwrap());
        fs::create_dir_all(root.join("config")).unwrap();
        fs::write(root.join("config/settings.yaml"), "model: openai/gpt-4\n").unwrap();
        gremlins::config::clear_global();
        let definition = StaticDefinition::from_expanded_bytes(
            br#"{"default_model":"openai/gpt-4","stages":[{"name":"fail","type":"exec","options":{"cmds":["exit 7"]}}]}"#,
        ).unwrap();
        let gremlin = Gremlin::init(
            "follow-test",
            &root.join("follow-test.json"),
            &definition,
            &std::collections::HashMap::new(),
            None,
            &GremlinConfig::default(),
            std::sync::Arc::new(gremlins::config::Config::default()),
        )
        .await
        .unwrap();
        let id = gremlin.id().to_string();
        let fixture = capture_run_replay_log(&gremlin);
        let (mut follow, initial) = LogFollow::start(&id, Some(1), Format::Text, None)
            .await
            .unwrap();
        assert!(initial.is_empty());
        assert_eq!(follow.id(), id);
        assert_eq!(
            follow.tick().await,
            Tick::default(),
            "missing log retries without errors"
        );
        let mut writer = fixture.append_create();
        let first = format!("{}\n", log("one\ntwo"));
        write!(writer, "{first}").unwrap();
        assert_eq!(
            follow.tick().await,
            Tick {
                lines: vec![text("one"), text("two")],
                end: None
            }
        );
        assert_eq!(follow.tick().await, Tick::default());
        let last = log("last");
        writeln!(writer, "{last}").unwrap();
        drop(writer);
        let result = gremlin.run(None).await.into_outcome();
        assert!(result.is_err());
        let view = GremlinView::from(&id).await.unwrap();
        assert!(
            view.is_finished().await.unwrap(),
            "run did not finish: {result:?}"
        );
        // Exec failures finish the run with code 1 and may append diagnostics.
        let log = fixture.read_to_string();
        let remaining = log.strip_prefix(&first).unwrap();
        assert!(remaining.starts_with(&last));
        assert_eq!(
            follow.tick().await,
            Tick {
                lines: render(
                    remaining.lines().map(str::to_owned).collect(),
                    Format::Text,
                    &id,
                    None
                ),
                end: Some(End::Finished(Some(1)))
            }
        );
        assert_eq!(
            follow.tick().await,
            Tick::default(),
            "completed follow must stop"
        );
        let (mut finished, initial) = LogFollow::start(&id, None, Format::Text, None)
            .await
            .unwrap();
        assert_eq!(
            initial,
            render(
                log.lines().map(str::to_owned).collect(),
                Format::Text,
                &id,
                None
            )
        );
        assert_eq!(
            finished.tick().await,
            Tick {
                lines: vec![],
                end: Some(End::Finished(Some(1)))
            }
        );
        assert_eq!(finished.tick().await, Tick::default());
    }

    #[test]
    fn rendering_preserves_empty_parts_and_carriage_returns() {
        assert_eq!(
            render(vec![log("")], Format::Text, "gr-render-test", None),
            vec![text("")]
        );
        assert_eq!(
            render(
                vec![log("first\r\n\n")],
                Format::Text,
                "gr-render-test",
                None
            ),
            vec![text("first\r"), text(""), text("")]
        );
    }

    fn render_record(format: Format, record: &LogRecord) -> Vec<String> {
        let mut lines = Vec::new();
        format.render(record, "gr-render-test", |line| lines.push(line));
        lines
    }

    #[test]
    fn formats_delegate_and_skip_invalid_records() {
        let message = LogRecord::decode(&log("one\ntwo")).unwrap();
        let structured = LogRecord::decode(&record(EventKind::StreamChunk {
            text: "hidden".into(),
        }))
        .unwrap();
        assert_eq!(
            render_record(Format::Text, &message),
            message.render_text("gr-render-test")
        );
        assert!(render_record(Format::Text, &structured).is_empty());
        for record in [&message, &structured] {
            assert_eq!(
                render_record(Format::Json, record),
                vec![serde_json::to_string(record).unwrap()]
            );
        }
        for format in [Format::Text, Format::Json] {
            let valid = serde_json::to_string(&message).unwrap();
            assert_eq!(
                render(
                    vec!["invalid".into(), valid, String::new()],
                    format,
                    "gr-render-test",
                    None
                ),
                render_record(format, &message)
            );
        }
    }

    fn correlated_log(run: &str, stage: &str, line: &str) -> String {
        serde_json::to_string(&LogRecord {
            ts: 1234,
            seq: 1,
            corr_id: CorrId::new().with_run(run).with_stage(stage),
            model: None,
            task_kind: None,
            event: EventKind::LogLine {
                level: gremlins::events::LogLevel::Info,
                line: line.into(),
            },
        })
        .unwrap()
    }

    fn rendered_records(records: &[String], format: Format, owner: &str) -> Vec<String> {
        let mut lines = Vec::new();
        for record in records {
            format.render(&LogRecord::decode(record).unwrap(), owner, |line| {
                lines.push(line)
            });
        }
        lines
    }

    #[tokio::test]
    async fn correlation_filters_initial_tail_and_ticks() {
        in_sandbox("correlation_filters_initial_tail_and_ticks", || async {
            let fixture = seed_replay_log("P");
            let records = [
                correlated_log("P", "a", "parent a"),
                correlated_log("P", "b", "parent b"),
                correlated_log("P", "a.child", "stage a descendant"),
                correlated_log("P.g.1.C", "a", "child first\nchild last"),
                correlated_log("P.g.1.C", "b", "child b"),
            ];
            for format in [Format::Text, Format::Json] {
                fixture.write(format!("{}\n", records.join("\n")).as_bytes());
                let expected = rendered_records(
                    &[records[0].clone(), records[2].clone(), records[3].clone()],
                    format,
                    "P",
                );
                let (mut all, initial) = LogFollow::start("P", None, format, Some("s:a"))
                    .await
                    .unwrap();
                assert_eq!(initial, expected, "stage subtree filter: {format:?}");
                let (mut tail, initial) = LogFollow::start("P", Some(1), format, Some("s:a"))
                    .await
                    .unwrap();
                assert_eq!(initial, vec![expected.last().unwrap().clone()]);
                let (_, child) = LogFollow::start("P", None, format, Some("r:P.g.1.C"))
                    .await
                    .unwrap();
                assert_eq!(child, rendered_records(&records[3..], format, "P"));

                let invalid = "not-a-correlation-filter";
                let error = LogFollow::start("P", None, format, Some(invalid))
                    .await
                    .err()
                    .expect("invalid filter must fail");
                assert!(error.contains("invalid correlation filter"), "{error}");
                assert!(error.contains(invalid), "{error}");
                for outside in ["r:Q", "r:Pother"] {
                    let error = LogFollow::start("P", None, format, Some(outside))
                        .await
                        .err()
                        .expect("outside run must fail");
                    assert!(error.contains(outside), "{error}");
                    assert!(error.contains("outside this gremlin's log"), "{error}");
                }

                let mut writer = fixture.append_existing();
                writeln!(writer, "{}", correlated_log("P", "another", "ignored")).unwrap();
                assert_eq!(all.tick().await, Tick::default());
                assert_eq!(tail.tick().await, Tick::default());
                let appended = correlated_log("P.g.1.C", "a", "new first\nnew last");
                writeln!(writer, "{appended}").unwrap();
                let expected = rendered_records(&[appended], format, "P");
                for follow in [&mut all, &mut tail] {
                    assert_eq!(
                        follow.tick().await,
                        Tick {
                            lines: expected.clone(),
                            end: None
                        }
                    );
                    assert_eq!(follow.tick().await, Tick::default());
                }
            }
        })
        .await;
    }

    #[tokio::test]
    async fn watch_admits_once_and_probes_source_blocks() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static ADMISSIONS: AtomicUsize = AtomicUsize::new(0);
        static REPLAYED: AtomicUsize = AtomicUsize::new(0);
        static PROBES: AtomicUsize = AtomicUsize::new(0);
        fn admit(_: &LogRecord) -> bool {
            ADMISSIONS.fetch_add(1, Ordering::SeqCst);
            true
        }
        fn enough(records: &[String], _: usize) -> bool {
            PROBES.fetch_add(1, Ordering::SeqCst);
            REPLAYED.fetch_add(records.len(), Ordering::SeqCst);
            false
        }
        in_sandbox("watch_admits_once_and_probes_source_blocks", || async {
            ADMISSIONS.store(0, Ordering::SeqCst);
            REPLAYED.store(0, Ordering::SeqCst);
            PROBES.store(0, Ordering::SeqCst);
            let fixture = seed_replay_log("P");
            let records: Vec<_> = (0..1500)
                .map(|n| correlated_log("P", "a", &format!("row {n}")))
                .collect();
            fixture.write(format!("{}\n", records.join("\n")).as_bytes());
            let (mut follow, initial) = LogFollow::start_watch_cancellable(
                "P",
                1,
                None,
                false,
                admit,
                enough,
                Arc::default(),
            )
            .await
            .unwrap();
            assert_eq!(initial, rendered_records(&records, Format::Json, "P"));
            assert_eq!(ADMISSIONS.load(Ordering::SeqCst), records.len());
            let probes = PROBES.load(Ordering::SeqCst);
            assert!(probes > 0 && probes < 32);
            assert!(REPLAYED.load(Ordering::SeqCst) <= records.len() * probes);
            assert_eq!(follow.tick().await, Tick::default());
            assert_eq!(ADMISSIONS.load(Ordering::SeqCst), records.len());
        })
        .await;
    }

    #[tokio::test]
    async fn watch_blank_exec_history_probes_geometrically() {
        use std::sync::atomic::AtomicUsize;
        static REPLAYED: AtomicUsize = AtomicUsize::new(0);
        fn enough(records: &[String], _: usize) -> bool {
            REPLAYED.fetch_add(records.len(), Ordering::SeqCst);
            false
        }
        in_sandbox("watch_blank_exec_history_probes_geometrically", || async {
            let fixture = seed_replay_log("P");
            let record = serde_json::json!({
                "ts": 1, "seq": 1, "corr_id": "r:P:s:a:x:one",
                "event": {"type": "exec_output", "text": " \t\n".repeat(100), "is_stderr": false, "ts": "now"}
            })
            .to_string();
            let count = 20_000;
            fixture.write(format!("{}\n", record).repeat(count).as_bytes());
            let (_, initial) = LogFollow::start_watch_cancellable(
                "P",
                1,
                None,
                false,
                admit_all,
                enough,
                Arc::default(),
            ).await
            .unwrap();
            assert_eq!(initial.len(), count);
            assert!(REPLAYED.load(Ordering::SeqCst) < count * 4);
        }).await;
    }

    #[tokio::test]
    async fn watch_retry_completion_race_reads_final_output() {
        in_sandbox("watch_retry_completion_race_reads_final_output", || async {
            let fixture = seed_replay_log("P");
            let (follow, _) = LogFollow::start_watch_cancellable(
                "P",
                1,
                None,
                false,
                admit_all,
                |_, _| false,
                Arc::default(),
            )
            .await
            .unwrap();
            let record = correlated_log("P", "a", "final output");
            let final_record = record.clone();
            let (follow, lines) = follow
                .retry_watch_with(move |follow, blob| {
                    let opened = follow.open_new(blob);
                    fixture.write(format!("{final_record}\n").as_bytes());
                    fixture.finish();
                    opened
                })
                .await
                .unwrap();
            assert!(lines.is_empty());
            assert!(!follow.has_reader());
            assert!(!follow.is_ended());
            let (mut follow, lines) = follow.retry_watch().await.unwrap();
            assert_eq!(lines, vec![record]);
            assert!(follow.has_reader());
            let tick = follow.tick().await;
            assert!(tick.lines.is_empty());
            assert!(matches!(tick.end, Some(End::Finished(_))));
        })
        .await;
    }

    #[tokio::test]
    async fn watch_zero_height_retains_long_partial() {
        in_sandbox("watch_zero_height_retains_long_partial", || async {
            let fixture = seed_replay_log("P");
            let record = correlated_log("P", "a", &"x".repeat(20_000));
            fixture.write(record.as_bytes());
            let (mut follow, initial) = LogFollow::start_watch_cancellable(
                "P",
                0,
                None,
                false,
                admit_all,
                |_, _| true,
                Arc::default(),
            )
            .await
            .unwrap();
            assert!(initial.is_empty());
            let mut writer = fixture.append_existing();
            writeln!(writer).unwrap();
            assert_eq!(
                follow.tick().await.lines,
                rendered_records(&[record], Format::Json, "P")
            );
            assert_eq!(follow.tick().await, Tick::default());
        })
        .await;
    }

    #[tokio::test]
    async fn deletion_before_first_record_ends_follow_once() {
        in_sandbox("deletion_before_first_record_ends_follow_once", || async {
            let (_fixture, cleanup) = seed_deleted_replay();
            let (mut follow, _) = LogFollow::start("gr-deleted", None, Format::Text, None)
                .await
                .unwrap();
            assert_eq!(follow.tick().await, Tick::default());
            cleanup.remove();
            assert!(matches!(follow.tick().await.end, Some(End::Error(_))));
            assert_eq!(follow.tick().await, Tick::default());
        })
        .await;
    }

    #[tokio::test]
    async fn read_error_ends_follow_once() {
        in_sandbox("read_error_ends_follow_once", || async {
            let fixture = seed_replay_log("gr-follow-error");
            let (mut failed, _) =
                LogFollow::start("gr-follow-error", Some(200), Format::Text, None)
                    .await
                    .unwrap();
            fixture.obstruct();
            let errors = failed.tick().await;
            assert!(errors.lines.is_empty());
            assert!(matches!(errors.end, Some(End::Error(_))));
            assert_eq!(failed.tick().await, Tick::default());
        })
        .await;
    }
}
