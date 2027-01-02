//! Disk fixtures and projection assertions for accounting tests.
use super::GremlinView;
use super::ACTIVE_INVOCATIONS;
use crate::executor::accounting::event_fixture::AccountingEventFixture;
use crate::executor::accounting::{AccountingCollector, UsageRecord};
use crate::executor::accounting::{USAGE_CHECKPOINT, USAGE_ROWS};
use crate::executor::gremlin::obstruct;
use crate::executor::run_log::{RunLog, RUN_LOG};
use crate::executor::test_harness::GremlinBuilder;
use crate::test_support::Sandbox;
use gremlins_state::contracts::{CheckpointWrite, StateStore};
use gremlins_state::{Obstruction, StoredObject};
use serde_json::{json, Value};
use std::rc::Rc;
use std::sync::Arc;

async fn log_bytes(
    store: &dyn StateStore,
) -> Result<Vec<u8>, gremlins_state::contracts::StateError> {
    Ok(store.read_stream(RUN_LOG, 0..u64::MAX).await?.bytes)
}

pub(crate) async fn records(store: &dyn StateStore) -> Vec<UsageRecord> {
    parse_records(
        &log_bytes(store)
            .await
            .ok()
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .unwrap_or_default(),
    )
}

fn parse_records(input: &str) -> Vec<UsageRecord> {
    input
        .lines()
        .filter_map(|line| {
            let record = crate::log_record::decode_usage_line(line.as_bytes()).unwrap()?;
            Some(UsageRecord {
                corr_id: record.corr_id,
                usage: record.usage,
            })
        })
        .collect()
}

pub(crate) fn accounting_run() -> (
    Arc<dyn StateStore + Send + Sync>,
    String,
    Arc<AccountingCollector>,
) {
    let run = uuid::Uuid::new_v4().to_string();
    let store: Arc<dyn StateStore + Send + Sync> = Arc::new(gremlins_state::temporary_store());
    let collector = AccountingCollector::start(
        &run,
        store.clone(),
        RunLog::start(store.clone(), run.clone(), None),
        crate::executor::gremlin::checkpoint_summary,
    );
    (store, run, collector)
}

pub(crate) async fn read_summary(store: &dyn StateStore) -> Value {
    serde_json::from_slice(store.read_checkpoint().await.unwrap().bytes()).unwrap()
}

pub(crate) async fn usage_rows(store: &dyn StateStore) -> Vec<Value> {
    parse_usage_rows(&String::from_utf8(store.read_blob(USAGE_ROWS).await.unwrap()).unwrap())
}

fn parse_usage_rows(input: &str) -> Vec<Value> {
    input
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

pub(in crate::executor) async fn finished_accounting(id: &str) -> (Vec<UsageRecord>, Vec<Value>) {
    let (store, _) = checked_writer(id).await;
    let writer = store.as_ref().append_stream(RUN_LOG).await.unwrap();
    writer.close().await.unwrap();
    let log = String::from_utf8(log_bytes(store.as_ref()).await.unwrap()).unwrap();
    let rows = String::from_utf8(store.as_ref().read_blob(USAGE_ROWS).await.unwrap()).unwrap();
    (parse_records(&log), parse_usage_rows(&rows))
}

pub(in crate::executor) struct PinnedAccounting {
    store: Arc<dyn StateStore + Send + Sync>,
    id: String,
}

impl PinnedAccounting {
    pub(in crate::executor) async fn open(id: &str) -> Self {
        let (store, _) = checked_writer(id).await;
        let fixture = Self {
            store,
            id: id.to_owned(),
        };
        assert_eq!(fixture.checkpoint().await["id"].as_str(), Some(id));
        fixture
    }

    async fn checkpoint(&self) -> Value {
        Value::Object(
            self.store
                .read_checkpoint()
                .await
                .expect("read accounting checkpoint")
                .decode_object()
                .expect("decode accounting checkpoint"),
        )
    }

    async fn log_text(&self) -> String {
        String::from_utf8(
            log_bytes(self.store.as_ref())
                .await
                .expect("read accounting log"),
        )
        .expect("UTF-8 accounting log")
    }

    pub(in crate::executor) async fn prompt_tokens(&self) -> Value {
        self.checkpoint().await["token_usage"]["prompt_tokens"].clone()
    }

    pub(in crate::executor) async fn token_usage(&self) -> Value {
        self.checkpoint().await["token_usage"].clone()
    }

    /// Capture the checkpoint now; interrupt its later projection without changing the log or journal.
    pub(in crate::executor) async fn arrange_projection_interruption<'a>(
        &'a self,
    ) -> impl FnOnce() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + 'a>> + 'a {
        let original = self
            .store
            .read_checkpoint()
            .await
            .expect("capture accounting checkpoint before projection")
            .bytes()
            .to_vec();
        move || {
            Box::pin(async move {
                let current = self
                    .store
                    .read_checkpoint()
                    .await
                    .expect("read accounting checkpoint before interruption");
                assert_eq!(
                    self.store
                        .replace_checkpoint(
                            current.version().clone(),
                            original.clone(),
                            &crate::executor::gremlin::checkpoint_summary(
                                &serde_json::from_slice(&original).unwrap(),
                            ),
                        )
                        .await
                        .expect("restore original accounting checkpoint bytes"),
                    CheckpointWrite::Applied,
                    "accounting checkpoint restoration must apply"
                );
                assert!(
                    self.store.as_ref().read_blob(USAGE_ROWS).await.is_ok(),
                    "accounting rows must exist before interruption"
                );
                self.store.as_ref().delete_blob(USAGE_ROWS).await.unwrap();
            })
        }
    }

    pub(in crate::executor) async fn records(&self) -> Vec<UsageRecord> {
        parse_records(&self.log_text().await)
    }

    pub(in crate::executor) async fn rows(&self) -> Vec<Value> {
        let text = String::from_utf8(
            self.store
                .as_ref()
                .read_blob(USAGE_ROWS)
                .await
                .expect("read accounting rows"),
        )
        .expect("UTF-8 accounting rows");
        parse_usage_rows(&text)
    }

    pub(in crate::executor) async fn log_records(&self) -> Vec<crate::log_record::LogRecord> {
        self.log_text()
            .await
            .lines()
            .map(|line| crate::log_record::LogRecord::decode(line).expect("decode full log record"))
            .collect()
    }

    pub(in crate::executor) async fn wait_for_projection(
        &self,
        case: &str,
        count: usize,
        turns: u64,
    ) {
        poll_projection(case, self.store.as_ref(), count, turns).await;
    }

    pub(in crate::executor) async fn corrupt_journal(&self) {
        self.store
            .as_ref()
            .delete_blob(USAGE_CHECKPOINT)
            .await
            .unwrap();
        self.store
            .as_ref()
            .publish_blob_if_absent(USAGE_CHECKPOINT, b"invalid journal".to_vec())
            .await
            .unwrap();
    }

    #[must_use]
    pub(in crate::executor) async fn obstruct_journal_checkpoint(&self) -> Obstruction {
        obstruct(&self.id, StoredObject::Blob(USAGE_CHECKPOINT)).await
    }

    pub(in crate::executor) async fn assert_startup_failure_cleanup(&self) {
        let checkpoint = self.checkpoint().await;
        assert!(!checkpoint
            .as_object()
            .expect("run checkpoint object")
            .contains_key(ACTIVE_INVOCATIONS));
        assert!(!GremlinView::from(self.id.as_str())
            .await
            .expect("open run after startup failure")
            .is_finished()
            .await
            .expect("read finished label after startup failure"));
    }

    #[must_use]
    pub(in crate::executor) async fn obstruct_log(&self) -> Obstruction {
        obstruct(&self.id, StoredObject::Blob(RUN_LOG)).await
    }
}

pub(crate) async fn wait_for_projection(
    case: &str,
    store: &dyn StateStore,
    count: usize,
    turns: u64,
) {
    poll_projection(case, store, count, turns).await;
}

async fn poll_projection(case: &str, store: &dyn StateStore, count: usize, turns: u64) {
    // WAL appends precede projections; observe both without a flush barrier.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let state = store
                .read_checkpoint()
                .await
                .ok()
                .and_then(|snapshot| snapshot.decode_object().ok())
                .map(Value::Object);
            let log = log_bytes(store)
                .await
                .ok()
                .and_then(|bytes| String::from_utf8(bytes).ok());
            let records = log.as_deref().map(parse_records);
            let rows = store
                .read_blob(USAGE_ROWS)
                .await
                .ok()
                .and_then(|bytes| String::from_utf8(bytes).ok())
                .and_then(|text| {
                    text.lines()
                        .map(serde_json::from_str::<Value>)
                        .collect::<Result<Vec<_>, _>>()
                        .ok()
                });
            if records
                .as_ref()
                .is_some_and(|records| records.len() == count)
                && state
                    .as_ref()
                    .and_then(|s| s["token_usage"]["turns"].as_u64())
                    == Some(turns)
                && rows
                    .as_ref()
                    .is_some_and(|rows| rows.len() == 1 && rows[0]["turns"].as_u64() == Some(turns))
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|error| {
        panic!("{case}: live accounting must persist while the model/Task is blocked: {error:?}")
    });
}

pub(crate) fn assert_totals(case: &str, totals: &Value, expected: [u64; 4]) {
    for (field, expected) in [
        "prompt_tokens",
        "completion_tokens",
        "cached_input_tokens",
        "turns",
    ]
    .into_iter()
    .zip(expected)
    {
        assert_eq!(totals[field], expected, "{case}: {field}");
    }
}

pub(crate) async fn log_text(store: &dyn StateStore) -> String {
    String::from_utf8(log_bytes(store).await.expect("read complete persisted log"))
        .expect("UTF-8 persisted log")
}

async fn checked_writer(
    id: &str,
) -> (
    Arc<dyn StateStore + Send + Sync>,
    crate::executor::gremlin::Attempt,
) {
    let pin = crate::executor::gremlin::Attempt::select(id).await;
    let key = super::discovery::fixture_attempt_key(id).await;
    (
        Arc::from(crate::executor::gremlin::open_attempt(&key).await),
        pin,
    )
}

pub(in crate::executor) struct LedgerFixture {
    writer: Arc<dyn StateStore + Send + Sync>,
    id: String,
    pin: crate::executor::gremlin::Attempt,
}

impl LedgerFixture {
    pub(in crate::executor) async fn view(&self) -> GremlinView {
        assert_eq!(
            crate::executor::gremlin::Attempt::select(&self.id).await,
            self.pin
        );
        GremlinView::from(&self.id).await.unwrap()
    }

    pub(in crate::executor) async fn tree_snapshot(&self) -> impl PartialEq + std::fmt::Debug {
        self.pin.tree_snapshot().await
    }

    pub(in crate::executor) async fn arrange_invalid_usage_summary(&self) {
        self.replace_summary(json!({"token_usage":"invalid summary"}))
            .await;
    }

    async fn replace_summary(&self, mut initial: Value) {
        use gremlins_state::contracts::CheckpointWrite;
        let checkpoint = self.writer.read_checkpoint().await.unwrap();
        let raw = checkpoint.decode_object().unwrap();
        assert_eq!(
            raw.get("id").and_then(Value::as_str),
            Some(self.id.as_str())
        );
        initial["id"] = json!(self.id);
        assert_eq!(
            self.writer
                .replace_checkpoint(
                    checkpoint.version().clone(),
                    serde_json::to_vec(&initial).unwrap(),
                    &crate::executor::gremlin::checkpoint_summary(initial.as_object().unwrap()),
                )
                .await
                .unwrap(),
            CheckpointWrite::Applied
        );
    }

    pub(in crate::executor) async fn usage_revision(&self) -> u64 {
        self.writer
            .read_checkpoint()
            .await
            .unwrap()
            .decode_object()
            .unwrap()["usage_revision"]
            .as_u64()
            .unwrap()
    }

    pub(in crate::executor) fn account_event(&self, entry: &UsageRecord) -> crate::usage::RunUsage {
        self.writer
            .account_event(entry, super::checkpoint_summary)
            .unwrap()
    }

    pub(in crate::executor) fn recover_usage(&self) {
        self.writer
            .recover_usage(super::checkpoint_summary)
            .unwrap();
    }

    pub(in crate::executor) async fn log_bytes(&self) -> Vec<u8> {
        log_bytes(self.writer.as_ref()).await.unwrap()
    }

    pub(in crate::executor) async fn overwrite_log(&self, bytes: &[u8]) {
        self.writer.as_ref().delete_blob(RUN_LOG).await.unwrap();
        self.writer
            .as_ref()
            .publish_blob_if_absent(RUN_LOG, bytes.to_vec())
            .await
            .unwrap();
    }

    pub(in crate::executor) async fn remove_log(&self) {
        self.writer.as_ref().delete_blob(RUN_LOG).await.unwrap();
    }

    pub(in crate::executor) async fn journal_checkpoint(&self) -> Value {
        serde_json::from_slice(
            &self
                .writer
                .as_ref()
                .read_blob(USAGE_CHECKPOINT)
                .await
                .unwrap(),
        )
        .unwrap()
    }

    pub(in crate::executor) async fn overwrite_journal_checkpoint(&self, bytes: &[u8]) {
        self.writer
            .as_ref()
            .delete_blob(USAGE_CHECKPOINT)
            .await
            .unwrap();
        self.writer
            .as_ref()
            .publish_blob_if_absent(USAGE_CHECKPOINT, bytes.to_vec())
            .await
            .unwrap();
    }

    pub(in crate::executor) async fn remove_journal_checkpoint(&self) {
        self.writer
            .as_ref()
            .delete_blob(USAGE_CHECKPOINT)
            .await
            .unwrap();
    }

    pub(in crate::executor) async fn overwrite_rows(&self, bytes: &[u8]) {
        self.writer.as_ref().delete_blob(USAGE_ROWS).await.unwrap();
        self.writer
            .as_ref()
            .publish_blob_if_absent(USAGE_ROWS, bytes.to_vec())
            .await
            .unwrap();
    }
}

pub(in crate::executor) async fn with_ledger_seed<F: std::future::Future<Output = ()>>(
    initial: Value,
    body: impl FnOnce(LedgerFixture) -> F,
) {
    let (_sandbox, gremlin) = GremlinBuilder::new([]).random_id().build().await;
    let id = gremlin.id().to_string();
    let pin = crate::executor::gremlin::Attempt::select(&id).await;
    let (writer, selected_pin) = checked_writer(&id).await;
    assert_eq!(pin, selected_pin);
    let fixture = LedgerFixture { writer, id, pin };
    fixture.replace_summary(initial).await;
    body(fixture).await;
}

/// A run's ledger reached through the storage seam, reopening its pinned attempt.
pub(crate) struct SeededLedger {
    key: String,
    store: Arc<dyn StateStore>,
    // Drop stores before releasing the root and its process-state lock.
    sandbox: Rc<Sandbox>,
}

pub(crate) async fn seeded_ledger(
    initial: Value,
) -> (SeededLedger, Arc<dyn StateStore + Send + Sync>) {
    seed_in_sandbox(initial, Rc::new(Sandbox::new())).await
}

async fn seed_in_sandbox(
    initial: Value,
    sandbox: Rc<Sandbox>,
) -> (SeededLedger, Arc<dyn StateStore + Send + Sync>) {
    let id = format!("gr-test-{}", uuid::Uuid::new_v4().simple());
    let store: Arc<dyn StateStore + Send + Sync> = Arc::from(
        crate::executor::gremlin::persistent_fixture(&id, json!({"id": id}).as_object().unwrap())
            .await,
    );
    let key = crate::executor::gremlin::discovery::fixture_attempt_key(&id).await;
    let ledger = SeededLedger {
        key,
        store,
        sandbox,
    };
    ledger
        .overwrite_summary(initial.to_string().as_bytes())
        .await;
    let opened = ledger.reopen().await;
    (ledger, opened)
}

impl SeededLedger {
    /// Another ledger in the same root, without reacquiring the sandbox lock.
    pub(crate) async fn seed_sibling(
        &self,
        initial: Value,
    ) -> (SeededLedger, Arc<dyn StateStore + Send + Sync>) {
        seed_in_sandbox(initial, self.sandbox.clone()).await
    }

    pub(crate) fn store(&self) -> &dyn StateStore {
        self.store.as_ref()
    }

    pub(crate) async fn reopen(&self) -> Arc<dyn StateStore + Send + Sync> {
        Arc::from(crate::executor::gremlin::open_attempt(&self.key).await)
    }

    pub(crate) async fn overwrite_summary(&self, bytes: &[u8]) {
        let current = self.store.read_checkpoint().await.unwrap();
        let write = self
            .store
            .replace_checkpoint(
                current.version().clone(),
                bytes.to_vec(),
                &crate::executor::gremlin::checkpoint_summary(
                    &serde_json::from_slice(bytes).unwrap(),
                ),
            )
            .await;
        assert!(matches!(write, Ok(CheckpointWrite::Applied)));
    }

    pub(crate) async fn summary_bytes(&self) -> Vec<u8> {
        self.store.read_checkpoint().await.unwrap().bytes().to_vec()
    }

    pub(crate) async fn log(&self) -> Result<Vec<u8>, gremlins_state::contracts::StateError> {
        log_bytes(self.store()).await
    }

    pub(crate) async fn journal(&self) -> Result<Vec<u8>, gremlins_state::contracts::StateError> {
        self.store().read_blob(USAGE_CHECKPOINT).await
    }

    pub(crate) async fn rows_bytes(
        &self,
    ) -> Result<Vec<u8>, gremlins_state::contracts::StateError> {
        self.store().read_blob(USAGE_ROWS).await
    }

    pub(crate) async fn overwrite_log(
        &self,
        bytes: &[u8],
    ) -> Result<(), gremlins_state::contracts::StateError> {
        self.store().delete_blob(RUN_LOG).await?;
        self.store()
            .publish_blob_if_absent(RUN_LOG, bytes.to_vec())
            .await
            .map(drop)
    }

    /// Bytes a writer appended and synced before the process died.
    pub(crate) async fn append_log(&self, bytes: &[u8]) {
        let mut log = self.log().await.unwrap_or_default();
        log.extend_from_slice(bytes);
        self.overwrite_log(&log).await.unwrap();
    }

    pub(crate) async fn overwrite_journal(
        &self,
        bytes: &[u8],
    ) -> Result<(), gremlins_state::contracts::StateError> {
        self.store().delete_blob(USAGE_CHECKPOINT).await?;
        self.store()
            .publish_blob_if_absent(USAGE_CHECKPOINT, bytes.to_vec())
            .await
            .map(drop)
    }

    pub(crate) async fn remove_rows(&self) {
        self.store().delete_blob(USAGE_ROWS).await.unwrap();
    }

    #[must_use]
    pub(in crate::executor) fn block_rows(&self) -> Obstruction {
        gremlins_state::obstruct(
            &gremlins_state::RawAttempt::new(crate::config::state_root(), &self.key),
            StoredObject::Blob(USAGE_ROWS),
        )
    }

    #[must_use]
    pub(in crate::executor) fn block_log(&self) -> Obstruction {
        gremlins_state::obstruct(
            &gremlins_state::RawAttempt::new(crate::config::state_root(), &self.key),
            StoredObject::Blob(RUN_LOG),
        )
    }

    /// Summary, journal and rows: everything accounting projects.
    pub(crate) async fn projections(&self) -> [Vec<u8>; 3] {
        [
            self.summary_bytes().await,
            self.journal().await.unwrap(),
            self.rows_bytes().await.unwrap(),
        ]
    }

    /// The projections plus the log they derive from.
    pub(crate) async fn ledger(&self) -> [Option<Vec<u8>>; 4] {
        [
            Some(self.summary_bytes().await),
            self.journal().await.ok(),
            self.rows_bytes().await.ok(),
            self.log().await.ok(),
        ]
    }
}

pub(in crate::executor) fn summary(
) -> fn(&serde_json::Map<String, Value>) -> serde_json::Map<String, Value> {
    super::checkpoint_summary
}
