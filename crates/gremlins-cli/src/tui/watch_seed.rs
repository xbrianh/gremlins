//! Best-effort persisted discovery, independent of watch replay and sequence state.
use std::collections::{HashMap, HashSet};

use super::{
    app::App,
    render_context::{LiveExecution, Target},
    store_queries,
};
use tokio::sync::mpsc;

#[derive(Default)]
pub(super) struct WatchSeeds {
    seeds: HashMap<u64, Seed>,
    next_generation: u64,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(super) struct Request {
    pub id: u64,
    pub generation: u64,
}

struct Seed {
    selector: Target,
    seen: HashSet<String>,
    requested: bool,
    finished: bool,
    generation: u64,
}

impl Seed {
    fn restart(
        &mut self,
        id: u64,
        next_generation: &mut u64,
        sender: &mpsc::UnboundedSender<store_queries::ResultEvent>,
    ) {
        *next_generation = next_generation
            .checked_add(1)
            .expect("watch seed generation exhausted");
        self.generation = *next_generation;
        self.requested = true;
        self.finished = false;
        fetch_active_invocations(
            sender,
            Request {
                id,
                generation: self.generation,
            },
            self.selector.clone(),
        );
    }
}

impl WatchSeeds {
    pub fn on_frame(&mut self, subscription: Option<u64>, frame: &serde_json::Value) {
        match subscription {
            Some(id) => self.observe_subscription(id, frame),
            None => self.observe(frame),
        }
    }

    pub fn reconcile(&mut self, owners: impl IntoIterator<Item = (u64, Target)>) {
        let mut unique = HashMap::new();
        for (id, selector) in owners {
            assert!(
                unique.insert(id, selector).is_none(),
                "duplicate watch subscription ID"
            );
        }
        let owners = unique;
        self.seeds
            .retain(|id, seed| owners.get(id) == Some(&seed.selector));
        for (id, selector) in owners {
            self.seeds.entry(id).or_insert_with(|| Seed {
                selector,
                seen: HashSet::new(),
                requested: false,
                finished: false,
                generation: 0,
            });
        }
    }

    pub fn opened(&mut self, id: u64, sender: &mpsc::UnboundedSender<store_queries::ResultEvent>) {
        let Some(seed) = self.seeds.get_mut(&id) else {
            return;
        };
        if seed.requested {
            return;
        }
        // Initial opening preserves boundaries observed while awaiting Opened.
        seed.restart(id, &mut self.next_generation, sender);
    }

    pub fn closed(&mut self, id: u64) {
        self.seeds.remove(&id);
    }

    /// Reopen the discovery window before accepting any frames from the new connection.
    pub fn reconnected(
        &mut self,
        id: u64,
        sender: &mpsc::UnboundedSender<store_queries::ResultEvent>,
    ) {
        let Some(seed) = self.seeds.get_mut(&id) else {
            return;
        };
        seed.seen.clear();
        seed.restart(id, &mut self.next_generation, sender);
    }

    pub fn observe_subscription(&mut self, id: u64, frame: &serde_json::Value) {
        if self.seeds.contains_key(&id) {
            self.observe(frame);
        }
    }

    pub fn observe(&mut self, frame: &serde_json::Value) {
        if frame["type"] != "stage_boundary" {
            return;
        }
        let Some(invocation) = super::protocol::invocation_from_frame(frame) else {
            return;
        };
        let execution = LiveExecution::from(invocation);
        for seed in self.seeds.values_mut() {
            if !seed.finished && super::watch_target_matches(&seed.selector, &execution.target()) {
                seed.seen.insert(execution.key());
            }
        }
    }

    pub fn apply(
        &mut self,
        app: &mut App,
        request: Request,
        selector: &Target,
        executions: Vec<LiveExecution>,
    ) {
        let Some(seed) = self.seeds.get_mut(&request.id).filter(|seed| {
            seed.requested
                && !seed.finished
                && seed.generation == request.generation
                && &seed.selector == selector
        }) else {
            return;
        };
        for execution in executions {
            let key = execution.key();
            if super::watch_target_matches(selector, &execution.target())
                && !seed.seen.contains(&key)
            {
                app.live_executions.insert(key, execution);
            }
        }
        seed.finished = true;
        seed.seen = HashSet::new();
        app.ensure_watch_selection();
    }
}

fn fetch_active_invocations(
    sender: &mpsc::UnboundedSender<store_queries::ResultEvent>,
    request: Request,
    selector: Target,
) {
    let sender = sender.clone();
    tokio::task::spawn_blocking(move || {
        let run_id = match &selector {
            Target::Run { run_id } | Target::Invocation { run_id, .. } => run_id.clone(),
        };
        // Even failed reads complete the seed window; bus frames remain authoritative.
        let invocations = store_queries::store_read("active invocations", || {
            gremlins::executor::gremlin::Gremlin::from(&run_id)
                .map(|gremlin| gremlin.active_invocations())
        })
        .ok()
        .and_then(Result::ok)
        .unwrap_or_default();
        let executions = invocations
            .into_iter()
            .map(|invocation| LiveExecution {
                run_id: run_id.clone(),
                stage: invocation.stage,
                stage_type: invocation.stage_type,
                stage_run_id: invocation.stage_run_id,
            })
            .collect();
        let _ = sender.send(store_queries::ResultEvent::ActiveInvocations {
            request,
            selector,
            executions,
        });
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::{ffi::OsString, sync::MutexGuard, time::Duration};

    fn run(id: &str) -> Target {
        Target::Run { run_id: id.into() }
    }

    fn execution(run_id: &str, stage_run_id: &str) -> LiveExecution {
        LiveExecution {
            run_id: run_id.into(),
            stage: "work".into(),
            stage_type: "agent".into(),
            stage_run_id: stage_run_id.into(),
        }
    }

    // Pure apply tests model an already-issued read without spawning store I/O.
    fn requested(seeds: &mut WatchSeeds, id: u64, selector: Target) -> Request {
        seeds.reconcile([(id, selector)]);
        let seed = seeds.seeds.get_mut(&id).unwrap();
        seed.requested = true;
        Request {
            id,
            generation: seed.generation,
        }
    }

    #[test]
    fn reconcile_tracks_owner_snapshots_and_preserves_unchanged_state() {
        let mut seeds = WatchSeeds::default();
        seeds.reconcile([(1, run("A")), (2, run("B"))]);
        assert_eq!(seeds.seeds.len(), 2);
        seeds.seeds.get_mut(&1).unwrap().requested = true;
        seeds
            .seeds
            .get_mut(&1)
            .unwrap()
            .seen
            .insert("observed".into());
        seeds.reconcile([(1, run("A"))]);
        assert_eq!(seeds.seeds.len(), 1);
        assert!(seeds.seeds[&1].requested);
        assert!(seeds.seeds[&1].seen.contains("observed"));
        seeds.reconcile([(1, run("replacement"))]);
        assert_eq!(seeds.seeds[&1].selector, run("replacement"));
        assert!(!seeds.seeds[&1].requested);
        seeds.reconcile([]);
        assert!(seeds.seeds.is_empty());
    }

    #[test]
    fn on_frame_rejects_unknown_subscription_but_tracks_live_bus_frames() {
        let mut seeds = WatchSeeds::default();
        requested(&mut seeds, 1, run("A"));
        let frame = json!({
            "type": "stage_boundary", "run_id": "A", "stage": "work",
            "stage_type": "agent", "stage_run_id": "one", "active": false
        });
        seeds.on_frame(Some(99), &json!({"type": "replay_checkpoint"}));
        seeds.on_frame(Some(99), &frame);
        assert!(seeds.seeds[&1].seen.is_empty());
        seeds.on_frame(Some(1), &frame);
        assert!(seeds.seeds[&1].seen.contains(&execution("A", "one").key()));
        seeds.seeds.get_mut(&1).unwrap().seen.clear();
        seeds.on_frame(None, &frame);
        assert!(seeds.seeds[&1].seen.contains(&execution("A", "one").key()));
    }

    #[test]
    fn apply_rejects_selector_mismatch_and_unopened_owner() {
        let mut app = App::new();
        let mut seeds = WatchSeeds::default();
        seeds.reconcile([(1, run("A"))]);
        let request = Request {
            id: 1,
            generation: 0,
        };
        seeds.apply(&mut app, request, &run("A"), vec![execution("A", "one")]);
        assert!(app.live_executions.is_empty());
        seeds.seeds.get_mut(&1).unwrap().requested = true;
        seeds.apply(&mut app, request, &run("B"), vec![execution("B", "one")]);
        assert!(app.live_executions.is_empty());
        seeds.apply(&mut app, request, &run("A"), vec![execution("B", "one")]);
        assert!(app.live_executions.is_empty());
        let exact = execution("A", "one");
        let exact_request = requested(&mut seeds, 2, exact.target());
        seeds.apply(
            &mut app,
            exact_request,
            &exact.target(),
            vec![execution("A", "sibling"), exact.clone()],
        );
        assert_eq!(app.live_executions.len(), 1);
        assert_eq!(app.live_executions.get(&exact.key()), Some(&exact));
    }

    #[test]
    fn reconcile_rejects_closed_and_replaced_owner_results() {
        let mut app = App::new();
        let mut seeds = WatchSeeds::default();
        let closed_request = requested(&mut seeds, 1, run("A"));
        seeds.reconcile([]);
        seeds.apply(
            &mut app,
            closed_request,
            &run("A"),
            vec![execution("A", "one")],
        );
        assert!(app.live_executions.is_empty());
        let replaced_request = requested(&mut seeds, 1, run("A"));
        seeds.reconcile([(1, run("B"))]);
        assert!(!seeds.seeds[&1].requested);
        seeds.apply(
            &mut app,
            replaced_request,
            &run("A"),
            vec![execution("A", "one")],
        );
        let current_request = requested(&mut seeds, 1, run("B"));
        seeds.apply(
            &mut app,
            replaced_request,
            &run("A"),
            vec![execution("A", "one")],
        );
        assert!(app.live_executions.is_empty());
        let current = execution("B", "two");
        seeds.apply(&mut app, current_request, &run("B"), vec![current.clone()]);
        assert_eq!(app.live_executions.get(&current.key()), Some(&current));
    }

    #[test]
    #[should_panic(expected = "duplicate watch subscription ID")]
    fn duplicate_subscription_ids_are_rejected() {
        WatchSeeds::default().reconcile([(1, run("A")), (1, run("B"))]);
    }

    #[test]
    fn replay_marked_boundary_counts_as_seen() {
        let mut app = App::new();
        let mut seeds = WatchSeeds::default();
        let request = requested(&mut seeds, 1, run("A"));
        let current = execution("A", "one");
        let mut frame = json!({
            "type": "stage_boundary", "run_id": "A", "stage": "work",
            "stage_type": "agent", "stage_run_id": "one", "active": true,
            "replay": true
        });
        seeds.observe(&frame);
        assert!(seeds.seeds[&1].seen.contains(&current.key()));
        frame.as_object_mut().unwrap().remove("replay");
        seeds.observe_subscription(1, &frame);
        assert!(seeds.seeds[&1].seen.contains(&current.key()));
        seeds.apply(&mut app, request, &run("A"), vec![current.clone()]);
        assert!(app.live_executions.is_empty());
        frame["replay"] = json!(false);
        seeds.observe(&frame);
        assert!(seeds.seeds[&1].seen.is_empty());
        assert!(seeds.seeds[&1].finished);
        // Duplicate results cannot alter a completed snapshot.
        seeds.apply(&mut app, request, &run("A"), vec![execution("A", "late")]);
        assert!(app.live_executions.is_empty());
    }

    #[test]
    fn live_subscription_boundary_after_checkpoint_suppresses_snapshot() {
        let mut app = App::new();
        let mut seeds = WatchSeeds::default();
        let request = requested(&mut seeds, 1, run("A"));
        seeds.on_frame(Some(1), &json!({"type": "replay_checkpoint"}));
        seeds.on_frame(
            Some(1),
            &json!({
                "type": "stage_boundary", "run_id": "A", "stage": "work",
                "stage_type": "agent", "stage_run_id": "one", "active": false
            }),
        );
        seeds.apply(&mut app, request, &run("A"), vec![execution("A", "one")]);
        assert!(app.live_executions.is_empty());
        assert!(seeds.seeds[&1].seen.is_empty());
    }

    #[test]
    fn inactive_boundary_since_opening_wins_over_stale_snapshot() {
        let mut app = App::new();
        let mut seeds = WatchSeeds::default();
        seeds.reconcile([(1, run("A"))]);
        let stale = execution("A", "old");
        seeds.observe(&json!({
            "type": "stage_boundary", "run_id": "A", "stage": "work",
            "stage_type": "agent", "stage_run_id": "old", "active": false
        }));
        // Reconciliation while opening must retain observations, even before Opened.
        seeds.reconcile([(1, run("A"))]);
        assert!(seeds.seeds[&1].seen.contains(&stale.key()));
        let request = requested(&mut seeds, 1, run("A"));
        let fresh = execution("A", "new");
        seeds.apply(
            &mut app,
            request,
            &run("A"),
            vec![stale.clone(), fresh.clone()],
        );
        assert!(!app.live_executions.contains_key(&stale.key()));
        assert_eq!(app.live_executions.get(&fresh.key()), Some(&fresh));
    }

    #[test]
    fn active_boundary_since_opening_wins_over_snapshot() {
        let mut app = App::new();
        let mut seeds = WatchSeeds::default();
        let request = requested(&mut seeds, 1, run("A"));
        let current = execution("A", "one");
        seeds.observe(&json!({
            "type": "stage_boundary", "run_id": "A", "stage": "work",
            "stage_type": "agent", "stage_run_id": "one", "active": true
        }));
        app.live_executions.insert(current.key(), current.clone());
        let mut snapshot = current.clone();
        snapshot.stage_type = "exec".into();
        seeds.apply(&mut app, request, &run("A"), vec![snapshot]);
        assert_eq!(app.live_executions.get(&current.key()), Some(&current));
    }

    #[test]
    fn completed_subscription_rejects_late_result() {
        let mut app = App::new();
        let mut seeds = WatchSeeds::default();
        let request = requested(&mut seeds, 1, run("A"));
        seeds.closed(1);
        seeds.reconcile([(1, run("A"))]);
        seeds.apply(&mut app, request, &run("A"), vec![execution("A", "one")]);
        assert!(app.live_executions.is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn failed_read_is_silent_and_stale_open_does_not_read() {
        let _sandbox = Sandbox::new();
        let mut seeds = WatchSeeds::default();
        seeds.reconcile([(1, run("missing"))]);
        let (sender, mut receiver) = mpsc::unbounded_channel();
        seeds.opened(2, &sender);
        seeds.opened(1, &sender);
        drop(sender);
        let event = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap();
        let store_queries::ResultEvent::ActiveInvocations {
            request: Request { id, generation },
            selector,
            executions,
        } = event
        else {
            panic!("expected silent seed completion");
        };
        assert!(executions.is_empty());
        assert!(generation > 0);
        assert_eq!(generation, seeds.seeds[&id].generation);
        seeds.apply(
            &mut App::new(),
            Request { id, generation },
            &selector,
            executions,
        );
        assert!(seeds.seeds[&1].finished);
        assert!(seeds.seeds[&1].seen.is_empty());
        assert!(receiver.recv().await.is_none());
    }

    #[test]
    fn seed_updates_listed_executions_and_leaves_unlisted_entries_untouched() {
        let mut app = App::new();
        let existing = execution("A", "one");
        let unlisted = execution("A", "unlisted");
        let unrelated = execution("B", "other");
        for item in [&existing, &unlisted, &unrelated] {
            app.live_executions.insert(item.key(), item.clone());
        }
        let mut seeds = WatchSeeds::default();
        let request = requested(&mut seeds, 1, run("A"));
        assert_eq!(app.live_executions.len(), 3);
        let mut snapshot = existing.clone();
        snapshot.stage_type = "exec".into();
        let added = execution("A", "two");
        seeds.apply(
            &mut app,
            request,
            &run("A"),
            vec![snapshot.clone(), added.clone()],
        );
        assert_eq!(app.live_executions.len(), 4);
        assert_eq!(app.live_executions.get(&existing.key()), Some(&snapshot));
        assert_eq!(app.live_executions.get(&unlisted.key()), Some(&unlisted));
        assert_eq!(app.live_executions.get(&unrelated.key()), Some(&unrelated));
        assert_eq!(app.live_executions.get(&added.key()), Some(&added));
    }

    // Receive the real blocking read, then let each test choose application order.
    struct ReadResult {
        request: Request,
        selector: Target,
        executions: Vec<LiveExecution>,
    }

    impl ReadResult {
        async fn take(
            receiver: &mut mpsc::UnboundedReceiver<store_queries::ResultEvent>,
            seeds: &WatchSeeds,
            id: u64,
            selector: &Target,
        ) -> Self {
            let event = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                .await
                .expect("seed read timed out")
                .expect("seed channel closed");
            let store_queries::ResultEvent::ActiveInvocations {
                request,
                selector: actual_selector,
                executions,
            } = event
            else {
                panic!("expected active invocations result");
            };
            assert_eq!(request.id, id);
            assert_eq!(&actual_selector, selector);
            assert!(request.generation > 0);
            assert_eq!(request.generation, seeds.seeds[&id].generation);
            Self {
                request,
                selector: actual_selector,
                executions,
            }
        }

        fn apply(self, seeds: &mut WatchSeeds, app: &mut App) {
            seeds.apply(app, self.request, &self.selector, self.executions);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reconnect_reads_invocation_started_during_outage_and_boundaries_win() {
        let sandbox = Sandbox::new();
        for boundary in [None, Some(false), Some(true)] {
            sandbox.persist("A", "before-outage");
            let mut app = App::new();
            let mut seeds = WatchSeeds::default();
            let (sender, mut receiver) = mpsc::unbounded_channel();
            seeds.reconcile([(1, run("A"))]);
            seeds.opened(1, &sender);
            let initial = ReadResult::take(&mut receiver, &seeds, 1, &run("A")).await;
            let before = execution("A", "before-outage");
            assert_eq!(initial.executions, vec![before.clone()]);
            let initial_generation = initial.request.generation;
            initial.apply(&mut seeds, &mut app);
            assert_eq!(app.live_executions.get(&before.key()), Some(&before));
            assert!(seeds.seeds[&1].finished);

            // The new invocation starts in the store without any watch frames.
            sandbox.persist("A", "during-outage");
            seeds.reconnected(1, &sender);
            let current = ReadResult::take(&mut receiver, &seeds, 1, &run("A")).await;
            let snapshot = execution("A", "during-outage");
            assert_eq!(current.executions, vec![snapshot.clone()]);
            assert!(current.request.generation > initial_generation);
            assert!(!app.live_executions.contains_key(&snapshot.key()));

            let mut live = snapshot.clone();
            live.stage_type = "live-authoritative".into();
            if let Some(active) = boundary {
                seeds.on_frame(
                    Some(1),
                    &json!({
                        "type": "stage_boundary", "run_id": "A", "stage": "work",
                        "stage_type": "live-authoritative", "stage_run_id": "during-outage",
                        "active": active
                    }),
                );
                if active {
                    app.live_executions.insert(live.key(), live.clone());
                }
            }
            current.apply(&mut seeds, &mut app);
            let expected = match boundary {
                None => Some(&snapshot),
                Some(true) => Some(&live),
                Some(false) => None,
            };
            assert_eq!(app.live_executions.get(&snapshot.key()), expected);
            assert_eq!(app.live_executions.get(&before.key()), Some(&before));
            assert!(seeds.seeds[&1].finished);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reconnect_rejects_old_reads_and_new_boundaries_win() {
        let sandbox = Sandbox::new();
        sandbox.persist("A", "one");
        // Exercise both an unfinished and a completed old discovery window.
        for completed in [false, true] {
            for active in [false, true] {
                for replay in [false, true] {
                    let mut app = App::new();
                    let mut seeds = WatchSeeds::default();
                    let (sender, mut receiver) = mpsc::unbounded_channel();
                    seeds.reconcile([(1, run("A"))]);
                    seeds.opened(1, &sender);
                    let old = ReadResult::take(&mut receiver, &seeds, 1, &run("A")).await;
                    assert_eq!(old.executions, vec![execution("A", "one")]);
                    let old_generation = old.request.generation;
                    if completed {
                        seeds.apply(&mut app, old.request, &run("A"), vec![]);
                    }
                    seeds.observe(&json!({
                        "type": "stage_boundary", "run_id": "A", "stage": "work",
                        "stage_type": "agent", "stage_run_id": "before", "active": false
                    }));
                    seeds.reconnected(1, &sender);
                    assert!(seeds.seeds[&1].requested);
                    assert!(!seeds.seeds[&1].finished);
                    assert!(seeds.seeds[&1].seen.is_empty());
                    let current_generation = seeds.seeds[&1].generation;
                    assert!(current_generation > old_generation);
                    let current = ReadResult::take(&mut receiver, &seeds, 1, &run("A")).await;
                    old.apply(&mut seeds, &mut app);
                    assert!(app.live_executions.is_empty());
                    assert!(!seeds.seeds[&1].finished);
                    assert_eq!(seeds.seeds[&1].generation, current_generation);

                    let mut live = execution("A", "one");
                    live.stage_type = "live-authoritative".into();
                    if active {
                        app.live_executions.insert(live.key(), live.clone());
                    }
                    seeds.on_frame(
                        Some(1),
                        &json!({
                            "type": "stage_boundary", "run_id": "A", "stage": "work",
                            "stage_type": "live-authoritative", "stage_run_id": "one",
                            "active": active, "replay": replay
                        }),
                    );
                    assert!(seeds.seeds[&1].seen.contains(&live.key()));
                    current.apply(&mut seeds, &mut app);
                    assert_eq!(
                        app.live_executions.get(&live.key()),
                        active.then_some(&live)
                    );
                    assert!(seeds.seeds[&1].finished);
                    assert!(seeds.seeds[&1].seen.is_empty());
                    drop(sender);
                    assert!(
                        tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                            .await
                            .unwrap()
                            .is_none()
                    );
                }
            }
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn repeated_reconnect_invalidates_every_pending_read() {
        let sandbox = Sandbox::new();
        sandbox.persist("A", "one");
        let mut app = App::new();
        let mut seeds = WatchSeeds::default();
        let (sender, mut receiver) = mpsc::unbounded_channel();
        seeds.reconcile([(1, run("A"))]);
        seeds.opened(1, &sender);
        let mut pending = vec![ReadResult::take(&mut receiver, &seeds, 1, &run("A")).await];
        for _ in 0..3 {
            let previous = seeds.seeds[&1].generation;
            seeds.reconnected(1, &sender);
            assert!(seeds.seeds[&1].generation > previous);
            pending.push(ReadResult::take(&mut receiver, &seeds, 1, &run("A")).await);
        }
        let current = pending.pop().unwrap();
        let generation = current.request.generation;
        // Deliberately apply out of issue order, before the newest read.
        for stale in pending.into_iter().rev() {
            stale.apply(&mut seeds, &mut app);
            assert!(app.live_executions.is_empty());
            assert!(!seeds.seeds[&1].finished);
            assert_eq!(seeds.seeds[&1].generation, generation);
        }
        current.apply(&mut seeds, &mut app);
        let expected = execution("A", "one");
        assert_eq!(app.live_executions.get(&expected.key()), Some(&expected));
        assert!(seeds.seeds[&1].finished);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reused_owner_and_a_b_a_replacement_reject_old_tokens() {
        let sandbox = Sandbox::new();
        sandbox.persist("A", "one");
        sandbox.persist("B", "two");
        for replace in [false, true] {
            let mut app = App::new();
            let mut seeds = WatchSeeds::default();
            let (sender, mut receiver) = mpsc::unbounded_channel();
            seeds.reconcile([(1, run("A"))]);
            seeds.opened(1, &sender);
            let old_a = ReadResult::take(&mut receiver, &seeds, 1, &run("A")).await;
            let mut stale = vec![old_a];
            if replace {
                seeds.reconcile([(1, run("B"))]);
                seeds.opened(1, &sender);
                let b = ReadResult::take(&mut receiver, &seeds, 1, &run("B")).await;
                assert!(b.request.generation > stale[0].request.generation);
                stale.push(b);
            } else {
                seeds.closed(1);
            }
            seeds.reconcile([(1, run("A"))]);
            seeds.opened(1, &sender);
            let current = ReadResult::take(&mut receiver, &seeds, 1, &run("A")).await;
            for old in &stale {
                assert!(current.request.generation > old.request.generation);
            }
            for old in stale {
                old.apply(&mut seeds, &mut app);
                assert!(app.live_executions.is_empty());
                assert!(!seeds.seeds[&1].finished);
                assert_eq!(seeds.seeds[&1].generation, current.request.generation);
            }
            current.apply(&mut seeds, &mut app);
            let expected = execution("A", "one");
            assert_eq!(app.live_executions.len(), 1);
            assert_eq!(app.live_executions.get(&expected.key()), Some(&expected));
            assert!(seeds.seeds[&1].finished);
        }
    }

    struct Sandbox {
        _lock: MutexGuard<'static, ()>,
        _dir: tempfile::TempDir,
        previous: Option<OsString>,
    }

    impl Sandbox {
        fn new() -> Self {
            let lock = super::super::test_support::CONFIG_ENV_LOCK.lock().unwrap();
            let dir = tempfile::tempdir().unwrap();
            let previous = std::env::var_os("GREMLINS_SANDBOX_ROOT");
            std::env::set_var("GREMLINS_SANDBOX_ROOT", dir.path());
            gremlins::config::clear_global();
            Self {
                _lock: lock,
                _dir: dir,
                previous,
            }
        }

        fn persist(&self, id: &str, stage_run_id: &str) {
            let dir = gremlins::config::state_root().join(format!("{}-0001", id.replace(':', "=")));
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(
                dir.join("state.json"),
                serde_json::to_vec(&json!({
                    "id": id, "status": "running", "stage": "work",
                    "started_at": "2025-01-01", "pid": std::process::id(),
                    "project_root": "/tmp", "attempt": "0001",
                    "definition_path": "definition.json",
                    "active_invocations": {
                        stage_run_id: { "stage": "work", "stage_type": "agent" }
                    }
                }))
                .unwrap(),
            )
            .unwrap();
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn persisted_run_without_frames_is_seeded_once_and_does_not_read_child() {
        let sandbox = Sandbox::new();
        sandbox.persist("parent", "parent-invocation");
        sandbox.persist("parent:child", "child-invocation");
        assert_eq!(
            gremlins::executor::gremlin::Gremlin::from("parent:child")
                .unwrap()
                .active_invocations()
                .len(),
            1
        );
        let mut app = App::new();
        let mut seeds = WatchSeeds::default();
        let selector = run("parent");
        seeds.reconcile([(7, selector.clone())]);
        let (sender, mut receiver) = mpsc::unbounded_channel();
        // No daemon frames arrive: Opened alone must initiate discovery.
        seeds.opened(7, &sender);
        seeds.reconcile([(7, selector.clone())]);
        seeds.opened(7, &sender);
        let event = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap();
        let store_queries::ResultEvent::ActiveInvocations {
            request: Request { id, generation },
            selector,
            executions,
        } = event
        else {
            panic!("expected active invocations result");
        };
        assert_eq!(id, 7);
        assert_eq!(selector, run("parent"));
        assert_eq!(executions, vec![execution("parent", "parent-invocation")]);
        assert!(generation > 0);
        assert_eq!(generation, seeds.seeds[&id].generation);
        seeds.apply(&mut app, Request { id, generation }, &selector, executions);
        let expected = execution("parent", "parent-invocation");
        assert_eq!(app.live_executions.len(), 1);
        assert_eq!(app.live_executions.get(&expected.key()), Some(&expected));
        // All blocking tasks retain a sender until completion. Closing our sender
        // makes channel exhaustion a deterministic duplicate-query check.
        drop(sender);
        assert!(
            tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                .await
                .unwrap()
                .is_none()
        );
    }

    impl Drop for Sandbox {
        fn drop(&mut self) {
            match &self.previous {
                Some(value) => std::env::set_var("GREMLINS_SANDBOX_ROOT", value),
                None => std::env::remove_var("GREMLINS_SANDBOX_ROOT"),
            }
            gremlins::config::clear_global();
        }
    }
}
