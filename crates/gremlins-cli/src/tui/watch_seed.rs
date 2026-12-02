//! Best-effort persisted discovery, independent of watch replay and sequence state.
use std::collections::{HashMap, HashSet};

use super::{
    app::App,
    render_context::{LiveExecution, Target},
    store_queries,
};
use tokio::sync::mpsc;

#[derive(Default)]
pub(super) struct WatchSeeds(HashMap<u64, Seed>);

struct Seed {
    selector: Target,
    seen: HashSet<String>,
    requested: bool,
    finished: bool,
    replaying: bool,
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
        self.0
            .retain(|id, seed| owners.get(id) == Some(&seed.selector));
        for (id, selector) in owners {
            self.0.entry(id).or_insert_with(|| Seed {
                selector,
                seen: HashSet::new(),
                requested: false,
                finished: false,
                replaying: true,
            });
        }
    }

    pub fn opened(&mut self, id: u64, sender: &mpsc::UnboundedSender<store_queries::ResultEvent>) {
        let Some(seed) = self.0.get_mut(&id) else {
            return;
        };
        if seed.requested {
            return;
        }
        seed.requested = true;
        fetch_active_invocations(sender, id, seed.selector.clone());
    }

    pub fn closed(&mut self, id: u64) {
        self.0.remove(&id);
    }

    /// Subscription boundaries are replay until its checkpoint, unlike live bus frames.
    pub fn observe_subscription(&mut self, id: u64, frame: &serde_json::Value) {
        let Some(seed) = self.0.get_mut(&id) else {
            return;
        };
        match frame["type"].as_str() {
            Some("watched") if frame["replay"] == true => seed.replaying = true,
            Some("replay_checkpoint") => seed.replaying = false,
            _ => {}
        }
        if !seed.replaying {
            self.observe(frame);
        }
    }

    pub fn observe(&mut self, frame: &serde_json::Value) {
        if frame["type"] != "stage_boundary" || frame["replay"].as_bool() == Some(true) {
            return;
        }
        let Some(invocation) = super::protocol::invocation_from_frame(frame) else {
            return;
        };
        let execution = LiveExecution::from(invocation);
        for seed in self.0.values_mut() {
            if !seed.finished && super::watch_target_matches(&seed.selector, &execution.target()) {
                seed.seen.insert(execution.key());
            }
        }
    }

    pub fn apply(
        &mut self,
        app: &mut App,
        id: u64,
        selector: &Target,
        executions: Vec<LiveExecution>,
    ) {
        let Some(seed) = self
            .0
            .get_mut(&id)
            .filter(|seed| seed.requested && !seed.finished && &seed.selector == selector)
        else {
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
    id: u64,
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
            id,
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
    fn requested(seeds: &mut WatchSeeds, id: u64, selector: Target) {
        seeds.reconcile([(id, selector)]);
        seeds.0.get_mut(&id).unwrap().requested = true;
    }

    #[test]
    fn reconcile_tracks_owner_snapshots_and_preserves_unchanged_state() {
        let mut seeds = WatchSeeds::default();
        seeds.reconcile([(1, run("A")), (2, run("B"))]);
        assert_eq!(seeds.0.len(), 2);
        seeds.0.get_mut(&1).unwrap().requested = true;
        seeds.0.get_mut(&1).unwrap().seen.insert("observed".into());
        seeds.reconcile([(1, run("A"))]);
        assert_eq!(seeds.0.len(), 1);
        assert!(seeds.0[&1].requested);
        assert!(seeds.0[&1].seen.contains("observed"));
        seeds.reconcile([(1, run("replacement"))]);
        assert_eq!(seeds.0[&1].selector, run("replacement"));
        assert!(!seeds.0[&1].requested);
        seeds.reconcile([]);
        assert!(seeds.0.is_empty());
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
        seeds.on_frame(Some(1), &frame);
        assert!(seeds.0[&1].seen.is_empty());
        seeds.on_frame(None, &frame);
        assert!(seeds.0[&1].seen.contains(&execution("A", "one").key()));
    }

    #[test]
    fn apply_rejects_selector_mismatch_and_unopened_owner() {
        let mut app = App::new();
        let mut seeds = WatchSeeds::default();
        seeds.reconcile([(1, run("A"))]);
        seeds.apply(&mut app, 1, &run("A"), vec![execution("A", "one")]);
        assert!(app.live_executions.is_empty());
        seeds.0.get_mut(&1).unwrap().requested = true;
        seeds.apply(&mut app, 1, &run("B"), vec![execution("B", "one")]);
        assert!(app.live_executions.is_empty());
        seeds.apply(&mut app, 1, &run("A"), vec![execution("B", "one")]);
        assert!(app.live_executions.is_empty());
        let exact = execution("A", "one");
        requested(&mut seeds, 2, exact.target());
        seeds.apply(
            &mut app,
            2,
            &exact.target(),
            vec![execution("A", "sibling")],
        );
        assert!(app.live_executions.is_empty());
        seeds.apply(&mut app, 2, &exact.target(), vec![exact.clone()]);
        assert_eq!(app.live_executions.get(&exact.key()), Some(&exact));
    }

    #[test]
    fn reconcile_rejects_closed_and_replaced_owner_results() {
        let mut app = App::new();
        let mut seeds = WatchSeeds::default();
        requested(&mut seeds, 1, run("A"));
        seeds.reconcile([]);
        seeds.apply(&mut app, 1, &run("A"), vec![execution("A", "one")]);
        assert!(app.live_executions.is_empty());
        requested(&mut seeds, 1, run("A"));
        seeds.reconcile([(1, run("B"))]);
        assert!(!seeds.0[&1].requested);
        seeds.apply(&mut app, 1, &run("A"), vec![execution("A", "one")]);
        seeds.0.get_mut(&1).unwrap().requested = true;
        seeds.apply(&mut app, 1, &run("A"), vec![execution("A", "one")]);
        assert!(app.live_executions.is_empty());
        let current = execution("B", "two");
        seeds.apply(&mut app, 1, &run("B"), vec![current.clone()]);
        assert_eq!(app.live_executions.get(&current.key()), Some(&current));
    }

    #[test]
    #[should_panic(expected = "duplicate watch subscription ID")]
    fn duplicate_subscription_ids_are_rejected() {
        WatchSeeds::default().reconcile([(1, run("A")), (1, run("B"))]);
    }

    #[test]
    fn replay_does_not_suppress_seed_and_completion_stops_tracking() {
        let mut app = App::new();
        let mut seeds = WatchSeeds::default();
        requested(&mut seeds, 1, run("A"));
        let current = execution("A", "one");
        let mut frame = json!({
            "type": "stage_boundary", "run_id": "A", "stage": "work",
            "stage_type": "agent", "stage_run_id": "one", "active": true,
            "replay": true
        });
        seeds.observe(&frame);
        frame.as_object_mut().unwrap().remove("replay");
        seeds.observe_subscription(1, &frame);
        assert!(seeds.0[&1].seen.is_empty());
        seeds.apply(&mut app, 1, &run("A"), vec![current.clone()]);
        assert_eq!(app.live_executions.get(&current.key()), Some(&current));
        frame["replay"] = json!(false);
        seeds.observe(&frame);
        assert!(seeds.0[&1].seen.is_empty());
        assert!(seeds.0[&1].finished);
        // Duplicate results cannot alter a completed snapshot.
        seeds.apply(&mut app, 1, &run("A"), vec![execution("A", "late")]);
        assert_eq!(app.live_executions.len(), 1);
    }

    #[test]
    fn live_subscription_boundary_after_checkpoint_suppresses_snapshot() {
        let mut app = App::new();
        let mut seeds = WatchSeeds::default();
        requested(&mut seeds, 1, run("A"));
        seeds.on_frame(Some(1), &json!({"type": "replay_checkpoint"}));
        seeds.on_frame(
            Some(1),
            &json!({
                "type": "stage_boundary", "run_id": "A", "stage": "work",
                "stage_type": "agent", "stage_run_id": "one", "active": false
            }),
        );
        seeds.apply(&mut app, 1, &run("A"), vec![execution("A", "one")]);
        assert!(app.live_executions.is_empty());
        assert!(seeds.0[&1].seen.is_empty());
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
        assert!(seeds.0[&1].seen.contains(&stale.key()));
        seeds.0.get_mut(&1).unwrap().requested = true;
        let fresh = execution("A", "new");
        seeds.apply(&mut app, 1, &run("A"), vec![stale.clone(), fresh.clone()]);
        assert!(!app.live_executions.contains_key(&stale.key()));
        assert_eq!(app.live_executions.get(&fresh.key()), Some(&fresh));
    }

    #[test]
    fn active_boundary_since_opening_wins_over_snapshot() {
        let mut app = App::new();
        let mut seeds = WatchSeeds::default();
        requested(&mut seeds, 1, run("A"));
        let current = execution("A", "one");
        seeds.observe(&json!({
            "type": "stage_boundary", "run_id": "A", "stage": "work",
            "stage_type": "agent", "stage_run_id": "one", "active": true
        }));
        app.live_executions.insert(current.key(), current.clone());
        let mut snapshot = current.clone();
        snapshot.stage_type = "exec".into();
        seeds.apply(&mut app, 1, &run("A"), vec![snapshot]);
        assert_eq!(app.live_executions.get(&current.key()), Some(&current));
    }

    #[test]
    fn completed_subscription_rejects_late_result() {
        let mut app = App::new();
        let mut seeds = WatchSeeds::default();
        requested(&mut seeds, 1, run("A"));
        seeds.closed(1);
        seeds.reconcile([(1, run("A"))]);
        seeds.apply(&mut app, 1, &run("A"), vec![execution("A", "one")]);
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
            id,
            selector,
            executions,
        } = event
        else {
            panic!("expected silent seed completion");
        };
        assert!(executions.is_empty());
        seeds.apply(&mut App::new(), id, &selector, executions);
        assert!(seeds.0[&1].finished);
        assert!(seeds.0[&1].seen.is_empty());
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
        requested(&mut seeds, 1, run("A"));
        assert_eq!(app.live_executions.len(), 3);
        let mut snapshot = existing.clone();
        snapshot.stage_type = "exec".into();
        let added = execution("A", "two");
        seeds.apply(
            &mut app,
            1,
            &run("A"),
            vec![snapshot.clone(), added.clone()],
        );
        assert_eq!(app.live_executions.len(), 4);
        assert_eq!(app.live_executions.get(&existing.key()), Some(&snapshot));
        assert_eq!(app.live_executions.get(&unlisted.key()), Some(&unlisted));
        assert_eq!(app.live_executions.get(&unrelated.key()), Some(&unrelated));
        assert_eq!(app.live_executions.get(&added.key()), Some(&added));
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
            id,
            selector,
            executions,
        } = event
        else {
            panic!("expected active invocations result");
        };
        assert_eq!(id, 7);
        assert_eq!(selector, run("parent"));
        assert_eq!(executions, vec![execution("parent", "parent-invocation")]);
        seeds.apply(&mut app, id, &selector, executions);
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
