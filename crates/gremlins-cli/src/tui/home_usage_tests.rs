//! Home run accounting is independent of the reasoning band's TurnComplete totals.
use super::{
    app::{App, ConversationStatus, Target},
    bus_events,
    screen::LiveArea,
    screen_app,
    session_chat_events::apply_session_chat_identity,
    store_queries,
    watch_seed::WatchSeeds,
};
use gremlins::{
    definition::StaticDefinition,
    executor::gremlin::{Gremlin, GremlinConfig, RunListing, RunUsage},
    log_record::LogRecord,
};
use ratatui::backend::TestBackend;
use serde_json::{json, Value};

fn usage(revision: u64, prompt: u64, cached: u64, completion: u64, reasoning: u64) -> RunUsage {
    RunUsage {
        revision,
        prompt_tokens: Some(prompt),
        cached_input_tokens: Some(cached),
        completion_tokens: Some(completion),
        reasoning_tokens: Some(reasoning),
        ..Default::default()
    }
}

fn first_usage() -> RunUsage {
    usage(1, 100, 80, 12, 2)
}

fn cumulative_usage() -> RunUsage {
    usage(2, 1000, 260, 36, 5)
}

fn listing(id: &str, usage: RunUsage) -> RunListing {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("home.json");
    std::fs::write(&path, r#"{"default_model": "openai/true", "stages": []}"#).unwrap();
    let definition =
        StaticDefinition::from_expanded_bytes(&std::fs::read(&path).unwrap(), None, None).unwrap();
    let gremlin = Gremlin::init(
        "home-usage",
        &path,
        &definition,
        &Default::default(),
        None,
        &GremlinConfig {
            ephemeral: true,
            ..Default::default()
        },
        std::sync::Arc::new(gremlins::config::Config::default()),
    )
    .unwrap();
    let mut view = gremlin.status_view();
    view.id = id.into();
    view.status = "running".into();
    view.usage = usage;
    RunListing {
        root_stage: String::new(),
        view,
        launch_cmd: String::new(),
    }
}

struct Home {
    app: App,
    live: LiveArea<TestBackend>,
    seeds: WatchSeeds,
    seq: u64,
}

impl Home {
    fn idle() -> Self {
        let app = App::new();
        let mut live = LiveArea::with_backend(TestBackend::new(120, 24), 120, 24);
        screen_app::sync_app_state(&mut live, &app);
        Self {
            app,
            live,
            seeds: WatchSeeds::default(),
            seq: 0,
        }
    }

    fn new() -> Self {
        let mut home = Self::idle();
        home.app
            .conversations
            .begin_session_chat_turn("outer".into());
        let target = home.app.session_chat_target();
        home.app
            .set_conversation_status(target.clone(), ConversationStatus::Running);
        home.app.active_request = true;
        home.live.submit_prompt("open outer turn".into());
        home.live.with_target_transcript(&target, |_, reasoning| {
            reasoning.set_title(crate::presentation::REASONING_PLACEHOLDER_TITLE);
        });
        home
    }

    fn id(&self) -> String {
        self.app.chat_run_id.clone().unwrap()
    }

    fn bus(&mut self, id: &str, event: Value) {
        self.seq += 1;
        let record = LogRecord::decode(
            &json!({"ts":0,"seq":self.seq,"corr_id":format!("r:{id}"),"event":event}).to_string(),
        )
        .unwrap();
        bus_events::apply(&mut self.app, &mut self.seeds, record);
    }

    fn commit(&mut self, id: &str, usage: RunUsage) {
        self.bus(
            id,
            json!({"type":"usage_committed","revision":usage.revision,"usage":usage}),
        );
    }

    fn snapshot(&mut self, usage: RunUsage, generation: u64) {
        let row = listing(&self.id(), usage);
        assert!(store_queries::reconcile_store_snapshot(
            &mut self.app,
            generation,
            generation,
            &[row],
        )
        .is_empty());
    }

    fn title(&mut self) -> Option<String> {
        self.live
            .with_target_transcript(&self.app.session_chat_target(), |_, reasoning| {
                reasoning.title().map(str::to_owned)
            })
    }

    fn rendered(&mut self) -> String {
        screen_app::compose(&mut self.live, &self.app, None).unwrap();
        let buffer = self.live.backend().buffer();
        let area = buffer.area;
        (area.y..area.bottom())
            .map(|y| {
                (area.x..area.right())
                    .map(|x| buffer[(x, y)].symbol())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn assert_cumulative_accounting(&self) {
        let run = &self.app.active_runs[&self.id()];
        assert_eq!(run.usage_revision, Some(2));
        assert_eq!(run.prompt_tokens, Some(1000));
        assert_eq!(run.cached_input_tokens, Some(260));
        assert_eq!(run.completion_tokens, Some(36));
        assert_eq!(run.reasoning_tokens, Some(5));
    }
}

#[test]
fn idle_home_saved_usage_does_not_change_the_rendered_frame() {
    let mut home = Home::idle();
    // Fill the viewport so the final known transcript row must abut the composer.
    for row in 0..24 {
        home.live
            .push_transcript_line(format!("idle transcript row {row}"));
    }
    home.app.replace_input("idle composer draft");
    // Keep the listing/status metadata identical across the accounting update.
    home.snapshot(RunUsage::default(), 0);
    let idle_frame = home.rendered();
    home.snapshot(cumulative_usage(), 1);
    for _ in 0..2 {
        let rendered = home.rendered();
        assert_eq!(rendered, idle_frame);
        let rows: Vec<_> = rendered.lines().collect();
        let transcript_row = rows
            .iter()
            .position(|row| row.contains("idle transcript row 23"))
            .expect("known transcript tail is visible");
        let composer_row = rows
            .iter()
            .position(|row| row.contains("idle composer draft"))
            .expect("composer draft is visible");
        assert_eq!(composer_row, transcript_row + 1, "{rendered}");
        home.assert_cumulative_accounting();
        assert_eq!(home.title(), None);
        assert!(!home
            .live
            .target_has_current_turn(&home.app.session_chat_target()));
    }
}

#[test]
fn persisted_listing_recovers_home_without_frames_and_older_reads_and_duplicates_do_not_regress() {
    let mut home = Home::idle();
    home.snapshot(cumulative_usage(), 0);
    assert_eq!(home.seq, 0);
    assert!(!home.app.active_request);
    assert_eq!(home.title(), None);
    home.assert_cumulative_accounting();
    let idle_frame = home.rendered();
    assert_eq!(home.title(), None);
    home.snapshot(first_usage(), 1);
    home.assert_cumulative_accounting();
    assert_eq!(home.rendered(), idle_frame);
    let id = home.id();
    home.commit(&id, first_usage());
    home.assert_cumulative_accounting();
    // A conflicting duplicate revision must not overwrite the committed snapshot.
    home.commit(&id, usage(2, 1, 1, 1, 1));
    home.assert_cumulative_accounting();
    assert_eq!(home.rendered(), idle_frame);
}

#[test]
fn run_usage_updates_leave_the_placeholder_frame_unchanged() {
    let mut home = Home::new();
    let id = home.id();
    let placeholder_frame = home.rendered();
    home.commit(&id, first_usage());
    home.commit(&id, cumulative_usage());
    home.assert_cumulative_accounting();
    assert_eq!(home.rendered(), placeholder_frame);
    assert_eq!(
        home.title().as_deref(),
        Some(crate::presentation::REASONING_PLACEHOLDER_TITLE)
    );

    home.bus(
        &id,
        json!({
            "type":"token_usage", "prompt_tokens":100, "turns":1, "last_prompt_tokens":100, "last_cached_input_tokens":80
        }),
    );
    home.assert_cumulative_accounting();
    assert_eq!(home.rendered(), placeholder_frame);
}

#[test]
fn absent_snapshot_preserves_accounting() {
    let mut home = Home::new();
    let id = home.id();
    home.commit(&id, cumulative_usage());
    assert_eq!(
        store_queries::reconcile_store_snapshot(&mut home.app, 1, 1, &[]),
        std::slice::from_ref(&id)
    );
    assert!(!home.app.active_runs.contains_key(&id));
    assert!(store_queries::reconcile_store_snapshot(&mut home.app, 2, 2, &[]).is_empty());
    home.snapshot(first_usage(), 3);
    home.assert_cumulative_accounting();
    home.app.set_chat_run_id("replacement".into());
    assert!(home.app.retained_chat_usage.is_none());
}

#[test]
fn conversation_switch_and_replacement_identity_isolate_late_old_usage() {
    let mut home = Home::new();
    let old_id = home.id();
    home.commit(&old_id, cumulative_usage());
    home.assert_cumulative_accounting();
    let original = home.app.session_chat_target();
    screen_app::select_conversation(&mut home.live, &mut home.app, Target::from_run("other"));
    screen_app::select_conversation(&mut home.live, &mut home.app, original);
    apply_session_chat_identity(
        &mut home.app,
        &mut home.live,
        &json!({"type":"session_chat_run_identity","turn":"outer","id":"replacement"}),
    );
    assert_eq!(home.id(), "replacement");
    home.commit("replacement", first_usage());
    home.commit(&old_id, usage(3, 9000, 9000, 99, 99));
    let old = &home.app.active_runs[&old_id];
    assert_eq!(old.usage_revision, Some(3));
    assert_eq!(old.prompt_tokens, Some(9000));
    let replacement = &home.app.active_runs["replacement"];
    assert_eq!(replacement.usage_revision, Some(1));
    assert_eq!(replacement.prompt_tokens, Some(100));
    assert_eq!(replacement.cached_input_tokens, Some(80));
    assert_eq!(replacement.completion_tokens, Some(12));
    assert_eq!(replacement.reasoning_tokens, Some(2));
}
