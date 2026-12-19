//! Home's live accounting projection uses the same run totals as Watch.
use super::{
    app::{App, ConversationStatus, Target},
    bus_events,
    screen::LiveArea,
    screen_app,
    session_chat_events::{apply_session_chat_event, apply_session_chat_identity},
    store_queries,
    watch_seed::WatchSeeds,
    SessionChatInterrupt,
};
use gremlins::{
    definition::StaticDefinition,
    events::EventKind,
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
        let mut app = App::new();
        app.conversations.begin_session_chat_turn("outer".into());
        let target = app.session_chat_target();
        app.set_conversation_status(target, ConversationStatus::Running);
        app.active_request = true;
        let mut live = LiveArea::with_backend(TestBackend::new(120, 24), 120, 24);
        screen_app::sync_app_state(&mut live, &app);
        live.submit_prompt("open outer turn".into());
        live.with_target_transcript(&app.session_chat_target(), |_, reasoning| {
            reasoning.set_title("Working");
        });
        Self {
            app,
            live,
            seeds: WatchSeeds::default(),
            seq: 0,
        }
    }

    fn event(&mut self, event: Value) {
        let turn = self
            .app
            .conversations
            .session_chat_turn()
            .unwrap()
            .to_owned();
        apply_session_chat_event(
            &mut self.app,
            &mut self.live,
            &mut SessionChatInterrupt::default(),
            serde_json::from_value(event).unwrap(),
            Some(turn),
            None,
            None,
        )
        .unwrap();
    }

    fn begin(&mut self, turn: &str, prompt: &str) {
        self.app.conversations.begin_session_chat_turn(turn.into());
        let target = self.app.session_chat_target();
        self.app
            .set_conversation_status(target, ConversationStatus::Running);
        self.app.active_request = true;
        self.live.submit_prompt(prompt.into());
        self.live
            .with_target_transcript(&self.app.session_chat_target(), |_, reasoning| {
                reasoning.set_title(crate::presentation::REASONING_PLACEHOLDER_TITLE);
            });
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

    fn assert_cumulative(&mut self) {
        let text = self.rendered();
        assert!(
            text.contains("↑740 · ↓36 · ∴5 · Cached input % 26% · Σ↑1.0k"),
            "{text}"
        );
        self.assert_cumulative_accounting();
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
fn plain_and_stats_titles_preserve_only_the_turn_prefix() {
    let run = super::render_context::ActiveRun::default();
    for title in [
        "Working",
        "Working · turn 1",
        "Working · turn 1 · ↑20 · ↓12 · ∴2 · Cached input % 80% · Σ↑100",
    ] {
        let projected = run.home_usage_title(Some(title));
        let prefix = title.split_once(" · ↑").map_or(title, |(prefix, _)| prefix);
        if title.contains(" · ↑") {
            assert_eq!(projected, title);
        } else {
            assert_eq!(
                projected,
                format!("{prefix} · ↑- · ↓- · ∴- · Cached input % - · Σ↑-")
            );
        }
    }
    assert!(!run.home_usage_title(Some("")).starts_with(" ·"));
}

#[test]
fn committed_usage_renders_while_outer_turn_is_open_without_mutating_its_title() {
    let mut home = Home::new();
    let id = home.id();
    home.commit(&id, first_usage());
    let text = home.rendered();
    assert!(
        text.contains("Working · ↑20 · ↓12 · ∴2 · Cached input % 80% · Σ↑100"),
        "{text}"
    );
    home.commit(&id, cumulative_usage());
    home.assert_cumulative();
    assert!(home.app.active_request);
    assert!(home
        .live
        .target_has_current_turn(&home.app.session_chat_target()));
    assert_eq!(home.title().as_deref(), Some("Working"));
    home.assert_cumulative();
    assert_eq!(home.title().as_deref(), Some("Working"));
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
fn live_token_usage_and_outer_turn_complete_cannot_regress_committed_totals() {
    let mut home = Home::new();
    let id = home.id();
    home.commit(&id, cumulative_usage());
    home.bus(
        &id,
        json!({
            "type":"token_usage", "prompt_tokens":100, "turns":1,
            "cost_usd":null, "last_prompt_tokens":100, "last_cached_input_tokens":80
        }),
    );
    home.assert_cumulative();
    let event: EventKind = serde_json::from_value(json!({
        "type":"turn_complete", "turn":1, "text":"outer response", "tool_calls":[],
        "stats":{"turn":1,"prompt_tokens":100,"cached_input_tokens":80,"completion_tokens":12,"reasoning_tokens":2},
        "totals":{"turns":1,"prompt_tokens":100,"cached_input_tokens":80,"completion_tokens":12,"reasoning_tokens":2}
    })).unwrap();
    apply_session_chat_event(
        &mut home.app,
        &mut home.live,
        &mut SessionChatInterrupt::default(),
        event,
        Some("outer".into()),
        None,
        None,
    )
    .unwrap();
    let title = home.title();
    home.assert_cumulative();
    assert_eq!(home.title(), title);
    assert!(home.rendered().contains("outer response"));
    assert!(home.app.active_request);
    let done: EventKind = serde_json::from_value(json!({
        "type":"done", "text":"outer response", "summary":"finished"
    }))
    .unwrap();
    apply_session_chat_event(
        &mut home.app,
        &mut home.live,
        &mut SessionChatInterrupt::default(),
        done,
        Some("outer".into()),
        None,
        None,
    )
    .unwrap();
    home.assert_cumulative();
    assert!(home.rendered().contains("clawnked"));
}

#[test]
fn absent_snapshot_preserves_the_current_chat_balance() {
    let mut home = Home::new();
    let id = home.id();
    home.commit(&id, cumulative_usage());
    assert_eq!(
        store_queries::reconcile_store_snapshot(&mut home.app, 1, 1, &[]),
        std::slice::from_ref(&id)
    );
    assert!(!home.app.active_runs.contains_key(&id));
    assert!(store_queries::reconcile_store_snapshot(&mut home.app, 2, 2, &[]).is_empty());
    let text = home.rendered();
    assert!(
        text.contains("↑740 · ↓36 · ∴5 · Cached input % 26% · Σ↑1.0k"),
        "{text}"
    );
    home.snapshot(first_usage(), 3);
    home.assert_cumulative();
    home.app.set_chat_run_id("replacement".into());
    assert!(home.app.retained_chat_usage.is_none());
}

#[test]
fn conversation_switch_and_replacement_identity_isolate_late_old_usage() {
    let mut home = Home::new();
    let old_id = home.id();
    home.commit(&old_id, cumulative_usage());
    home.assert_cumulative();
    let original = home.app.session_chat_target();
    screen_app::select_conversation(&mut home.live, &mut home.app, Target::from_run("other"));
    let text = home.rendered();
    assert!(!text.contains("Cached input % 26%"), "{text}");
    screen_app::select_conversation(&mut home.live, &mut home.app, original);
    home.assert_cumulative();
    apply_session_chat_identity(
        &mut home.app,
        &mut home.live,
        &json!({"type":"session_chat_run_identity","turn":"outer","id":"replacement"}),
    );
    assert_eq!(home.id(), "replacement");
    let unknown = home.rendered();
    assert!(
        unknown.contains("↑- · ↓- · ∴- · Cached input % - · Σ↑-"),
        "{unknown}"
    );
    home.commit("replacement", first_usage());
    home.bus(
        &old_id,
        json!({"type":"usage_committed","revision":3,"usage":usage(3, 9000, 9000, 99, 99)}),
    );
    let text = home.rendered();
    assert!(
        text.contains("↑20 · ↓12 · ∴2 · Cached input % 80% · Σ↑100"),
        "{text}"
    );
    assert!(!text.contains("Σ↑9.0k"), "{text}");
    assert_eq!(home.app.active_runs[&old_id].prompt_tokens, Some(9000));
    assert_eq!(home.app.active_runs["replacement"].prompt_tokens, Some(100));
}

#[test]
fn lifecycle_header_enriches_in_place_and_only_done_commits_success() {
    let mut home = Home::idle();
    home.begin("first", "first question");
    let initial = home.rendered();
    assert!(initial.contains("first question"), "{initial}");
    assert_eq!(initial.matches("clanking").count(), 1, "{initial}");
    assert!(!initial.contains("clanking ·"), "{initial}");

    home.event(json!({
        "type":"turn_complete", "turn":3, "text":"checking",
        "tool_calls":["Bash(echo checked)"],
        "stats":{"turn":3,"prompt_tokens":30,"cached_input_tokens":10,"completion_tokens":4,"reasoning_tokens":1},
        "totals":{"turns":3,"prompt_tokens":100,"cached_input_tokens":80,"completion_tokens":12,"reasoning_tokens":2}
    }));
    let intermediate = home.rendered();
    assert_eq!(
        intermediate.matches("clanking").count(),
        1,
        "{intermediate}"
    );
    assert!(
        intermediate.contains("clanking · turn 3 · ↑20 · ↓12 · ∴2 · Cached input % 80% · Σ↑100"),
        "{intermediate}"
    );
    assert!(!intermediate.contains("clawnked"), "{intermediate}");
    assert!(home.app.active_request);

    let id = home.id();
    home.commit(&id, cumulative_usage());
    let original_title = home.title();
    let suffix = "↑740 · ↓36 · ∴5 · Cached input % 26% · Σ↑1.0k";
    for _ in 0..2 {
        let refreshed = home.rendered();
        assert!(
            refreshed.contains(&format!("clanking · turn 3 · {suffix}")),
            "{refreshed}"
        );
        assert_eq!(refreshed.matches("Σ↑1.0k").count(), 1, "{refreshed}");
        assert_eq!(home.title(), original_title);
        home.assert_cumulative_accounting();
    }
    home.event(json!({"type":"done","text":"first answer","summary":"finished"}));
    for _ in 0..2 {
        let finished = home.rendered();
        assert_eq!(finished.matches("clawnked").count(), 1, "{finished}");
        assert!(!finished.contains("clanking"), "{finished}");
        assert!(
            finished.contains(&format!("clawnked · turn 3 · {suffix}")),
            "{finished}"
        );
        assert_eq!(finished.matches("Σ↑1.0k").count(), 1, "{finished}");
        assert!(finished.contains("first answer"), "{finished}");
        home.assert_cumulative();
        assert_eq!(home.title(), None);
    }

    home.begin("second", "second question");
    home.commit(&id, usage(3, 2000, 500, 60, 8));
    let second = home.rendered();
    assert!(
        second.contains(&format!("clawnked · turn 3 · {suffix}")),
        "{second}"
    );
    assert_eq!(second.matches("clanking").count(), 1, "{second}");
    assert_eq!(second.matches("clawnked").count(), 1, "{second}");
    assert!(!second.contains("clanking ·"), "{second}");
    home.event(json!({"type":"done","text":"second answer","summary":"finished"}));
    for _ in 0..2 {
        let finished = home.rendered();
        assert_eq!(finished.matches("clawnked").count(), 2, "{finished}");
        assert!(!finished.contains("clanking"), "{finished}");
        assert!(finished.contains("second answer"), "{finished}");
        assert!(
            finished.contains(&format!("clawnked · turn 3 · {suffix}")),
            "{finished}"
        );
        assert_eq!(home.title(), None);
    }
}

#[test]
fn partial_run_usage_preserves_turn_suffix_in_live_and_done_headers() {
    for (partial, suffix) in [
        (
            RunUsage {
                revision: 1,
                prompt_tokens: Some(1000),
                ..Default::default()
            },
            "↑- · ↓12 · ∴2 · Cached input % 80% · Σ↑1.0k",
        ),
        (
            RunUsage {
                revision: 1,
                cached_input_tokens: Some(260),
                ..Default::default()
            },
            "↑- · ↓12 · ∴2 · Cached input % 80% · Σ↑-",
        ),
        (
            RunUsage {
                revision: 1,
                prompt_tokens: Some(1000),
                cached_input_tokens: Some(260),
                ..Default::default()
            },
            "↑740 · ↓12 · ∴2 · Cached input % 26% · Σ↑1.0k",
        ),
        (
            RunUsage {
                revision: 1,
                completion_tokens: Some(0),
                reasoning_tokens: Some(0),
                ..Default::default()
            },
            "↑20 · ↓0 · ∴0 · Cached input % 80% · Σ↑100",
        ),
        (
            RunUsage {
                revision: 1,
                prompt_tokens: Some(100),
                cached_input_tokens: Some(100),
                ..Default::default()
            },
            "↑0 · ↓12 · ∴2 · Cached input % 100% · Σ↑100",
        ),
        (
            RunUsage {
                revision: 1,
                prompt_tokens: Some(0),
                cached_input_tokens: Some(0),
                ..Default::default()
            },
            "↑0 · ↓12 · ∴2 · Cached input % - · Σ↑0",
        ),
    ] {
        let mut home = Home::idle();
        home.begin("partial", "partial accounting question");
        home.event(json!({
            "type":"turn_complete", "turn":3, "text":"checking",
            "tool_calls":["Bash(echo checked)"],
            "stats":{"turn":3,"prompt_tokens":30,"cached_input_tokens":10,"completion_tokens":12,"reasoning_tokens":2},
            "totals":{"turns":3,"prompt_tokens":100,"cached_input_tokens":80}
        }));
        let id = home.id();
        home.commit(&id, partial);
        let original_title = home.title();
        for _ in 0..2 {
            let live = home.rendered();
            assert!(
                live.contains(&format!("clanking · turn 3 · {suffix}")),
                "{live}"
            );
            assert_eq!(home.title(), original_title);
            assert!(home.app.active_request);
        }
        home.event(json!({"type":"done","text":"partial accounting answer","summary":"finished"}));
        for _ in 0..2 {
            let done = home.rendered();
            assert!(
                done.contains(&format!("clawnked · turn 3 · {suffix}")),
                "{done}"
            );
            assert_eq!(done.matches("clawnked").count(), 1, "{done}");
            assert!(!done.contains("clanking"), "{done}");
            assert!(done.contains("partial accounting answer"), "{done}");
            assert_eq!(home.title(), None);
            assert!(!home
                .live
                .target_has_current_turn(&home.app.session_chat_target()));
        }
    }
}

#[test]
fn interrupted_and_failed_submissions_clear_live_header_without_success() {
    for event in [
        json!({"type":"ended","reason":"interrupted"}),
        json!({"type":"error","message":"submission failed"}),
    ] {
        let mut home = Home::idle();
        home.begin("interrupted", "unfinished question");
        assert!(home.rendered().contains("clanking"));
        let expected = if event["type"] == "ended" {
            "chat ended: interrupted"
        } else {
            "chat error: submission failed"
        };
        home.event(event);
        let finished = home.rendered();
        assert!(finished.contains(expected), "{finished}");
        assert!(!finished.contains("clawnked"), "{finished}");
        assert_eq!(home.title(), None);
        assert!(!home.app.active_request);
    }
}
