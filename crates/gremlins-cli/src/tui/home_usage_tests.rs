//! Home run accounting is independent of the reasoning band's TurnComplete totals.
use super::{app::App, screen::LiveArea, screen_app, store_queries};
use gremlins::{
    definition::StaticDefinition,
    executor::gremlin::{Gremlin, GremlinConfig, RunListing, RunUsage},
};
use ratatui::backend::TestBackend;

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

fn cumulative_usage() -> RunUsage {
    usage(2, 1000, 260, 36, 5)
}

fn listing(id: &str, usage: RunUsage) -> RunListing {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("home.json");
    std::fs::write(&path, r#"{"default_model": "openai/true", "stages": []}"#).unwrap();
    let definition = StaticDefinition::from_expanded_bytes(&std::fs::read(&path).unwrap()).unwrap();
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
}

impl Home {
    fn idle() -> Self {
        let app = App::new("test-project".to_owned());
        let mut live = LiveArea::with_backend(TestBackend::new(120, 24), 120, 24);
        screen_app::sync_app_state(&mut live, &app);
        Self { app, live }
    }

    fn id(&self) -> String {
        self.app.chat_run_id.clone().unwrap()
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
        assert!(!home.live.has_active_reasoning());
        assert!(!home
            .live
            .target_has_current_turn(&home.app.session_chat_target()));
    }
}
