    use super::*;
    use crate::tui::app::{ActiveRun, App, Screen};
    use crate::tui::screen_app::{
        compose, render_context, select_conversation, show_receipt, sync_app_state,
    };
    use crate::tui::theme::DEFAULT_THEME;
    use ratatui::{backend::TestBackend, buffer::Buffer, style::Style, text::Line as TuiLine};

    #[test]
    fn command_tooltip_frames_restore_chat_and_never_enter_scrollback() {
        use crate::tui::render_context::TooltipRow;

        let app = App::new();
        let mut ctx = render_context(&app, "0");
        let rows: Vec<_> = (0..9)
            .map(|index| TooltipRow {
                invocation: format!("/tooltip-{index}"),
                summary: format!("overlay-only-{index}"),
                applies: index != 2,
                highlighted: index == 8,
            })
            .collect();
        let mut live = LiveArea::with_backend(TestBackend::new(64, 16), 64, 16);
        live.bind_target(&app.selected_target);
        for index in 0..30 {
            live.push_transcript_line(format!("transcript row {index}"));
        }
        live.compose_context(&ctx).unwrap();
        let first = live.backend().buffer().clone();
        let scrollback = live.scrollback().to_vec();
        let terminal_scrollback = backend_scrollback(live.backend());
        assert!(!scrollback.is_empty());

        ctx.tooltip = Some(&rows);
        live.compose_context(&ctx).unwrap();
        let second = live.backend().buffer().clone();
        assert_ne!(second, first);
        let rendered = dump_buffer(&second);
        assert!(rendered.contains("» /tooltip-8"));
        assert!(rendered.contains("4 more"));
        assert_eq!(live.scrollback(), scrollback);
        assert_eq!(backend_scrollback(live.backend()), terminal_scrollback);

        ctx.tooltip = None;
        live.compose_context(&ctx).unwrap();
        assert_eq!(live.backend().buffer(), &first);
        assert_eq!(live.scrollback(), scrollback);
        assert_eq!(backend_scrollback(live.backend()), terminal_scrollback);

        ctx.tooltip = Some(&rows);
        for index in 30..60 {
            live.push_transcript_line(format!("transcript row {index}"));
        }
        live.compose_context(&ctx).unwrap();
        assert!(live.scrollback().len() > scrollback.len());
        for history in [
            live.scrollback().to_vec(),
            backend_scrollback(live.backend()),
        ] {
            assert!(history.iter().all(|line| !line.contains("tooltip-")
                && !line.contains("overlay-only-")
                && !line.contains("more")));
        }
    }

    #[test]
    fn watch_body_measurement_matches_painted_layout_without_mutation() {
        for (width, height, following) in [
            (160, 45, true),
            (41, 18, true),
            (13, 8, true),
            (3, 3, true),
            (2, 3, true),
            (1, 3, true),
            (80, 0, true),
            (320, 45, false),
            (320, 8, false),
            (41, 18, false),
        ] {
            for status in ["running", "done", "error"] {
                let mut app = App::new();
                app.on_run_started("long-run-identity".into(), "saved".into(), String::new());
                app.show_runs();
                app.watch_following = following.then(|| "long-run-identity".into());
                app.active_runs.get_mut("long-run-identity").unwrap().status = status.into();
                if status == "error" {
                    app.watch_follow_error = Some("a long disconnected message that wraps".into());
                }
                let mut live =
                    LiveArea::with_backend(TestBackend::new(width, height), width, height);
                live.show_runs();
                for _ in 0..100 {
                    live.push_watch_line("z".into());
                }
                let mut closed_rows = 0;
                for legend_open in [false, true] {
                    live.runs_view_mut().unwrap().legend_open = legend_open;
                    let before = live.curr.clone();
                    let measured = crate::tui::screen_app::watch_body_height(&live, &app);
                    assert_eq!(live.curr, before);
                    assert!(live.scrollback().is_empty());
                    compose(&mut live, &app, None).unwrap();
                    let buffer = live.backend().buffer();
                    let painted = (0..height)
                        .filter(|&y| (0..width).any(|x| buffer[(x, y)].symbol() == "z"))
                        .count();
                    assert_eq!(
                        measured, painted,
                        "{width}x{height} {status}, legend={legend_open}"
                    );
                    if !legend_open {
                        closed_rows = painted;
                    } else if (width, height, status) == (160, 45, "running") {
                        let rendered = dump_buffer(buffer);
                        assert!(rendered.contains("↑ uncached input (prompt minus cached)"));
                        assert!(painted < closed_rows);
                    }
                }
            }
        }
    }

    #[test]
    fn watch_body_measurement_is_zero_without_a_visible_stream() {
        let mut app = App::new();
        let live = LiveArea::with_backend(TestBackend::new(81, 24), 81, 24);
        app.watch_following = Some("run".into());
        assert_eq!(crate::tui::screen_app::watch_body_height(&live, &app), 0);
        app.show_runs();
        app.watch_following = None;
        assert_eq!(crate::tui::screen_app::watch_body_height(&live, &app), 0);
    }

    #[test]
    fn watch_seed_trims_formatted_rows_and_preserves_fragment_and_done_state() {
        let mut live = LiveArea::with_backend(TestBackend::new(80, 24), 80, 24);
        live.show_runs();
        let frame = |event: serde_json::Value| {
            serde_json::json!({"ts":1,"seq":1,"corr_id":"r:R:s:inspect", "event":event}).to_string()
        };
        let chunk = |text: &str| frame(serde_json::json!({"type":"stream_chunk", "text":text}));
        live.seed_watch_lines(
            vec![
                "old".into(),
                "   ".into(),
                chunk("first\nsecond\npar"),
                chunk("tial"),
            ],
            2,
        );
        let pane = &live.runs_view_mut().unwrap().stream_pane;
        assert_eq!(pane.log_lines().len(), 2);
        assert_eq!(pane.stream_lines[0].text, "second");
        assert_eq!(pane.stream_lines[1].text, "partial");
        assert!(pane.stream_tail_open);
        live.push_watch_line(chunk("-continued"));
        assert_eq!(
            live.runs_view_mut()
                .unwrap()
                .stream_pane
                .stream_lines
                .back()
                .unwrap()
                .text,
            "partial-continued"
        );
        live.push_watch_line(frame(serde_json::json!({"type":"done", "text":"first\nsecond\npartial-continued", "summary":""})));
        let pane = &live.runs_view_mut().unwrap().stream_pane;
        assert_eq!(pane.log_lines().len(), 3);
        assert_eq!(pane.stream_lines.back().unwrap().text, "── done");
        live.seed_watch_lines(vec![chunk("discarded")], 0);
        let pane = &live.runs_view_mut().unwrap().stream_pane;
        assert!(pane.log_lines().is_empty());
        assert_eq!(pane.streamed_agent_text, "discarded");
    }

    /// Helper: write a single text line at a given row.
    use crate::tui::app::Target;

    fn put_line(buf: &mut Buffer, y: u16, text: &str) {
        buf.set_string(0, y, text, Style::default());
    }

    /// Dump the backend's visible buffer as trimmed rows.
    fn dump_buffer(buf: &Buffer) -> String {
        let area = buf.area;
        let mut rows: Vec<String> = Vec::new();
        for y in 0..area.height {
            let row: String = (0..area.width)
                .map(|x| buf[(x, y)].symbol())
                .collect::<String>();
            rows.push(row.trim_end().to_string());
        }
        while rows.last().is_some_and(|r| r.is_empty()) {
            rows.pop();
        }
        rows.join("\n")
    }

    /// Returns the backend's internal scrollback buffer as trimmed
    /// strings, oldest first.
    fn backend_scrollback(backend: &TestBackend) -> Vec<String> {
        let sb = backend.scrollback();
        if sb.area.height == 0 {
            return Vec::new();
        }
        let w = sb.area.width as usize;
        (0..sb.area.height)
            .map(|y| {
                let row: String = (0..w).map(|x| sb[(x as u16, y)].symbol()).collect();
                trim_end_in_place(row)
            })
            .collect()
    }

    fn trim_end_in_place(mut s: String) -> String {
        let trimmed = s.trim_end();
        if trimmed.len() < s.len() {
            s.truncate(trimmed.len());
        }
        s
    }

    fn plain(s: &str) -> TuiLine<'static> {
        TuiLine::from(ratatui::text::Span::styled(
            s.to_string(),
            Style::default().fg(DEFAULT_THEME.text),
        ))
    }

    /// Create a LiveArea<TestBackend> with the given dimensions.
    fn chat_test_area(cols: u16, rows: u16) -> (LiveArea<TestBackend>, App) {
        let live = new_live(cols, rows);
        let mut app = App::new();
        app.project_name = "gremlins".to_string();
        (live, app)
    }

    fn prompted_chat_test_area() -> (LiveArea<TestBackend>, App) {
        let (mut live, app) = chat_test_area(80, 12);
        live.submit_prompt("hi".to_string());
        (live, app)
    }

    fn new_live(cols: u16, rows: u16) -> LiveArea<TestBackend> {
        LiveArea::with_backend(TestBackend::new(cols, rows), cols, rows)
    }

    fn bottom_row(live: &LiveArea<TestBackend>) -> String {
        let buf = live.backend().buffer();
        (0..buf.area.width)
            .map(|x| buf[(x, buf.area.height - 1)].symbol())
            .collect::<String>()
            .trim_end()
            .to_string()
    }

    #[test]
    fn watch_snapshot_table_jumps_retain_run_window() {
        let mut app = App::new();
        for id in ["0", "a", "b", "c", "d", "e", "f"] {
            app.active_runs.insert(id.into(), ActiveRun::new("running"));
        }
        let mut ctx = render_context(&app, "0");
        ctx.watch_ids = ["0", "a", "b", "c", "d", "e", "f"]
            .map(String::from)
            .to_vec();
        ctx.watch_selection = Some("d");
        // Leave four body rows for adjacent run identities.
        let area = Rect::new(0, 0, 240, 8);
        let mut buf = Buffer::empty(area);
        let mut view = RunsView::new();
        view.render_table(area, &mut buf, &ctx);
        let expected: Vec<_> = ["a", "b", "c", "d"]
            .map(|id| WatchRow::List(id.into()))
            .to_vec();
        assert_eq!(view.viewport.borrow().visible, expected);
        for (key, id) in [('H', "a"), ('M', "b"), ('L', "d")] {
            assert_eq!(view.jump_target(key), Some(WatchRow::List(id.into())));
            ctx.watch_selection = Some(id);
            view.render_table(area, &mut buf, &ctx);
            assert_eq!(view.viewport.borrow().visible, expected);
            assert!(view.viewport.borrow().pinned);
        }
        view.release_jump_window();
        assert!(!view.viewport.borrow().pinned);
        view.jump_target('H');
        view.render_table(Rect::new(0, 0, 240, 6), &mut buf, &ctx);
        assert!(!view.viewport.borrow().pinned);
        assert_eq!(
            view.viewport.borrow().visible,
            vec![WatchRow::List("c".into()), WatchRow::List("d".into())]
        );
        assert_eq!(view.jump_target('H'), Some(WatchRow::List("c".into())));
        assert_eq!(view.jump_target('M'), Some(WatchRow::List("c".into())));
        assert_eq!(view.jump_target('L'), Some(WatchRow::List("d".into())));
        view.render_table(Rect::new(0, 0, 240, 0), &mut buf, &ctx);
        assert_eq!(view.jump_target('H'), None);
        ctx.watch_ids.clear();
        view.render_table(area, &mut buf, &ctx);
        assert_eq!(view.jump_target('L'), None);
    }

    #[test]
    fn watch_snapshot_clipping_run_rows_and_height_changes() {
        let mut app = App::new();
        app.active_runs
            .insert("listed".into(), ActiveRun::new("running"));
        for attempt in ["one", "two"] {
            app.live_executions.insert(
                attempt.into(),
                LiveExecution {
                    run_id: "orphan".into(),
                    stage: "stage".into(),
                    stage_type: "exec".into(),
                    stage_run_id: attempt.into(),
                },
            );
        }
        let mut view = RunsView::new();
        let area = Rect::new(0, 0, 240, 8);
        let mut buf = Buffer::empty(area);
        let mut ctx = render_context(&app, "0");
        ctx.watch_ids = vec!["listed".into(), "orphan".into()];
        ctx.watch_selection = Some("orphan");
        let expected = vec![
            WatchRow::List("listed".into()),
            WatchRow::List("orphan".into()),
        ];
        view.render_table(area, &mut buf, &ctx);
        assert_eq!(view.viewport.borrow().visible, expected);
        let text = dump_buffer(&buf);
        assert!(text.contains("2 running · 2 total"), "{text}");
        assert_eq!(text.matches("orphan").count(), 1, "{text}");
        assert_eq!(view.jump_target('L'), Some(WatchRow::List("orphan".into())));
        for width in [24, 240] {
            view.render_table(Rect::new(0, 0, width, 8), &mut buf, &ctx);
            assert_eq!(view.viewport.borrow().visible, expected);
            assert_eq!(view.jump_target('L'), Some(WatchRow::List("orphan".into())));
        }
        drop(ctx);
        app.live_executions.insert(
            "third-turn".into(),
            LiveExecution {
                run_id: "third".into(),
                stage: "stage".into(),
                stage_type: "exec".into(),
                stage_run_id: "third-turn".into(),
            },
        );
        let mut ctx = render_context(&app, "0");
        ctx.watch_ids = vec!["listed".into(), "orphan".into(), "third".into()];
        ctx.watch_selection = Some("orphan");
        view.render_table(area, &mut buf, &ctx);
        let text = dump_buffer(&buf);
        assert!(text.contains("third"), "{text}");
        assert!(text.contains("3 running · 3 total"), "{text}");
        assert_eq!(view.jump_target('H'), Some(WatchRow::List("listed".into())));
        assert_eq!(view.jump_target('L'), Some(WatchRow::List("third".into())));
        view.render_table(Rect::new(0, 0, 240, 1), &mut buf, &ctx);
        assert_eq!(view.jump_target('H'), None);
        drop(ctx);
        app.active_runs
            .insert("orphan".into(), ActiveRun::new("running"));
        let mut ctx = render_context(&app, "0");
        ctx.watch_ids = vec!["listed".into(), "orphan".into()];
        ctx.watch_selection = Some("orphan");
        view.render_table(area, &mut buf, &ctx);
        assert_eq!(view.viewport.borrow().visible, expected);
        assert_eq!(view.jump_target('L'), Some(WatchRow::List("orphan".into())));
    }

    #[test]
    fn watch_snapshot_tree_jumps_pin_both_pane_widths() {
        use crate::tui::stage_tree::RowKey;
        let app = App::new();
        // Width one exercises the tree-only fallback; wide Watch splits tree/log.
        for width in [1, 480] {
            let mut tree = scrolling_tree();
            let area = Rect::new(0, 0, width, 6);
            tree.cursor = RowKey::Stage("stage7".into());
            let mut buf = Buffer::empty(area);
            let mut view = RunsView::new();
            let paint = |view: &mut RunsView,
                         tree: &crate::tui::stage_tree::StageTree,
                         area,
                         buf: &mut Buffer| {
                let mut ctx = render_context(&app, "0");
                ctx.watch_tree = Some(tree);
                ctx.watch_following = Some("root");
                view.render(area, buf, &ctx);
            };
            paint(&mut view, &tree, area, &mut buf);
            let expected = view.viewport.borrow().visible.clone();
            assert_eq!(expected.len(), 5);
            assert_eq!(
                expected,
                (3..=7)
                    .map(|index| WatchRow::Tree {
                        run_id: "root".into(),
                        key: RowKey::Stage(format!("stage{index}"))
                    })
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                view.viewport.borrow().area,
                Some(if width == 1 {
                    Rect::new(0, 0, 1, 6)
                } else {
                    Rect::new(0, 0, 238, 6)
                })
            );
            for (key, index) in [('H', 0), ('M', 2), ('L', 4)] {
                let target = view.jump_target(key).unwrap();
                assert_eq!(target, expected[index]);
                let WatchRow::Tree { run_id, key } = target else {
                    panic!("not tree")
                };
                assert_eq!(run_id, "root");
                tree.cursor = key;
                paint(&mut view, &tree, area, &mut buf);
                assert_eq!(view.viewport.borrow().visible, expected);
            }
            tree.cursor = RowKey::Stage("stage0".into());
            paint(&mut view, &tree, area, &mut buf);
            assert!(!view.viewport.borrow().pinned);
            view.jump_target('H');
            paint(&mut view, &tree, Rect::new(0, 0, area.width, 4), &mut buf);
            assert!(!view.viewport.borrow().pinned);
            paint(&mut view, &tree, Rect::new(0, 0, 0, 0), &mut buf);
            assert_eq!(view.jump_target('M'), None);
        }
    }

    #[test]
    fn following_composes_tree_instead_of_run_table() {
        let app = App::new();
        let tree = crate::tui::stage_tree::StageTree::new("root".into());
        let mut ctx = render_context(&app, "0");
        ctx.watch_following = Some("root");
        ctx.watch_tree = Some(&tree);
        let area = Rect::new(0, 0, 40, 8);
        let mut buf = Buffer::empty(area);
        RunsView::new().render(area, &mut buf, &ctx);
        let header = (0..20).map(|x| buf[(x, 0)].symbol()).collect::<String>();
        assert!(header.contains("Run / stage"), "{header}");
        let left = (0..20).map(|x| buf[(x, 1)].symbol()).collect::<String>();
        assert!(left.contains('◈'), "{left}");
        let text = dump_buffer(&buf);
        assert!(!text.contains("g r e m l i n s"));
        assert!(!text.contains("DEF"));
        for y in 0..area.height {
            assert_eq!(buf[(19, y)].symbol(), "│");
            assert_eq!(buf[(19, y)].fg, DEFAULT_THEME.code_border);
            assert_eq!(buf[(18, y)].symbol(), " ");
            assert_eq!(buf[(20, y)].symbol(), " ");
        }

        let narrow = Rect::new(0, 0, 5, 8);
        let mut buf = Buffer::empty(narrow);
        let mut view = RunsView::new();
        view.push_stream_line("X".into());
        view.render(narrow, &mut buf, &ctx);
        assert_eq!(buf[(1, 0)].symbol(), " ");
        assert_eq!(buf[(2, 0)].symbol(), "│");
        assert_eq!(buf[(2, 0)].fg, DEFAULT_THEME.code_border);
        assert_eq!(buf[(3, 0)].symbol(), " ");
        assert_eq!(buf[(4, 0)].symbol(), "X");
        let tree_only = Rect::new(0, 0, 4, 8);
        let mut actual = Buffer::empty(tree_only);
        view.render(tree_only, &mut actual, &ctx);
        let mut expected = Buffer::empty(tree_only);
        crate::tui::stage_tree::view::render(tree_only, &mut expected, &ctx);
        assert_eq!(actual, expected);

        let area = Rect::new(0, 0, 120, 24);
        let mut buf = Buffer::empty(area);
        let mut view = RunsView::new();
        view.legend_open = true;
        let (content, legend) = view.split_legend_layout(area, &ctx);
        assert!(!legend.is_empty());
        let (_, divider, _) = watch_panes(content).unwrap();
        view.render(area, &mut buf, &ctx);
        for y in divider.y..divider.bottom() {
            assert_eq!(buf[(divider.x, y)].symbol(), "│");
            assert_eq!(buf[(divider.x, y)].fg, DEFAULT_THEME.code_border);
        }
        for y in content.bottom()..area.bottom() {
            assert_ne!(buf[(divider.x, y)].symbol(), "│");
        }
    }

    #[test]
    fn run_list_previews_output_at_its_natural_width() {
        let mut app = App::new();
        app.chat_run_id = None;
        app.on_run_started("run-A".into(), "saved".into(), String::new());
        app.show_runs();
        let ctx = render_context(&app, "0");
        let natural = 46;
        let mut view = RunsView::new();
        view.push_stream_line("preview output".into());
        for legend_open in [false, true] {
            view.legend_open = legend_open;
            let area = Rect::new(0, 0, natural * 2 + 3, 16);
            let mut buf = Buffer::empty(area);
            view.render(area, &mut buf, &ctx);
            let left = (0..area.height)
                .map(|y| {
                    (0..natural)
                        .map(|x| buf[(x, y)].symbol())
                        .collect::<String>()
                })
                .collect::<Vec<_>>();
            assert!(left[0].contains("g r e m l i n s"));
            assert!(left[3].contains("▶"));
            assert!(left[3].contains("run-A"));
            assert!(left[3].contains("saved"));
            assert_eq!(buf[(45, 3)].symbol(), "-");
            let legend_start = (0..area.height).find(|&y| {
                (0..area.width)
                    .map(|x| buf[(x, y)].symbol())
                    .collect::<String>()
                    .contains("whole run including pauses")
            });
            assert_eq!(legend_start.is_some(), legend_open);
            let divider_end = legend_start.unwrap_or(area.height);
            for y in 0..divider_end {
                assert_eq!(buf[(natural, y)].symbol(), " ");
                assert_eq!(buf[(natural + 1, y)].symbol(), "│");
                assert_eq!(buf[(natural + 1, y)].fg, DEFAULT_THEME.code_border);
                assert_eq!(buf[(natural + 2, y)].symbol(), " ");
            }
            let preview_text = (0..divider_end)
                .map(|y| {
                    (natural + 3..area.width)
                        .map(|x| buf[(x, y)].symbol())
                        .collect::<String>()
                })
                .collect::<Vec<_>>()
                .join("\n");
            assert!(preview_text.contains("preview output"));
            for y in divider_end..area.bottom() {
                assert_ne!(buf[(natural + 1, y)].symbol(), "│");
            }
            let narrow = Rect::new(0, 0, natural * 2 + 2, 16);
            let mut buf = Buffer::empty(narrow);
            view.render(narrow, &mut buf, &ctx);
            assert!(!dump_buffer(&buf).contains('│'));
            assert!(!dump_buffer(&buf).contains("preview output"));
            assert_eq!(buf[(93, 2)].symbol(), "═");
            assert_eq!(buf[(93, 2)].fg, DEFAULT_THEME.code_border);

            let mut unselected = render_context(&app, "0");
            unselected.watch_selection = None;
            let mut buf = Buffer::empty(area);
            view.render(area, &mut buf, &unselected);
            assert!(!dump_buffer(&buf).contains('│'));
            assert!(!dump_buffer(&buf).contains("preview output"));
            assert_eq!(buf[(94, 2)].symbol(), "─");
            assert_eq!(buf[(94, 2)].fg, DEFAULT_THEME.code_border);
        }
    }

    fn scrolling_tree() -> crate::tui::stage_tree::StageTree {
        use crate::tui::stage_tree::{RowKey, RowKind, StageKind, StageRow, StageTree, Status};
        let mut tree = StageTree::new("root".into());
        for index in 0..10 {
            let name = format!("stage{index}");
            tree.rows.push(StageRow {
                key: RowKey::Stage(name.clone()),
                connectors: vec![],
                path: name.clone(),
                name,
                kind: RowKind::Stage(StageKind::Exec),
                depth: 1,
                status: Status::Pending,
            });
        }
        tree.cursor = RowKey::Stage("stage9".into());
        tree
    }

    fn paint_tree_layout(split: bool, area: Rect, buf: &mut Buffer, ctx: &RenderContext) {
        let mut view = RunsView::new();
        if split {
            view.render(area, buf, ctx);
        } else {
            view.render_stage_tree(area, buf, ctx);
        }
    }

    #[test]
    fn tree_layouts_pin_headers_and_keep_last_selection_visible_at_small_heights() {
        let app = App::new();
        let tree = scrolling_tree();
        let mut ctx = render_context(&app, "0");
        ctx.watch_tree = Some(&tree);
        ctx.watch_following = Some("root");
        for split in [false, true] {
            for height in [4, 2, 1, 0] {
                let pane_width = 240;
                let area = Rect::new(3, 2, pane_width * if split { 2 } else { 1 }, height);
                let mut buf = Buffer::empty(Rect::new(0, 0, 490, 8));
                put_line(&mut buf, 7, "untouched");
                let before = buf.clone();
                paint_tree_layout(split, area, &mut buf, &ctx);
                if height == 0 {
                    assert_eq!(buf, before);
                    continue;
                }
                let tree_area = if split {
                    watch_panes(area).unwrap().0
                } else {
                    area
                };
                let row = |y| {
                    (tree_area.x..tree_area.right())
                        .map(|x| buf[(x, y)].symbol())
                        .collect::<String>()
                };
                if height > 1 {
                    let header = row(area.y);
                    assert_eq!(
                        header.split_whitespace().collect::<Vec<_>>().join(" "),
                        "Run / stage ◷ ↑ ↓ ∴ % Σ↑ ↻"
                    );
                    assert!(!row(area.y + 1).contains("root"));
                } else {
                    assert!(!row(area.y).contains("Run / stage"));
                }
                let last = area.y + height - 1;
                assert!(row(last).contains("stage9"), "{}", row(last));
                assert!(buf[(area.x, last)]
                    .modifier
                    .contains(ratatui::style::Modifier::REVERSED));
                assert_eq!(buf[(0, 7)], before[(0, 7)]);
            }
        }
    }

    #[test]
    fn tree_usage_metrics_align_under_headers_in_full_and_split_layouts() {
        use crate::tui::stage_tree::{RowKey, Status};
        use gremlins::executor::gremlin::RunUsage;
        use unicode_width::UnicodeWidthStr;

        let mut app = App::new();
        let mut run = ActiveRun::new("running");
        run.stage = "stage9".into();
        app.active_runs.insert("root".into(), run);
        let mut tree = scrolling_tree();
        tree.rows.last_mut().unwrap().status = Status::Running;
        // Keep the running root visible: its former Activity text was "stage9".
        tree.rows
            .retain(|row| row.key == RowKey::Root || row.key == RowKey::Stage("stage9".into()));
        tree.apply_usage(
            1,
            [
                (
                    RowKey::Root,
                    RunUsage {
                        prompt_tokens: Some(2468),
                        completion_tokens: Some(135),
                        cached_input_tokens: Some(617),
                        reasoning_tokens: Some(92),
                        turns: Some(8),
                        ..RunUsage::default()
                    },
                ),
                (
                    RowKey::Stage("stage9".into()),
                    RunUsage {
                        prompt_tokens: Some(1234),
                        completion_tokens: Some(56),
                        cached_input_tokens: Some(617),
                        reasoning_tokens: Some(89),
                        turns: Some(7),
                        ..RunUsage::default()
                    },
                ),
            ],
        );
        let mut ctx = render_context(&app, "0");
        ctx.watch_tree = Some(&tree);
        ctx.watch_following = Some("root");
        for split in [false, true] {
            let area = Rect::new(3, 2, if split { 480 } else { 240 }, 3);
            let pane = if split {
                watch_panes(area).unwrap().0
            } else {
                area
            };
            let mut buf = Buffer::empty(Rect::new(0, 0, 490, 8));
            paint_tree_layout(split, area, &mut buf, &ctx);
            let row = |y| {
                (pane.x..pane.right())
                    .map(|x| buf[(x, y)].symbol())
                    .collect::<String>()
            };
            let header = row(pane.y);
            assert_eq!(
                header.split_whitespace().collect::<Vec<_>>().join(" "),
                "Run / stage ◷ ↑ ↓ ∴ % Σ↑ ↻"
            );
            let selected = row(pane.bottom() - 1);
            for (label, value) in [
                ("↑", "617"),
                ("↓", "56"),
                ("∴", "89"),
                ("%", "50%"),
                ("Σ↑", "1.23k"),
                ("↻", "7"),
            ] {
                let end =
                    UnicodeWidthStr::width(&header[..header.find(label).unwrap() + label.len()]);
                let cells = selected.chars().collect::<Vec<_>>();
                assert_eq!(
                    cells[end - value.len()..end].iter().collect::<String>(),
                    value,
                    "split={split}, label={label}: {selected}"
                );
                assert_eq!(cells[end - value.len() - 1], ' ');
            }
            assert!(selected.contains('▶'), "{selected}");
            let root = row(pane.y + 1);
            assert!(root.contains("root"), "{root}");
            assert!(!root.contains("stage9"), "split={split}: {root}");
            for (label, value) in [
                ("↑", "1.85k"),
                ("↓", "135"),
                ("∴", "92"),
                ("%", "25%"),
                ("Σ↑", "2.47k"),
                ("↻", "8"),
            ] {
                let end =
                    UnicodeWidthStr::width(&header[..header.find(label).unwrap() + label.len()]);
                let cells = root.chars().collect::<Vec<_>>();
                assert_eq!(
                    cells[end - value.len()..end].iter().collect::<String>(),
                    value,
                    "split={split}, label={label}: {root}"
                );
            }
        }
    }

    #[test]
    fn tree_usage_labels_follow_pane_width_not_terminal_width() {
        let app = App::new();
        let tree = scrolling_tree();
        let mut ctx = render_context(&app, "0");
        ctx.watch_tree = Some(&tree);
        ctx.watch_following = Some("root");
        for (width, expected) in [(60, "Run / stage ◷ ↑ ↓ ∴ % Σ↑ ↻"), (26, "Run / stage")]
        {
            let area = Rect::new(5, 2, width, 4);
            let pane = watch_panes(area).unwrap().0;
            for split in [false, true] {
                let mut buf = Buffer::empty(Rect::new(0, 0, 240, 8));
                paint_tree_layout(split, if split { area } else { pane }, &mut buf, &ctx);
                let row = |y| {
                    (pane.x..pane.right())
                        .map(|x| buf[(x, y)].symbol())
                        .collect::<String>()
                };
                let header = row(pane.y);
                assert_eq!(
                    header.split_whitespace().collect::<Vec<_>>().join(" "),
                    expected,
                    "split={split}, pane width={}",
                    pane.width
                );
                let selected = row(pane.bottom() - 1);
                if pane.width >= 12 {
                    assert!(selected.contains("stage9"), "{selected}");
                } else {
                    assert!(selected.contains("sta"), "{selected}");
                }
            }
        }
    }

    #[test]
    fn render_context_running_flag_tracks_daemon_run_status() {
        let mut app = App::new();
        assert!(!render_context(&app, "0").has_running_runs);

        app.active_runs.insert("run".into(), ActiveRun::new("done"));
        assert!(!render_context(&app, "1").has_running_runs);

        app.active_runs.get_mut("run").unwrap().status = "running".into();
        assert!(render_context(&app, "1").has_running_runs);

        app.active_runs.get_mut("run").unwrap().status = "stopped".into();
        assert!(!render_context(&app, "1").has_running_runs);
    }

    fn composed_text(live: &mut LiveArea<TestBackend>, app: &App) -> String {
        compose(live, app, None).unwrap();
        dump_buffer(live.backend().buffer())
    }

    #[test]
    fn selected_identity_survives_missing_metadata_and_follow_failure() {
        use crate::tui::app::Target;
        let mut app = App::new();
        app.migrate_chat_run_id("reserved-chat".into());
        let mut live = new_live(160, 20);
        compose(&mut live, &app, None).unwrap();
        assert!(bottom_row(&live).starts_with("Gremlin: chat · reserved-chat"));
        for id in ["headless-a", "headless-b"] {
            let mut run = ActiveRun::new("running");
            run.definition = "same-definition".into();
            app.active_runs.insert(id.into(), run);
            select_conversation(&mut live, &mut app, Target::from_run(id));
            compose(&mut live, &app, None).unwrap();
            assert!(bottom_row(&live).starts_with(&format!("Gremlin: same-definition · {id}")));
        }
        for id in ["invocation-a", "invocation-b"] {
            select_conversation(
                &mut live,
                &mut app,
                Target::invocation("reserved-chat", "agent", id),
            );
            compose(&mut live, &app, None).unwrap();
            assert!(bottom_row(&live)
                .starts_with(&format!("Gremlin: chat · reserved-chat / agent · {id}")));
        }
        select_conversation(
            &mut live,
            &mut app,
            Target::invocation("headless-b", String::new(), "exact-b"),
        );
        app.active_runs.clear();
        app.watch_follow_error = Some("failed follow".into());
        compose(&mut live, &app, None).unwrap();
        assert!(bottom_row(&live).starts_with("Gremlin: headless-b / exact-b"));
    }

    #[test]
    fn watch_identity_tracks_selection_not_inline_preview_and_replacements() {
        use crate::tui::app::Target;
        let mut app = App::new();
        app.migrate_chat_run_id("chat-a".into());
        let mut live = new_live(120, 24);
        let mut run = ActiveRun::new("running");
        run.definition = "pipeline".into();
        app.active_runs.insert("run-b".into(), run);
        compose(&mut live, &app, None).unwrap();
        for commit in [false, true] {
            app.show_runs();
            live.show_runs();
            app.watch_selection = Some("run-b".into());
            app.watch_following = Some("run-b".into());
            app.watch_tree = Some(crate::tui::stage_tree::StageTree::new("run-b".into()));
            for _ in 0..100 {
                live.push_watch_line("B_ONLY_PREVIEW".into());
            }
            compose(&mut live, &app, None).unwrap();
            assert!(bottom_row(&live).starts_with("Gremlin: chat · chat-a"));
            assert!(dump_buffer(live.backend().buffer()).contains("B_ONLY_PREVIEW"));
            assert!(!bottom_row(&live).contains("B_ONLY_PREVIEW"));
            assert!(backend_scrollback(live.backend()).is_empty());
            if commit {
                let target = app.watch_target().unwrap();
                select_conversation(&mut live, &mut app, target);
            }
            app.exit_screen();
            live.exit_screen_view();
            compose(&mut live, &app, None).unwrap();
            let expected = if commit {
                "Gremlin: pipeline · run-b"
            } else {
                "Gremlin: chat · chat-a"
            };
            assert!(bottom_row(&live).starts_with(expected));
            assert!(!dump_buffer(live.backend().buffer()).contains("B_ONLY_PREVIEW"));
        }
        app.show_runs();
        live.show_runs();
        compose(&mut live, &app, None).unwrap();
        assert!(bottom_row(&live).starts_with("Gremlin: pipeline · run-b"));
        app.migrate_chat_run_id("chat-new".into());
        compose(&mut live, &app, None).unwrap();
        assert!(bottom_row(&live).starts_with("Gremlin: pipeline · run-b"));
        select_conversation(&mut live, &mut app, Target::from_run("chat-new"));
        compose(&mut live, &app, None).unwrap();
        assert!(bottom_row(&live).starts_with("Gremlin: chat · chat-new"));
        app.migrate_chat_run_id("chat-newer".into());
        compose(&mut live, &app, None).unwrap();
        assert!(bottom_row(&live).starts_with("Gremlin: chat · chat-newer"));
        app.exit_screen();
        live.exit_screen_view();
        compose(&mut live, &app, None).unwrap();
        assert!(bottom_row(&live).starts_with("Gremlin: chat · chat-newer"));
        assert!(backend_scrollback(live.backend()).is_empty());
    }

    #[test]
    fn migrate_target_preserves_live_and_parked_conversation_state() {
        use crate::tui::app::{ConversationStatus, Target};

        for background in [false, true] {
            let mut app = App::new();
            let mut live = new_live(80, 24);
            let old = app.session_chat_target();
            let new = Target::from_run("identified");
            let other = Target::from_run("other");
            sync_app_state(&mut live, &app);
            live.submit_prompt("prompt".into());
            live.with_target_transcript(&old, |transcript, reasoning| {
                transcript.push_response("partial response");
                reasoning.start(chrono::Utc::now());
                reasoning.reasoning("live reasoning", chrono::Utc::now());
            });
            identity_draft(&mut app, "next draft", 4);
            app.active_request = true;
            app.chat_model = Some("model".into());
            app.set_conversation_status(old.clone(), ConversationStatus::Running);
            if background {
                select_conversation(&mut live, &mut app, other.clone());
                identity_draft(&mut app, "other draft", 2);
            }

            sync_app_state(&mut live, &app);
            live.migrate_target(&old, new.clone());
            app.migrate_chat_run_id("identified".into());
            assert!(!live.target_states.contains_key(&old));
            assert_eq!(app.conversation_status(&new), ConversationStatus::Running);
            if background {
                assert_eq!(app.selected_target, other);
                assert_eq!(app.input.text(), "other draft");
                assert_eq!(app.input_cursor, 2);
                assert!(!app.active_request);
                select_conversation(&mut live, &mut app, new.clone());
            }
            assert_eq!(app.selected_target, new);
            assert_eq!(live.active_target.as_ref(), Some(&new));
            assert_eq!(app.input.text(), "next draft");
            assert_eq!(app.input_cursor, 4);
            assert!(app.active_request);
            assert_eq!(app.chat_model.as_deref(), Some("model"));
            assert_eq!(live.response_text(), "partial response");
            assert!(live.target_has_current_turn(&new));
            assert!(live.scene.reasoning.active());
            assert!(!live.scene.reasoning.is_empty());
            live.migrate_target(&new, new.clone());
            assert_eq!(live.response_text(), "partial response");
        }
    }

    fn receipt_bus_output(live: &mut LiveArea<TestBackend>, target: &Target) {
        live.with_target_transcript(target, |transcript, _| {
            transcript.push_transcript_block(vec!["unique operator message".into()]);
            transcript.push_response("unique model response");
            transcript.finish_turn();
        });
    }

    fn show_operator_receipt(live: &mut LiveArea<TestBackend>, app: &App, target: &Target) {
        show_receipt(
            live,
            app,
            crate::tui::app::Receipt {
                target: target.clone(),
                text: "unique operator message [execution run/original]".into(),
                result: Ok(()),
            },
        );
    }

    #[test]
    fn visible_non_session_chat_receipt_confirms_delivery_without_repeating_the_body() {
        use crate::tui::app::Target;

        for target in [
            Target::from_run("run"),
            Target::invocation("run", "review", "original"),
        ] {
            for bus_first in [true, false] {
                let mut live = new_live(100, 24);
                let mut app = App::new();
                select_conversation(&mut live, &mut app, target.clone());
                identity_draft(&mut app, "visible draft", 4);
                if bus_first {
                    receipt_bus_output(&mut live, &target);
                }
                show_operator_receipt(&mut live, &app, &target);
                assert_eq!(app.input.text(), "visible draft");
                assert_eq!(app.input_cursor, 4);
                let rendered = composed_text(&mut live, &app);
                assert_eq!(
                    rendered.matches("correction delivered").count(),
                    1,
                    "{rendered}"
                );
                assert!(!rendered.contains("correction delivered:"), "{rendered}");
                assert!(!rendered.contains("[execution"), "{rendered}");
                if !bus_first {
                    assert!(!rendered.contains("unique operator message"), "{rendered}");
                    receipt_bus_output(&mut live, &target);
                }
                let rendered = composed_text(&mut live, &app);
                for text in [
                    "correction delivered",
                    "unique operator message",
                    "unique model response",
                ] {
                    assert_eq!(rendered.matches(text).count(), 1, "{rendered}");
                }
                let target = app.session_chat_target();
                select_conversation(&mut live, &mut app, target);
                compose(&mut live, &app, None).unwrap();
                assert!(!dump_buffer(live.backend().buffer()).contains("correction delivered"));
            }
        }
    }

    #[test]
    fn background_receipt_confirms_only_origin_without_repeating_bus_or_model_text() {
        use crate::tui::app::Target;

        for bus_first in [true, false] {
            let mut live = new_live(100, 24);
            let mut app = App::new();
            let origin = Target::invocation("run", "review", "original");
            let successor = Target::invocation("run", "review", "successor");
            select_conversation(&mut live, &mut app, origin.clone());
            app.replace_input("new originating draft");
            app.reset_cursor_to_end();
            select_conversation(&mut live, &mut app, successor.clone());
            app.replace_input("successor draft");
            app.reset_cursor_to_end();
            if bus_first {
                receipt_bus_output(&mut live, &origin);
            }
            show_operator_receipt(&mut live, &app, &origin);
            if !bus_first {
                receipt_bus_output(&mut live, &origin);
            }
            let visible = composed_text(&mut live, &app);
            assert!(!visible.contains("correction delivered"));
            assert!(!visible.contains("unique operator message"));
            assert_eq!(app.input.text(), "successor draft");

            let target = app.session_chat_target();
            select_conversation(&mut live, &mut app, target);
            compose(&mut live, &app, None).unwrap();
            assert!(!dump_buffer(live.backend().buffer()).contains("correction delivered"));
            select_conversation(&mut live, &mut app, origin);
            assert_eq!(app.input.text(), "new originating draft");
            let rendered = composed_text(&mut live, &app);
            for text in [
                "correction delivered",
                "unique operator message",
                "unique model response",
            ] {
                assert_eq!(rendered.matches(text).count(), 1, "{rendered}");
            }
            assert!(!rendered.contains("[execution"));
            select_conversation(&mut live, &mut app, successor);
            assert_eq!(app.input.text(), "successor draft");
        }
    }

    #[test]
    fn aggregate_retention_keeps_live_turns_and_exact_target_history() {
        use crate::tui::app::{LiveExecution, Target};

        let mut live = new_live(90, 20);
        let mut app = App::new();
        let selector = Target::from_run("run");
        let invocation = |index: usize| Target::invocation("run", "review", index.to_string());
        let execution = LiveExecution {
            run_id: "run".into(),
            stage: "review".into(),
            stage_type: "exec".into(),
            stage_run_id: "0".into(),
        };
        app.live_executions.insert(execution.key(), execution);
        sync_app_state(&mut live, &app);
        live.with_target_transcript(&invocation(2), |transcript, _| {
            transcript.submit_prompt("exact draft".into());
            transcript.push_response("exact transcript");
        });
        for index in 0..ENDED_INVOCATIONS_PER_SELECTOR + 5 {
            live.with_invocation_transcript(&selector, &invocation(index), |transcript, _| {
                if index == 1 {
                    transcript.submit_prompt("in progress".into());
                } else {
                    transcript.push_transcript_line(format!("ended {index}"));
                }
            });
        }
        // Prune background aggregates even while the watch screen is visible.
        app.show_runs();
        live.show_runs();
        compose(&mut live, &app, None).unwrap();
        let states = &live.invocation_states[&selector];
        assert_eq!(states.len(), ENDED_INVOCATIONS_PER_SELECTOR + 2);
        assert!(states.iter().any(|(target, _)| *target == invocation(0)));
        assert!(states.iter().any(|(target, _)| *target == invocation(1)));
        assert!(!states.iter().any(|(target, _)| *target == invocation(2)));
        assert_eq!(states[2].0, invocation(5));
        assert!(live.target_has_current_turn(&invocation(2)));
        live.with_target_transcript(&invocation(2), |transcript, _| {
            assert_eq!(transcript.response_accumulator(), "exact transcript");
        });

        app.live_executions.clear();
        live.with_invocation_transcript(&selector, &invocation(1), |transcript, _| {
            transcript.finish_turn();
        });
        compose(&mut live, &app, None).unwrap();
        let states = &live.invocation_states[&selector];
        assert_eq!(states.len(), ENDED_INVOCATIONS_PER_SELECTOR);
        assert_eq!(states[0].0, invocation(5));

        // An early invocation may finish last; retain its displayed completion
        // within the same ended-history budget.
        for index in ENDED_INVOCATIONS_PER_SELECTOR + 5..ENDED_INVOCATIONS_PER_SELECTOR + 10 {
            live.with_invocation_transcript(&selector, &invocation(index), |transcript, _| {
                transcript.push_transcript_line(format!("ended {index}"));
            });
        }
        live.with_invocation_transcript(&selector, &invocation(5), |_, reasoning| {
            reasoning.turn_complete(
                0,
                Some(gremlins::events::UsageStats {
                    prompt_tokens: Some(80),
                    cached_input_tokens: Some(0),
                    completion_tokens: Some(21),
                    ..Default::default()
                }),
                chrono::Utc::now(),
            );
            reasoning.complete(chrono::Utc::now());
        });
        compose(&mut live, &app, None).unwrap();
        let states = &live.invocation_states[&selector];
        assert_eq!(states.len(), ENDED_INVOCATIONS_PER_SELECTOR);
        assert_eq!(states[0].0, invocation(5));
        assert_eq!(states[1].0, invocation(11));
        assert!(states[0].1.reasoning.completed());
    }

    #[test]
    fn receipt_preserves_history_search_and_composer() {
        use crate::daemon_client::Execution;
        use crate::tui::app::ComposerAction;

        for success in [true, false] {
            let mut live = new_live(90, 20);
            let mut app = App::new();
            let session_chat = app.session_chat_target();
            app.conversations.set_execution(
                session_chat.clone(),
                Some(Execution {
                    run_id: "session_chat".into(),
                    stage_run_id: "session_chat-turn".into(),
                    nonce: 1,
                }),
            );
            app.input.replace_all("session_chat correction");
            app.input_cursor = 4;
            let ComposerAction::Correction { id, .. } =
                app.conversations.submit(&session_chat, &app.input)
            else {
                panic!("expected correction")
            };
            let queued = composed_text(&mut live, &app);
            assert_eq!(queued.matches("queued: session_chat correction").count(), 1);
            let rows: Vec<_> = queued.lines().collect();
            let queued_row = rows
                .iter()
                .position(|row| row.contains("queued: session_chat correction"))
                .unwrap();
            let composer_row = rows
                .iter()
                .position(|row| row.contains(motif::glyph::CHEVRON))
                .unwrap();
            assert_eq!(queued_row + 1, composer_row);
            assert!(!live.scrollback().iter().any(|row| row.contains("queued:")));
            app.enter_search();
            app.search_push_char('é');
            let result = if success {
                Ok(())
            } else {
                Err("failed".into())
            };
            let receipt = app.finish_delivery(id, result).unwrap();
            show_receipt(&mut live, &app, receipt);

            assert!(app.history_search.is_some());
            assert_eq!(app.input.text(), "é");
            assert_eq!(app.input_cursor, "é".len());
            app.cancel_search();
            assert_eq!(app.input.text(), "session_chat correction");
            assert_eq!(app.input_cursor, 4);
            let visible = composed_text(&mut live, &app);
            let confirmation = if success {
                "correction delivered: session_chat correction"
            } else {
                "correction: session_chat correction"
            };
            assert!(!visible.contains("queued:"));
            assert_eq!(visible.matches(confirmation).count(), 1, "{visible}");
            assert_eq!(visible.contains("failed"), !success);
        }
    }

    #[test]
    fn background_receipt_preserves_composers_and_updates_only_its_transcript() {
        use crate::daemon_client::Execution;
        use crate::tui::app::{ComposerAction, Target};
        for success in [true, false] {
            let mut live = new_live(90, 20);
            let mut app = App::new();
            app.active_request = true;
            let session_chat = app.session_chat_target();
            app.conversations.set_execution(
                session_chat.clone(),
                Some(Execution {
                    run_id: "session_chat".into(),
                    stage_run_id: "session_chat-turn".into(),
                    nonce: 1,
                }),
            );
            app.replace_input("session_chat correction");
            let ComposerAction::Correction { id, .. } =
                app.conversations.submit(&session_chat, &app.input)
            else {
                panic!("expected correction")
            };
            let stage = Target::invocation("pipeline", "review", "original");
            select_conversation(&mut live, &mut app, stage.clone());
            app.replace_input("stage draft");
            assert!(!composed_text(&mut live, &app).contains("queued:"));
            select_conversation(&mut live, &mut app, session_chat);
            assert_eq!(
                composed_text(&mut live, &app)
                    .matches("queued: session_chat correction")
                    .count(),
                1
            );
            select_conversation(&mut live, &mut app, stage);
            let receipt = app.finish_delivery(
                id,
                if success {
                    Ok(())
                } else {
                    Err("delivery uncertain".into())
                },
            );
            show_receipt(&mut live, &app, receipt.unwrap());
            assert_eq!(app.input.text(), "stage draft");
            assert!(!app.active_request);
            compose(&mut live, &app, None).unwrap();
            assert!(!dump_buffer(live.backend().buffer()).contains("session_chat correction"));
            let target = app.session_chat_target();
            select_conversation(&mut live, &mut app, target);
            assert!(app.active_request);
            assert_eq!(app.input.text(), "session_chat correction");
            assert!(app.finish_delivery(id, Ok(())).is_none()); // duplicate receipt is inert
            let visible = composed_text(&mut live, &app);
            if success {
                assert_eq!(
                    visible
                        .matches("correction delivered: session_chat correction")
                        .count(),
                    1,
                    "{visible}"
                );
            } else {
                assert_eq!(
                    visible
                        .matches("correction: session_chat correction")
                        .count(),
                    1,
                    "{visible}"
                );
            }
            assert_eq!(visible.contains("delivery uncertain"), !success);
        }
    }

    #[test]
    fn finish_turn_places_completed_header_between_answer_and_input() {
        let (mut live_area, app) = chat_test_area(160, 12);
        live_area.submit_prompt("hi".into());
        let stats = "↑400 · ↓50 · ∴10 · Cached input % 60% · Σ↑1.0k · ↻3";
        let expected = format!("clawnked · <1s · {stats}");
        live_area.with_target_transcript(&app.session_chat_target(), |transcript, reasoning| {
            reasoning.turn_complete(
                0,
                Some(gremlins::events::UsageStats {
                    prompt_tokens: Some(1000),
                    cached_input_tokens: Some(600),
                    completion_tokens: Some(50),
                    reasoning_tokens: Some(10),
                    turns: 3,
                    ..Default::default()
                }),
                chrono::Utc::now(),
            );
            reasoning.reasoning("thinking\n", chrono::Utc::now());
            reasoning.flush();
            transcript.push_response("answer");
        });
        super::super::render_execution_frame(
            &mut live_area,
            &app.session_chat_target(),
            &serde_json::json!({"event": {"type": "done", "text": "answer", "summary": ""}}),
        );

        compose(&mut live_area, &app, None).unwrap();
        let visible = dump_buffer(live_area.backend().buffer());
        let lines: Vec<&str> = visible.lines().collect();
        let prompt = lines.iter().position(|l| l.contains("» hi"));
        let header = lines
            .iter()
            .position(|l| l.trim() == format!("◈ {expected}"));
        let input = lines.iter().position(|l| l.trim() == "»");
        let response = lines.iter().position(|l| l.contains("answer"));
        assert_eq!(
            visible.matches("◈ clawnked").count(),
            1,
            "exactly one live reasoning header should carry clawnked.\nBuffer:\n{visible}"
        );
        let (Some(prompt), Some(header), Some(response), Some(input)) =
            (prompt, header, response, input)
        else {
            panic!(
                "prompt, clawnked header, and response should all be visible.\nBuffer:\n{visible}"
            );
        };
        assert!(
            prompt < response && response < header && header + 1 == input,
            "visible order must be prompt → response → live clawnked header.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn reasoning_placeholder_title_gives_way_to_turn_complete_stats() {
        let (mut live_area, mut app) = prompted_chat_test_area();
        app.conversations.begin_session_chat_turn("turn".into());
        super::super::session_chat_events::apply_session_chat_event(
            &mut app,
            &mut live_area,
            &mut Default::default(),
            serde_json::from_value(
                serde_json::json!({"type":"reasoning_chunk","text":"thinking\n"}),
            )
            .unwrap(),
            Some("turn".into()),
            None,
            None,
        )
        .unwrap();

        compose(&mut live_area, &app, None).unwrap();
        let visible = dump_buffer(live_area.backend().buffer());
        assert!(
            visible.contains("clanking · thinking"),
            "first reasoning chunk should surface the clanking placeholder header.\nBuffer:\n{visible}"
        );
        assert!(
            visible.contains("thinking"),
            "first reasoning body should paint beside the placeholder header.\nBuffer:\n{visible}"
        );
        assert_eq!(
            visible.matches('◈').count(),
            1,
            "the placeholder header should render the reasoning glyph exactly once.\nBuffer:\n{visible}"
        );

        super::super::session_chat_events::apply_session_chat_event(
            &mut app,
            &mut live_area,
            &mut Default::default(),
            serde_json::from_value(serde_json::json!(
                {
                    "type": "turn_complete",
                    "turn": 1,
                    "text": "",
                    "tool_calls": [],
                    "stats": {
                        "turn": 1,
                        "prompt_tokens": 100,
                        "completion_tokens": 50,
                        "reasoning_tokens": 30,
                        "cached_input_tokens": 40
                    },
                    "totals": {"turns":99, "prompt_tokens":9999},
                    "invocation_totals": {
                        "turns": 1,
                        "prompt_tokens": 100,
                        "cached_input_tokens": 0
                    }
                }
            ))
            .unwrap(),
            Some("turn".into()),
            None,
            None,
        )
        .unwrap();
        compose(&mut live_area, &app, None).unwrap();
        let visible = dump_buffer(live_area.backend().buffer());
        assert!(
            visible.contains("↑100"),
            "TurnComplete invocation totals should replace the placeholder with the clanking stats title.\nBuffer:\n{visible}"
        );
        assert_eq!(
            visible.matches('◈').count(),
            1,
            "the stats header should render the reasoning glyph exactly once.\nBuffer:\n{visible}"
        );
    }

    #[test]
    fn session_chat_keeps_prompt_totals_after_done_and_late_ended() {
        let (mut live, mut app) = chat_test_area(160, 16);
        app.set_chat_run_id("chat".into());
        app.selected_target = app.session_chat_target();
        super::super::screen_app::sync_app_state(&mut live, &app);
        app.conversations.begin_session_chat_turn("operator".into());
        live.submit_prompt("question".into());
        let totals = serde_json::json!({
            "turns": 2, "prompt_tokens": 1000, "cached_input_tokens": 600,
            "completion_tokens": 50, "reasoning_tokens": 10
        });
        let running = "↑400 · ↓50 · ∴10 · Cached input % 60% · Σ↑1.0k · ↻2";
        let completed = "◈ clawnked · <1s · ↑400 · ↓50 · ∴10 · Cached input % 60% · Σ↑1.0k · ↻2";
        super::super::session_chat_events::apply_session_chat_event(
            &mut app,
            &mut live,
            &mut Default::default(),
            serde_json::from_value(serde_json::json!({
                "type": "turn_complete", "turn": 2, "text": "answer", "tool_calls": [],
                "stats": {"turn": 2, "prompt_tokens": 99, "completion_tokens": 88},
                "totals": {"turns":99, "prompt_tokens":9999},
                "invocation_totals": totals
            }))
            .unwrap(),
            Some("operator".into()),
            None,
            None,
        )
        .unwrap();
        let visible = composed_text(&mut live, &app);
        assert!(
            visible.lines().any(|line| line.contains(running)),
            "{visible}"
        );
        assert!(super::super::session_chat_events::apply_session_chat_event(
            &mut app,
            &mut live,
            &mut Default::default(),
            serde_json::from_value(serde_json::json!({"type":"done","text":"answer","summary":""}))
                .unwrap(),
            Some("operator".into()),
            None,
            None,
        )
        .unwrap());
        let visible = composed_text(&mut live, &app);
        assert!(
            visible.lines().any(|line| line.trim() == completed),
            "{visible}"
        );
        assert_eq!(app.conversations.session_chat_turn(), None);
        assert!(!live.has_active_reasoning());

        // Done retires ownership, so a late Ended must be ignored, not reset the band.
        assert!(
            !super::super::session_chat_events::apply_session_chat_event(
                &mut app,
                &mut live,
                &mut Default::default(),
                serde_json::from_value(serde_json::json!({"type":"ended","reason":"interrupted"}))
                    .unwrap(),
                Some("operator".into()),
                None,
                None,
            )
            .unwrap()
        );
        let visible = composed_text(&mut live, &app);
        assert!(
            visible.lines().any(|line| line.trim() == completed),
            "{visible}"
        );
    }

    #[test]
    fn short_reasoning_band_keeps_newest_lines() {
        let cols: u16 = 80;
        let rows: u16 = 6;
        let (mut live_area, app) = chat_test_area(cols, rows);

        live_area.submit_prompt("hi".to_string());
        // A title header plus more reasoning than the short band can show.
        // The stats title is sticky: streaming the next agent-loop turn's
        // reasoning leaves it in place, so the short-band layout math still
        // has a header row.
        live_area.with_target_transcript(&app.session_chat_target(), |_, reasoning| {
            reasoning.start(chrono::Utc::now());
            for i in 0..6 {
                reasoning.reasoning(&format!("reasoning line {i}\n"), chrono::Utc::now());
            }
        });

        compose(&mut live_area, &app, None).unwrap();

        let visible = dump_buffer(live_area.backend().buffer());
        // The reasoning band carries the live header, so with 4
        // transcript rows (1 reserved for the prompt + 3 for the reasoning
        // band) only two body rows remain after the header. The band must
        // still keep the newest reasoning lines, not the head, and later
        // taller frames must not resurrect lines trimmed from this shorter
        // band.
        assert!(
            visible.contains("clanking · thinking"),
            "reasoning header should stay visible in the short band.\nBuffer:\n{visible}"
        );
        for i in 4..6 {
            assert!(
                visible.contains(&format!("reasoning line {i}")),
                "reasoning line {i} should be visible in the short-band tail.\nBuffer:\n{visible}"
            );
        }
        for i in 0..4 {
            assert!(
                !visible.contains(&format!("reasoning line {i}")),
                "reasoning line {i} should be trimmed by the short band.\nBuffer:\n{visible}"
            );
        }
    }

    #[test]
    fn finish_turn_commits_tall_response_to_scrollback() {
        let cols: u16 = 40;
        let rows: u16 = 8;
        let (mut live_area, app) = chat_test_area(cols, rows);

        live_area.push_transcript_line("banner".to_string());
        live_area.submit_prompt("hi".to_string());
        live_area.with_target_transcript(&app.session_chat_target(), |_, reasoning| {
            reasoning.start(chrono::Utc::now());
            reasoning.reasoning("thinking...", chrono::Utc::now());
            reasoning.flush();
        });
        live_area.push_tool("Done");
        live_area.push_tool("grep");

        // A response far taller than the viewport.
        let body: String = (0..40)
            .map(|i| format!("response line {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        live_area.with_target_transcript(&app.session_chat_target(), |transcript, _| {
            transcript.push_response(&body);
        });

        // Turn end: commit the transcript response. Tool lines are now part
        // of the transcript FIFO and overflow with it.
        super::super::render_execution_frame(
            &mut live_area,
            &app.session_chat_target(),
            &serde_json::json!({"event": {"type": "done", "text": body, "summary": "final summary line"}}),
        );
        live_area.push_transcript_line("42 tokens".to_string());

        compose(&mut live_area, &app, None).unwrap();

        // The tail (including the summary) must be present in the rendered
        // frame or the scrollback log, not dropped.
        let visible = dump_buffer(live_area.backend().buffer());
        let history = backend_scrollback(live_area.backend()).join("\n");
        assert!(history.contains("response line"), "{history}");
        let combined = format!("{history}\n{visible}");
        assert!(
            combined.contains("final summary line"),
            "summary should not be dropped.\nCombined:\n{combined}"
        );

        // Tool lines persist as transcript content in scrollback.
        assert!(
            combined.contains("Done") && combined.contains("grep"),
            "tool lines should survive as transcript content.\nCombined:\n{combined}"
        );
        // The completed band stays live and never enters terminal history.
        let bands: Vec<_> = combined
            .lines()
            .filter(|line| {
                line.contains("clanking")
                    || line.contains("clawnked")
                    || line.contains("thinking...")
            })
            .map(str::trim)
            .collect();
        assert_eq!(bands.len(), 1);
        assert!(bands[0].starts_with("◈ clawnked · "));
        let prompt = combined.find("» hi").expect("prompt present");
        let tool = combined.find("◇ Done").expect("tool present");
        let summary = combined
            .find("final summary line")
            .expect("summary present");
        let tokens = combined
            .find("42 tokens")
            .expect("post-turn system line present");
        assert!(
            prompt < tool && tool < summary && summary < tokens,
            "visible order must be prompt → tools → response → system line.\nCombined:\n{combined}"
        );
    }
