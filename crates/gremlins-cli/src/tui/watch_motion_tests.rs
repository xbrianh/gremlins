use super::*;
use app::WatchRow;
use crossterm::event::{KeyEvent, KeyModifiers};
use gremlins::definition::StaticDefinition;
use stage_tree::{RowKey, StageTree};

#[test]
fn watch_visible_motion_accepts_only_unmodified_or_shift_uppercase_in_runs() {
    let mut app = App::new("test-project".to_owned());
    app.show_runs();
    for ch in ['H', 'M', 'L'] {
        for modifiers in [KeyModifiers::NONE, KeyModifiers::SHIFT] {
            assert_eq!(
                watch_visible_motion(&app, &KeyEvent::new(KeyCode::Char(ch), modifiers)),
                Some(ch)
            );
            assert_eq!(
                dispatch_character_key(&mut app, &KeyEvent::new(KeyCode::Char(ch), modifiers)),
                CharacterKeyAction::WatchJump(ch)
            );
        }
        for modifiers in [
            KeyModifiers::CONTROL,
            KeyModifiers::ALT,
            KeyModifiers::CONTROL | KeyModifiers::SHIFT,
            KeyModifiers::ALT | KeyModifiers::SHIFT,
            KeyModifiers::CONTROL | KeyModifiers::ALT,
        ] {
            assert_eq!(
                watch_visible_motion(&app, &KeyEvent::new(KeyCode::Char(ch), modifiers)),
                None
            );
        }
    }
    for ch in ['h', 'm', 'l', 'j', 'k'] {
        assert_eq!(
            watch_visible_motion(&app, &KeyEvent::new(KeyCode::Char(ch), KeyModifiers::NONE)),
            None
        );
    }
    assert_eq!(
        watch_visible_motion(
            &app,
            &KeyEvent::new(KeyCode::Char('l'), KeyModifiers::CONTROL)
        ),
        None
    );
}

#[test]
fn chat_keeps_motion_letters_in_composer_and_history_search_does_not_route() {
    let mut app = App::new("test-project".to_owned());
    assert!(app.screen.is_chat());
    for ch in ['H', 'M', 'L'] {
        for modifiers in [KeyModifiers::NONE, KeyModifiers::SHIFT] {
            assert_eq!(
                dispatch_character_key(&mut app, &KeyEvent::new(KeyCode::Char(ch), modifiers)),
                CharacterKeyAction::InputChanged
            );
        }
    }
    assert_eq!(app.input.text(), "HHMMLL");
    app.show_runs();
    app.enter_search();
    assert!(app.history_search.is_some());
    for ch in ['H', 'M', 'L'] {
        for modifiers in [KeyModifiers::NONE, KeyModifiers::SHIFT] {
            assert_eq!(
                watch_visible_motion(&app, &KeyEvent::new(KeyCode::Char(ch), modifiers)),
                None
            );
        }
    }
}

#[test]
fn ctrl_l_dispatch_requests_redraw_without_moving_watch_or_typing() {
    for watch in [false, true] {
        let mut app = runs();
        if !watch {
            app.screen = Screen::Chat;
        }
        let selection = app.watch_selection.clone();
        let input = app.input.text().to_owned();
        assert_eq!(
            dispatch_character_key(
                &mut app,
                &KeyEvent::new(KeyCode::Char('l'), KeyModifiers::CONTROL),
            ),
            CharacterKeyAction::Redraw
        );
        assert_eq!(app.watch_selection, selection);
        assert_eq!(app.input.text(), input);
    }
}

fn runs() -> App {
    let mut app = App::new("test-project".to_owned());
    for id in ["a", "b", "c"] {
        app.on_run_started(id.into(), "pipeline".into(), String::new());
    }
    app.show_runs();
    app.watch_selection = Some("a".into());
    app
}

fn following() -> App {
    let mut app = runs();
    let definition = StaticDefinition::from_expanded_bytes(
        &serde_json::to_vec(&serde_json::json!({
            "name": "pipeline", "default_model": "openai/true",
            "stages": [
                {"name": "first", "type": "exec", "options": {"cmds": ["true"]}},
                {"name": "second", "type": "exec", "options": {"cmds": ["true"]}}
            ]
        }))
        .unwrap(),
    )
    .unwrap();
    let mut tree = StageTree::new("a".into());
    tree.load(&definition);
    app.watch_following = Some("a".into());
    app.watch_tree = Some(tree);
    app
}

#[test]
fn list_jump_uses_identity_and_does_not_replace_removed_id() {
    let mut app = runs();
    let selected = app.selected_target.clone();
    let following = app.watch_following.clone();
    let stale = WatchRow::List("b".into());
    app.active_runs.remove("b");
    app.on_run_started("replacement".into(), "pipeline".into(), String::new());
    app.watch_cursor_jump(stale);
    assert_eq!(app.watch_selection.as_deref(), Some("a"));
    app.watch_cursor_jump(WatchRow::List("c".into()));
    assert_eq!(app.watch_selection.as_deref(), Some("c"));
    assert_eq!(app.selected_target, selected);
    assert_eq!(app.watch_following, following);
}

#[test]
fn tree_jump_rejects_removed_key_other_run_and_list_without_replacement() {
    let mut app = following();
    let selected = app.selected_target.clone();
    let following = app.watch_following.clone();
    let removed = RowKey::Stage("first".into());
    app.watch_tree
        .as_mut()
        .unwrap()
        .rows
        .retain(|row| row.key != removed);
    for row in [
        WatchRow::Tree {
            run_id: "a".into(),
            key: removed,
        },
        WatchRow::Tree {
            run_id: "b".into(),
            key: RowKey::Stage("second".into()),
        },
        WatchRow::List("c".into()),
    ] {
        app.watch_cursor_jump(row);
        assert_eq!(app.watch_tree.as_ref().unwrap().cursor, RowKey::Root);
        assert_eq!(app.watch_selection.as_deref(), Some("a"));
        assert_eq!(app.selected_target, selected);
        assert_eq!(app.watch_following, following);
    }
}

#[test]
fn tree_jump_matches_j_k_cursor_and_log_scope_without_changing_target_or_follow() {
    let mut jump = following();
    let mut step = following();
    let selected = jump.selected_target.clone();
    let following = jump.watch_following.clone();
    for (delta, key) in [
        (1, RowKey::Stage("first".into())),
        (1, RowKey::Stage("second".into())),
        (-1, RowKey::Stage("first".into())),
        (-1, RowKey::Root),
    ] {
        step.watch_cursor_move(delta);
        jump.watch_cursor_jump(WatchRow::Tree {
            run_id: "a".into(),
            key: key.clone(),
        });
        let jump_tree = jump.watch_tree.as_ref().unwrap();
        let step_tree = step.watch_tree.as_ref().unwrap();
        assert_eq!(jump_tree.cursor, key);
        assert_eq!(jump_tree.cursor, step_tree.cursor);
        let jump_scope = jump_tree
            .row_scopes()
            .into_iter()
            .find(|(row, _)| row == &jump_tree.cursor)
            .unwrap();
        let step_scope = step_tree
            .row_scopes()
            .into_iter()
            .find(|(row, _)| row == &step_tree.cursor)
            .unwrap();
        assert_eq!(jump_scope, step_scope);
        assert_eq!(jump.selected_target, selected);
        assert_eq!(jump.watch_following, following);
        assert_eq!(jump.watch_selection.as_deref(), Some("a"));
    }
}
