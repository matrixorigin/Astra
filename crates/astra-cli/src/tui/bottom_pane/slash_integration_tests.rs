//! Integration tests for `BottomPane` — drive the public API as a user
//! would and assert composer/popup state after each key.
//!
//! These tests exercise the actual BottomPane event loop: composer ->
//! sync_popups -> slash menu -> back to composer. They reveal:
//! - whether `/` keystrokes open the menu,
//! - whether typing filters it,
//! - whether Up/Down/Tab/Enter/Esc do what users expect,
//! - whether fuzzy matching is used (e.g., `/agtcr` → `/agent-create`).
//!
//! The fuzzy-match tests are the ones that should go RED against the
//! current prefix-only SlashPopup, then GREEN after the SlashMenu swap.

#![cfg(test)]

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use super::{BottomPane, BottomPaneAction};
use crate::tui::slash_menu::SlashItem;
use crate::tui::testing::keys::type_into as type_string;

fn key(c: char) -> KeyEvent {
    KeyEvent::new(KeyCode::Char(c), KeyModifiers::NONE)
}

fn special(code: KeyCode) -> KeyEvent {
    KeyEvent::new(code, KeyModifiers::NONE)
}

fn items() -> Vec<SlashItem> {
    vec![
        SlashItem::simple("/help", "show help"),
        SlashItem::simple("/history", "browse history"),
        SlashItem::simple("/model", "pick a model"),
        SlashItem::simple("/resume", "resume a session"),
        SlashItem::simple("/review", "review changes"),
        SlashItem::simple("/agent-create", "create a new agent"),
        SlashItem::simple("/exit", "exit astra"),
    ]
}

/// Items exercising usage ranking and featured-command ordering.
fn ranked_items() -> Vec<SlashItem> {
    vec![
        SlashItem::simple("/help", "show help"),
        SlashItem {
            name: "/history".into(),
            description: "browse history".into(),
            subcommands: &[],
            usage_boost: 100,
            ..Default::default()
        },
        SlashItem {
            name: "/debug".into(),
            description: "advanced diagnostics".into(),
            usage_boost: 1_000,
            primary: false,
            ..Default::default()
        },
        SlashItem::simple("/model", "pick a model"),
        SlashItem::simple("/resume", "resume a session"),
        SlashItem::simple("/review", "review changes"),
        SlashItem::simple("/agent-create", "create a new agent"),
        SlashItem::simple("/exit", "exit astra"),
    ]
}

fn fresh() -> BottomPane {
    let mut bp = BottomPane::new();
    bp.composer = super::chat_composer::ChatComposer::new_ephemeral();
    bp.set_slash_items(items());
    bp
}

// ─── Opening & closing ────────────────────────────────────────────

#[test]
fn typing_slash_opens_menu() {
    let mut bp = fresh();
    let _ = bp.handle_key(key('/'));
    assert!(
        bp.slash_menu_is_open(),
        "slash menu should be visible after '/'"
    );
}

#[test]
fn slash_reopens_command_palette_after_a_completed_work_view() {
    let mut bp = fresh();
    bp.push_view(Box::new(
        crate::tui::bottom_pane::info_view::InfoView::from_plain(
            "Work hub",
            vec!["Read-only Work catalog".into()],
        ),
    ));

    let _ = bp.handle_key(key('/'));
    assert!(
        !bp.has_active_view(),
        "slash should return focus to the composer"
    );
    assert!(bp.slash_menu_is_open());
    type_string(&mut bp, "m");
    assert_eq!(bp.slash_menu_selected_name(), Some("/model"));
}

#[test]
fn slash_menu_opens_after_due_paste_burst_flush() {
    let mut bp = fresh();
    let now = std::time::Instant::now();
    bp.composer.force_pending_paste_burst_for_test("/", now);

    bp.pre_draw_tick(now);

    assert_eq!(bp.composer.text(), "/");
    assert!(
        bp.slash_menu_is_open(),
        "slash menu should sync after delayed burst flush"
    );
}

#[test]
fn typing_non_slash_does_not_open_menu() {
    let mut bp = fresh();
    type_string(&mut bp, "hello");
    assert!(!bp.slash_menu_is_open());
}

#[test]
fn backspacing_past_slash_closes_menu() {
    let mut bp = fresh();
    type_string(&mut bp, "/he");
    assert!(bp.slash_menu_is_open());

    // Delete three chars: 'e', 'h', '/'.
    for _ in 0..3 {
        let _ = bp.handle_key(special(KeyCode::Backspace));
    }
    assert!(
        !bp.slash_menu_is_open(),
        "menu should close once '/' is deleted"
    );
}

#[test]
fn esc_dismisses_menu_without_clearing_draft() {
    let mut bp = fresh();
    type_string(&mut bp, "/he");
    assert!(bp.slash_menu_is_open());

    let _ = bp.handle_key(special(KeyCode::Esc));
    assert!(!bp.slash_menu_is_open());
    assert_eq!(bp.composer.text(), "/he", "draft preserved after Esc");
}

#[test]
fn ctrl_k_and_ctrl_y_edit_the_draft_without_opening_the_menu() {
    let mut bp = fresh();
    bp.composer.set_text("keep this suffix\nnext line");
    for _ in 0.."this suffix\nnext line".chars().count() {
        let _ = bp.handle_key(special(KeyCode::Left));
    }
    let _ = bp.handle_key(KeyEvent::new(KeyCode::Char('k'), KeyModifiers::CONTROL));
    assert!(!bp.slash_menu_is_open());
    assert_eq!(bp.composer.text(), "keep \nnext line");
    let _ = bp.handle_key(KeyEvent::new(KeyCode::Char('y'), KeyModifiers::CONTROL));
    assert_eq!(bp.composer.text(), "keep this suffix\nnext line");
}

// ─── Filtering ────────────────────────────────────────────────────

#[test]
fn typing_narrows_the_menu() {
    let mut bp = fresh();
    type_string(&mut bp, "/");
    let before = bp.slash_menu_len();
    type_string(&mut bp, "re");
    let after = bp.slash_menu_len();
    assert!(
        after < before,
        "typing 're' should narrow menu; before={before} after={after}"
    );
    let selected = bp.slash_menu_selected_name().expect("still has selection");
    assert!(
        selected == "/resume" || selected == "/review",
        "top match should be /resume or /review, got {selected}"
    );
}

#[test]
fn fuzzy_match_reaches_agent_create() {
    let mut bp = fresh();
    type_string(&mut bp, "/agtcr");
    assert!(bp.slash_menu_is_open());
    let names = bp.slash_menu_names();
    assert!(
        names.iter().any(|n| n == "/agent-create"),
        "fuzzy /agtcr should include /agent-create; got {names:?}"
    );
}

// ─── Navigation ───────────────────────────────────────────────────

#[test]
fn down_arrow_moves_selection() {
    let mut bp = fresh();
    type_string(&mut bp, "/");
    let first = bp.slash_menu_selected_name().unwrap().to_string();
    let _ = bp.handle_key(special(KeyCode::Down));
    let second = bp.slash_menu_selected_name().unwrap().to_string();
    assert_ne!(first, second);
}

#[test]
fn up_arrow_moves_selection_back() {
    let mut bp = fresh();
    type_string(&mut bp, "/");
    let first = bp.slash_menu_selected_name().unwrap().to_string();
    let _ = bp.handle_key(special(KeyCode::Down));
    let _ = bp.handle_key(special(KeyCode::Up));
    assert_eq!(bp.slash_menu_selected_name().unwrap(), first);
}

// ─── Acceptance paths ─────────────────────────────────────────────

#[test]
fn tab_accepts_selection_into_composer() {
    let mut bp = fresh();
    type_string(&mut bp, "/hel");
    let picked = bp
        .slash_menu_selected_name()
        .expect("selection")
        .to_string();

    let action = bp.handle_key(special(KeyCode::Tab));
    assert!(matches!(action, BottomPaneAction::Consumed));
    assert!(!bp.slash_menu_is_open(), "menu closes after Tab accept");
    assert_eq!(
        bp.composer.text(),
        format!("{picked} "),
        "composer should contain '{picked} '"
    );
}

#[test]
fn digit_shortcut_accepts_visible_match_into_composer() {
    let mut bp = fresh();
    type_string(&mut bp, "/");

    let action = bp.handle_key(key('2'));

    assert!(matches!(action, BottomPaneAction::Consumed));
    assert!(!bp.slash_menu_is_open(), "menu closes after digit accept");
    assert_eq!(bp.composer.text(), "/history ");
}

#[test]
fn out_of_bounds_digit_shortcut_is_a_no_op() {
    let mut bp = fresh();
    type_string(&mut bp, "/");
    let before = bp.composer.text().to_string();

    let action = bp.handle_key(key('9'));

    assert!(matches!(action, BottomPaneAction::Consumed));
    assert!(bp.slash_menu_is_open(), "menu stays open after OOB digit");
    assert_eq!(bp.composer.text(), before, "composer must stay unchanged");
    assert_eq!(
        bp.slash_menu_selected_name(),
        Some("/help"),
        "OOB digit must not disturb current selection"
    );
}

#[test]
fn enter_submits_selected_command() {
    let mut bp = fresh();
    type_string(&mut bp, "/hel");
    let picked = bp
        .slash_menu_selected_name()
        .expect("selection")
        .to_string();

    let action = bp.handle_key(special(KeyCode::Enter));
    match action {
        BottomPaneAction::SubmitInput(text) => assert_eq!(text, picked),
        other => panic!("expected SubmitInput({picked}), got {other:?}"),
    }
    assert!(!bp.slash_menu_is_open());
    assert!(bp.composer.is_empty(), "composer cleared after submit");
}

#[test]
fn command_arguments_and_literal_slashes_are_submitted_unchanged() {
    for text in [
        "//",
        "//stop",
        "//help",
        "//tmp/624/path",
        "/resume 01234567-89ab-4cde-8123-456789abcdef",
        "/model 5.2",
        "/unknown 123",
        "/help \"中文 arguments\"",
        "/help topic\nsecond line",
        "/mcp inspect 123",
        "/mcp inspect github:list_prs 123 \"quoted argument\"",
    ] {
        for paste in [false, true] {
            for followup in [false, true] {
                let mut bp = fresh();
                bp.set_slash_items(vec![
                    SlashItem {
                        name: "/mcp".into(),
                        subcommands: &[("inspect", "Inspect server")],
                        extra_subcommands: vec![(
                            "inspect github:list_prs".into(),
                            "List PRs".into(),
                        )],
                        ..Default::default()
                    },
                    SlashItem::simple("/resume", "Resume"),
                    SlashItem::simple("/model", "Model"),
                    SlashItem::simple("/help", "Help"),
                ]);
                if paste {
                    bp.handle_paste(text);
                } else {
                    type_string(&mut bp, text);
                }
                assert!(!bp.slash_menu_is_open(), "{text:?}, paste={paste}");
                let submit = if followup {
                    KeyEvent::new(KeyCode::Char('q'), KeyModifiers::CONTROL)
                } else {
                    special(KeyCode::Enter)
                };
                match (bp.handle_key(submit), followup) {
                    (BottomPaneAction::SubmitInput(actual), false)
                    | (BottomPaneAction::QueueFollowUp(actual), true) => assert_eq!(actual, text),
                    other => panic!("expected unchanged submission, got {other:?}"),
                }
            }
        }
    }
}

#[test]
fn multiword_subcommand_completion_remains_available() {
    for text in ["/mcp ", "/mcp inspect ", "/mcp inspect git"] {
        let mut bp = fresh();
        bp.set_slash_items(vec![SlashItem {
            name: "/mcp".into(),
            extra_subcommands: vec![("inspect github:list_prs".into(), "List PRs".into())],
            ..Default::default()
        }]);
        type_string(&mut bp, text);
        assert!(bp.slash_menu_is_open(), "{text:?}");
        bp.handle_key(special(KeyCode::Home)); // explicitly choose the dynamic result
        match bp.handle_key(special(KeyCode::Enter)) {
            BottomPaneAction::SubmitInput(actual) => {
                assert_eq!(actual, "/mcp inspect github:list_prs")
            }
            other => panic!("expected completion, got {other:?}"),
        }
    }
}

#[test]
fn enter_on_empty_matches_does_not_submit_garbage() {
    let mut bp = fresh();
    type_string(&mut bp, "/zzz_no_such_command");
    assert!(bp.slash_menu_is_open());
    assert_eq!(bp.slash_menu_len(), 0);

    let action = bp.handle_key(special(KeyCode::Enter));
    // With no matches, Enter should NOT emit a command — either Consumed
    // (menu-swallows) or submit the raw draft. Not a spurious command name.
    match action {
        BottomPaneAction::Consumed => {}
        BottomPaneAction::SubmitInput(text) => {
            assert_eq!(text, "/zzz_no_such_command", "raw draft, not a command");
        }
        other => panic!("unexpected action {other:?}"),
    }
}

// ─── Task-6 end-to-end coverage ───────────────────────────────────
//
// These tests lock in complete discovery, usage ranking, navigation, and
// fuzzy/prefix ordering through the real BottomPane input path.

fn fresh_with_ranked_items() -> BottomPane {
    let mut bp = BottomPane::new();
    bp.set_slash_items(ranked_items());
    bp
}

#[test]
fn bare_menu_includes_search_only_actions() {
    let mut bp = fresh_with_ranked_items();
    type_string(&mut bp, "/");
    assert!(bp.slash_menu_is_open());
    let names = bp.slash_menu_names();
    assert!(names.iter().any(|n| n == "/help"));
    assert!(
        names.iter().any(|n| n == "/debug"),
        "bare slash should expose every TUI command; got {names:?}"
    );
    assert_eq!(
        names.first().map(String::as_str),
        Some("/history"),
        "featured commands and usage ranking should still determine the top result"
    );
}

#[test]
fn typed_query_finds_search_only_actions() {
    let mut bp = fresh_with_ranked_items();
    type_string(&mut bp, "/deb");
    assert!(bp.slash_menu_is_open());
    let names = bp.slash_menu_names();
    assert!(
        names.iter().any(|n| n == "/debug"),
        "typed search must find advanced actions; got {names:?}"
    );
}

// PageUp/PageDown/Home/End navigation routes through `BottomPane` to the
// SlashMenu helpers (page_up / page_down / go_first / go_last) added in
// Task-1. The tests below lock in the wiring added in Task-6.

#[test]
fn end_jumps_to_last_home_jumps_to_first() {
    let mut bp = fresh();
    type_string(&mut bp, "/");
    let first = bp.slash_menu_selected_name().unwrap().to_string();
    let names = bp.slash_menu_names();
    let last_expected = names.last().cloned().expect("non-empty menu");

    let _ = bp.handle_key(special(KeyCode::End));
    assert_eq!(
        bp.slash_menu_selected_name().unwrap(),
        last_expected,
        "End should jump to last item"
    );

    let _ = bp.handle_key(special(KeyCode::Home));
    assert_eq!(
        bp.slash_menu_selected_name().unwrap(),
        first,
        "Home should return to first item"
    );
}

#[test]
fn pagedown_then_pageup_round_trips() {
    let mut bp = fresh();
    type_string(&mut bp, "/");
    let first = bp.slash_menu_selected_name().unwrap().to_string();

    let _ = bp.handle_key(special(KeyCode::PageDown));
    // PageDown must advance selection when list has > 1 item.
    if bp.slash_menu_len() > 1 {
        assert_ne!(
            bp.slash_menu_selected_name().unwrap(),
            first,
            "PageDown should advance selection"
        );
    }

    let _ = bp.handle_key(special(KeyCode::PageUp));
    assert_eq!(
        bp.slash_menu_selected_name().unwrap(),
        first,
        "PageUp should round-trip back to the first item"
    );
}

#[test]
fn prefix_beats_fuzzy_ranking() {
    // Task-3 contract: prefix matches outrank mid-string/fuzzy matches.
    // "/re" must put /resume or /review first, never /agent-create.
    let mut bp = fresh();
    type_string(&mut bp, "/re");
    let top = bp.slash_menu_selected_name().expect("selection");
    assert!(
        top == "/resume" || top == "/review",
        "prefix match should win; got {top}"
    );
}

#[test]
fn typing_then_backspace_restores_full_list() {
    let mut bp = fresh();
    type_string(&mut bp, "/");
    let full = bp.slash_menu_len();
    type_string(&mut bp, "help");
    assert!(bp.slash_menu_len() < full, "filter narrows the list");

    for _ in 0..4 {
        let _ = bp.handle_key(special(KeyCode::Backspace));
    }
    assert_eq!(
        bp.slash_menu_len(),
        full,
        "backspacing the filter restores full list"
    );
}

fn registered() -> BottomPane {
    let mut pane = fresh();
    pane.set_slash_items(
        crate::cli::command_registry::tui_commands()
            .map(|meta| SlashItem {
                subcommands: meta.visible_tui_subcommands(),
                ..SlashItem::simple(meta.name, meta.description)
            })
            .collect(),
    );
    pane
}

#[test]
fn enter_runs_the_first_visible_match_for_an_ambiguous_root() {
    use crate::cli::command_registry::{resolve_command, resolve_command_meta};

    for draft in ["/m", "/wor"] {
        let candidates = resolve_command(draft).expect_err("prefix must be ambiguous");
        assert!(candidates.len() > 1, "{draft}: {candidates:?}");
        for navigate in [false, true] {
            let mut pane = registered();
            type_string(&mut pane, draft);
            let names = pane.slash_menu_names();
            assert!(names.len() > 1, "{draft}: {names:?}");
            if navigate {
                pane.handle_key(special(KeyCode::Down));
            }
            let picked = pane.slash_menu_selected_name().unwrap().to_owned();
            assert_eq!(Some(&picked), names.get(if navigate { 1 } else { 0 }));
            assert!(candidates.contains(&picked.as_str()), "{draft}: {names:?}");
            let meta = resolve_command_meta(&picked).unwrap();
            assert!(!meta.tui_requires_argument(None));
            let output = render_menu(&pane, 120);
            assert!(
                output.contains(&format!("Enter run {}", meta.tui_usage(None))),
                "{output}"
            );
            assert!(
                matches!(pane.handle_key(special(KeyCode::Enter)), BottomPaneAction::SubmitInput(text) if text == picked),
                "{draft}"
            );
            assert_eq!(resolve_command(&picked), Ok(picked.as_str()));
            assert!(!pane.slash_menu_is_open());

            // Recall the command that actually ran, not the ambiguous prefix,
            // and make sure it is still valid when sent without the menu.
            assert!(matches!(
                pane.handle_key(special(KeyCode::Up)),
                BottomPaneAction::Consumed
            ));
            assert_eq!(pane.composer.text(), picked, "{draft}");
            assert!(
                matches!(pane.handle_key(special(KeyCode::Enter)), BottomPaneAction::SubmitInput(text) if text == picked),
                "{draft}"
            );
        }
    }
}

#[test]
fn recalled_slash_submission_restores_the_suspended_draft() {
    for draft in [
        "unfinished draft".to_owned(),
        "pasted draft\n".repeat(100),
        "  ".to_owned(),
    ] {
        let mut pane = registered();
        type_string(&mut pane, "/m");
        let picked = pane.slash_menu_selected_name().unwrap().to_owned();
        assert!(matches!(
            pane.handle_key(special(KeyCode::Enter)),
            BottomPaneAction::SubmitInput(text) if text == picked
        ));

        pane.handle_paste(&draft);
        assert!(matches!(
            pane.handle_key(special(KeyCode::Up)),
            BottomPaneAction::Consumed
        ));
        assert_eq!(pane.composer.text(), picked);
        assert!(matches!(
            pane.handle_key(special(KeyCode::Enter)),
            BottomPaneAction::SubmitInput(text) if text == picked
        ));
        assert_eq!(pane.composer.expanded_raw_text().as_ref(), draft);
        if !draft.trim().is_empty() {
            assert!(matches!(
                pane.handle_key(special(KeyCode::Enter)),
                BottomPaneAction::SubmitInput(text) if text == draft
            ));
        }
    }
}

#[test]
fn completed_command_can_be_found_in_reverse_history_search() {
    let mut pane = registered();
    type_string(&mut pane, "/m");
    let picked = pane.slash_menu_selected_name().unwrap().to_owned();
    assert!(matches!(
        pane.handle_key(special(KeyCode::Enter)),
        BottomPaneAction::SubmitInput(text) if text == picked
    ));

    let search = KeyEvent::new(KeyCode::Char('r'), KeyModifiers::CONTROL);
    assert!(matches!(
        pane.handle_key(search),
        BottomPaneAction::Consumed
    ));
    pane.handle_paste(&picked);
    assert!(matches!(
        pane.handle_key(special(KeyCode::Enter)),
        BottomPaneAction::Consumed
    ));
    assert_eq!(pane.composer.text(), picked);
    assert!(matches!(
        pane.handle_key(special(KeyCode::Enter)),
        BottomPaneAction::SubmitInput(text) if text == picked
    ));
}

#[test]
fn ambiguous_root_requiring_an_argument_stays_editable() {
    let mut pane = fresh();
    pane.set_slash_items(vec![SlashItem::simple("/rename", "Rename session")]);
    let candidates = crate::cli::command_registry::resolve_command("/r").unwrap_err();
    assert!(candidates.len() > 1);
    type_string(&mut pane, "/r");
    assert_eq!(pane.slash_menu_selected_name(), Some("/rename"));
    assert!(matches!(
        pane.handle_key(special(KeyCode::Enter)),
        BottomPaneAction::Consumed
    ));
    assert_eq!(pane.composer.text(), "/rename ");

    // Completing a required-argument command does not count as submission.
    pane.composer.clear_draft();
    pane.sync_popups();
    assert!(matches!(
        pane.handle_key(special(KeyCode::Up)),
        BottomPaneAction::Consumed
    ));
    assert!(pane.composer.is_empty());
}

#[test]
fn enter_does_not_accept_bare_or_fuzzy_only_suggestions() {
    for draft in ["/", "/hlp"] {
        let mut pane = registered();
        type_string(&mut pane, draft);
        assert!(pane.slash_menu_len() > 0, "{draft}");
        assert!(
            matches!(pane.handle_key(special(KeyCode::Enter)), BottomPaneAction::SubmitInput(text) if text == draft),
            "{draft}"
        );
    }
}

#[test]
fn every_native_path_has_a_readable_palette_entry_and_preserves_its_spelling() {
    let mut pane = registered();
    for meta in crate::cli::command_registry::tui_commands() {
        for sub in std::iter::once(None).chain(
            meta.visible_tui_subcommands()
                .iter()
                .map(|(name, _)| Some(*name)),
        ) {
            let path = sub.map_or_else(
                || meta.name.to_string(),
                |name| format!("{} {name}", meta.name),
            );
            pane.composer.set_text(&path);
            pane.sync_popups();
            assert_eq!(
                pane.slash_menu_selected_name(),
                Some(path.as_str()),
                "{path}"
            );
            for width in [24, 42, 80, 126] {
                let area = ratatui::layout::Rect::new(0, 0, width, pane.desired_height(width));
                let mut buf = ratatui::buffer::Buffer::empty(area);
                pane.render(area, &mut buf);
                let output = crate::tui::testing::render::buffer_to_string(&buf);
                if width >= 80 {
                    assert!(output.contains(&meta.tui_usage(sub)), "{path}: {output}");
                }
                assert!(
                    pane.cursor_position(area)
                        .is_some_and(|(x, y)| x < width && y < area.height),
                    "{path} {width}"
                );
            }
            let response = pane.handle_key(special(KeyCode::Enter));
            if meta.tui_requires_argument(sub) {
                assert!(matches!(response, BottomPaneAction::Consumed), "{path}");
                assert_eq!(pane.composer.text(), format!("{path} "));
                assert!(
                    matches!(
                        pane.handle_key(special(KeyCode::Enter)),
                        BottomPaneAction::Consumed
                    ),
                    "{path}"
                );
                assert_eq!(pane.composer.text(), format!("{path} "));
            } else {
                assert!(
                    matches!(response, BottomPaneAction::SubmitInput(s) if s==path),
                    "{path}"
                );
            }
        }
    }
}

#[test]
fn parent_tab_reveals_actions_and_page_keys_follow_the_active_list() {
    let mut pane = registered();
    type_string(&mut pane, "/allow");
    pane.handle_key(special(KeyCode::Tab));
    assert_eq!(pane.composer.text(), "/allow ");
    assert!(pane.slash_menu_is_open());
    pane.handle_key(special(KeyCode::PageDown));
    assert_eq!(pane.slash_menu.as_ref().unwrap().selected(), Some(5));
    pane.handle_key(special(KeyCode::PageUp));
    assert_eq!(pane.slash_menu.as_ref().unwrap().selected(), Some(0));
    pane.handle_key(special(KeyCode::End));
    type_string(&mut pane, "read");
    assert_eq!(pane.slash_menu_selected_name(), Some("/allow read_only"));
    pane.handle_key(special(KeyCode::Esc));
    assert_eq!(pane.composer.text(), "/allow read");
}

#[test]
fn inferred_actions_never_replace_an_argument_or_a_parent_default() {
    for draft in [
        "/allow ",
        "/reflect di",
        "/model in",
        "/allow byp",
        "/session status ",
    ] {
        let mut pane = registered();
        type_string(&mut pane, draft);
        assert!(
            matches!(pane.handle_key(special(KeyCode::Enter)),BottomPaneAction::SubmitInput(s) if s == draft),
            "{draft}"
        );
    }
}

#[test]
fn incomplete_prefixed_commands_and_options_stay_editable_on_enter_and_ctrl_q() {
    for draft in [
        "/ski search",
        "  /ren",
        "/work continue　work-123",
        "/memory list --type working --limit",
        "/memory ls --cursor",
        "/memory forget mem_123 --reason",
        "/explain --format",
        "/explain verbose --format",
    ] {
        for key in [
            special(KeyCode::Enter),
            KeyEvent::new(KeyCode::Char('q'), KeyModifiers::CONTROL),
        ] {
            let mut pane = registered();
            pane.composer.set_text(draft);
            pane.sync_popups();
            assert!(
                matches!(pane.handle_key(key), BottomPaneAction::Consumed),
                "{draft}"
            );
            assert_eq!(pane.composer.draft_text().trim_end(), draft);
        }
    }
}

#[test]
fn completed_arguments_literals_and_ambiguous_roots_do_not_require_more_input() {
    for draft in [
        "/ski search projects",
        "/memory list --type working --limit 3",
        "/memory search --limit",
        "/memory forget mem_123 --reason 'old data'",
        "/explain verbose --format html",
        "//ski search",
        "/s search",
    ] {
        let mut pane = registered();
        pane.composer.set_text(draft);
        pane.sync_popups();
        assert!(
            matches!(pane.handle_key(special(KeyCode::Enter)), BottomPaneAction::SubmitInput(text) if text == draft),
            "{draft}"
        );
    }
}

#[test]
fn full_width_spaces_in_arguments_keep_the_composer_editable() {
    let mut pane = registered();
    for text in [
        "/work start　",
        "/skill search　中文",
        "/memory search　我的偏好",
    ] {
        pane.composer.set_text(text);
        pane.sync_popups();
        assert!(pane.slash_menu.is_none(), "{text}");
        assert_eq!(pane.composer.draft_text(), text);
    }
}

#[test]
fn discovery_between_navigation_and_enter_never_redirects_to_stop() {
    let mut pane = registered();
    type_string(&mut pane, "/sto");
    let menu = pane.slash_menu.as_mut().unwrap();
    let index = (0..menu.len())
        .find(|&i| menu.item(i).unwrap().name == "/history")
        .unwrap();
    assert!(menu.select(index));
    pane.update_mcp_completions(vec![("tools server".into(), "Tools".into())]);
    assert_eq!(pane.slash_menu_selected_name(), Some("/history"));
    assert!(
        matches!(pane.handle_key(special(KeyCode::Enter)), BottomPaneAction::SubmitInput(s) if s == "/history")
    );
}

#[test]
fn live_children_preserve_the_selected_path_across_reordering() {
    let mut pane = registered();
    let server = |name: &str| (format!("tools {name}"), String::new());
    pane.update_mcp_completions(vec![server("a"), server("b")]);
    type_string(&mut pane, "/mcp tools ");
    pane.handle_key(special(KeyCode::End));
    assert_eq!(pane.slash_menu_selected_name(), Some("/mcp tools b"));
    pane.update_mcp_completions(vec![server("b"), server("a")]);
    assert_eq!(pane.slash_menu_selected_name(), Some("/mcp tools b"));
    pane.update_mcp_completions(vec![server("a")]);
    assert!(
        matches!(pane.handle_key(special(KeyCode::Enter)), BottomPaneAction::SubmitInput(s) if s == "/mcp tools ")
    );
}

#[test]
fn explicit_navigation_in_a_fuzzy_search_runs_the_chosen_command() {
    let mut pane = registered();
    type_string(&mut pane, "/hlp");
    pane.handle_key(special(KeyCode::Home));
    assert_eq!(pane.slash_menu_selected_name(), Some("/help"));
    assert!(
        matches!(pane.handle_key(special(KeyCode::Enter)), BottomPaneAction::SubmitInput(s) if s == "/help")
    );
}

fn render_menu(pane: &BottomPane, width: u16) -> String {
    let area = ratatui::layout::Rect::new(0, 0, width, pane.desired_height(width));
    let mut buf = ratatui::buffer::Buffer::empty(area);
    pane.render(area, &mut buf);
    crate::tui::testing::render::buffer_to_string(&buf)
}

#[test]
fn session_parent_and_first_action_show_the_actual_enter_target() {
    let prompt = crate::tui::glyphs::current().prompt;
    let meta = crate::cli::command_registry::resolve_command_meta("/session").unwrap();
    let mut pane = registered();
    type_string(&mut pane, "/session ");
    for width in [42, 80, 120] {
        let output = render_menu(&pane, width);
        assert!(output.contains("Enter run /session"), "{output}");
        assert!(
            !output.lines().any(|row| row.starts_with(prompt)),
            "{output}"
        );
        assert!(!output.contains("/session analyze"), "{output}");
        assert!(!output.contains("1/6"), "{output}");
        for &(name, description) in meta.visible_tui_subcommands() {
            assert!(
                output
                    .lines()
                    .any(|row| row.trim_start().starts_with(name) && row.ends_with(description)),
                "{width}: {output}"
            );
        }
    }
    assert!(matches!(
        pane.handle_key(special(KeyCode::Enter)),
        BottomPaneAction::SubmitInput(s) if s == "/session "
    ));

    type_string(&mut pane, "/session ");
    pane.handle_key(special(KeyCode::Down));
    for width in [42, 80, 120] {
        let output = render_menu(&pane, width);
        assert!(output.contains(&format!("{prompt}analyze")), "{output}");
        assert!(
            output.contains("Enter run /session analyze [session-id]"),
            "{output}"
        );
    }
    assert!(matches!(
        pane.handle_key(special(KeyCode::Enter)),
        BottomPaneAction::SubmitInput(s) if s == "/session analyze"
    ));
}

#[test]
fn fuzzy_child_suggestions_offer_completion_without_claiming_enter() {
    let mut pane = registered();
    type_string(&mut pane, "/session hstr");
    let output = render_menu(&pane, 42);
    assert!(output.contains("Tab insert /session history"), "{output}");
    assert!(!output.contains("Enter run"), "{output}");
    let prompt = crate::tui::glyphs::current().prompt;
    assert!(!output.contains(&format!("{prompt}history")), "{output}");
    pane.handle_key(special(KeyCode::Tab));
    assert_eq!(pane.composer.draft_text(), "/session history ");
    assert!(!pane.slash_menu_is_open());
}

#[test]
fn selecting_an_action_with_a_required_argument_keeps_the_draft_editable() {
    let mut pane = registered();
    type_string(&mut pane, "/work sta");
    pane.handle_key(special(KeyCode::Down));
    let output = render_menu(&pane, 42);
    assert!(output.contains("Enter edit /work start <goal>"), "{output}");
    assert!(matches!(
        pane.handle_key(special(KeyCode::Enter)),
        BottomPaneAction::Consumed
    ));
    assert_eq!(pane.composer.draft_text(), "/work start ");
    assert!(!pane.slash_menu_is_open());
}
