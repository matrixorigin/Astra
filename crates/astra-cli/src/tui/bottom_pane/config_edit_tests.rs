//! Contract for the TUI-native `/config edit` view.
//!
//! Scope: model-level behaviour testable without a live terminal. The
//! render path is exercised by `render_fits_height_budget` which drives
//! a ratatui `Buffer` directly; the rest of the suite simulates
//! KeyEvents against `handle_key` and inspects the completion state.
//!
//! What this locks in:
//!   * initial state: original config snapshot preserved so Esc-with-no-
//!     change is a lossless exit
//!   * search: typing filters the list, Backspace unfilters
//!   * dispatch-by-kind: Enter on a Bool item pushes a Bool editor;
//!     Enter on a Number item pushes a Number editor
//!   * write-back: a child editor's accepted value flows through
//!     `apply_edit` into the working config
//!   * dirty detection: after one accepted edit, the view reports
//!     unsaved changes on Esc
//!   * layout: the two-column (list + detail) render honours the
//!     declared `desired_height`; tiny widths degrade to list-only
//!     instead of panicking.
//!
//! The integration between this view and `BottomPane::push_view` is
//! already covered by the generic ViewCompleted routing in
//! `tui/bottom_pane/mod.rs` — no need to retest that here.

#![cfg(test)]

use super::config_edit_view::{ConfigEditAction, ConfigEditView};
use super::view::{BottomPaneView, ConfigEditDisposition, ViewResult};
use astra_config::runtime_config::RuntimeConfig;
use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use ratatui::{buffer::Buffer, layout::Rect};

fn key(c: KeyCode) -> KeyEvent {
    KeyEvent {
        code: c,
        modifiers: KeyModifiers::NONE,
        kind: KeyEventKind::Press,
        state: crossterm::event::KeyEventState::NONE,
    }
}
fn ch(c: char) -> KeyEvent {
    key(KeyCode::Char(c))
}

fn make_view() -> ConfigEditView {
    ConfigEditView::new(RuntimeConfig::default())
}

// ─── initial state ──────────────────────────────────────────────────────

#[test]
fn fresh_view_not_dirty_and_not_complete() {
    let v = make_view();
    assert!(!v.is_dirty(), "fresh view carries no edits");
    assert!(!v.is_complete());
    assert_eq!(v.pending_action(), ConfigEditAction::None);
}

#[test]
fn hint_mentions_navigation_search_and_save() {
    let v = make_view();
    let h = v.hint_keys().expect("view must expose hint");
    let lower = h.to_lowercase();
    assert!(lower.contains("enter") || lower.contains("↵"), "hint: {h}");
    assert!(lower.contains("esc"), "hint: {h}");
    assert!(
        lower.contains("↑") || lower.contains("up") || lower.contains("↓"),
        "hint: {h}"
    );
}

// ─── search + filter ────────────────────────────────────────────────────

#[test]
fn typing_a_letter_filters_the_list_to_matching_ids_or_labels() {
    let mut v = make_view();
    // Search filters the catalog by both IDs and display labels.
    for c in "memory".chars() {
        v.handle_key(ch(c));
    }
    let visible = v.visible_ids();
    assert!(
        !visible.is_empty(),
        "search for `memory` should match something"
    );
    assert!(
        visible.iter().all(|id| id.contains("memory")),
        "all matches should select memory settings, got {visible:?}"
    );
    // And backspace clears the filter character by character.
    v.handle_key(key(KeyCode::Backspace));
    v.handle_key(key(KeyCode::Backspace));
    v.handle_key(key(KeyCode::Backspace));
    v.handle_key(key(KeyCode::Backspace));
    v.handle_key(key(KeyCode::Backspace));
    v.handle_key(key(KeyCode::Backspace));
    let full = v.visible_ids();
    assert!(
        full.len() > visible.len(),
        "clearing the filter must restore more items"
    );
}

#[test]
fn backspace_preserves_selected_item_when_still_visible() {
    let mut v = make_view();
    for c in "compression.".chars() {
        v.handle_key(ch(c));
    }
    assert!(
        v.visible_ids().len() >= 2,
        "precondition: compression filter should expose multiple related settings"
    );

    v.handle_key(key(KeyCode::Down));
    let selected_before = v
        .selected_id_for_test()
        .expect("selection should point at a visible row");

    v.handle_key(key(KeyCode::Backspace));

    assert_eq!(
        v.selected_id_for_test().as_deref(),
        Some(selected_before.as_str()),
        "Backspace should keep the highlighted setting stable when it remains visible"
    );
}

// ─── dispatch by kind ───────────────────────────────────────────────────

#[test]
fn enter_on_bool_item_opens_bool_editor() {
    let mut v = make_view();
    v.select_by_id("trace.llm_exchanges");
    v.handle_key(key(KeyCode::Enter));
    assert!(v.has_inner_editor(), "Enter must push a child editor");
    assert_eq!(v.inner_editor_kind(), Some("bool"));
}

#[test]
fn enter_on_number_item_opens_number_editor() {
    let mut v = make_view();
    v.select_by_id("memory.retrieval_top_k");
    v.handle_key(key(KeyCode::Enter));
    assert!(v.has_inner_editor());
    assert_eq!(v.inner_editor_kind(), Some("number"));
}

// ─── write-back through apply_edit ──────────────────────────────────────

#[test]
fn bool_edit_round_trips_and_marks_dirty() {
    let mut v = make_view();
    // Default is false for trace.llm_exchanges — flipping it
    // through the child editor must land in the working config.
    v.select_by_id("trace.llm_exchanges");
    v.handle_key(key(KeyCode::Enter)); // open bool editor
    v.handle_key(ch(' ')); // space toggles
    v.handle_key(key(KeyCode::Enter)); // accept
    assert!(!v.has_inner_editor(), "child editor must close on accept");
    assert!(v.is_dirty(), "accepted edit must mark the view dirty");
    let working = v.working_config_for_test();
    assert!(
        working
            .trace
            .category_enabled(astra_config::runtime_config::TraceCategory::LlmExchanges),
        "the toggled value must land in working config"
    );
}

// ─── bool picker: two options visible, arrow-navigable ──────────────────

/// Reference CLI shows bools as a two-line picker (`› On` / `  Off`)
/// with ↑↓ to move and Enter to confirm. That's the muscle memory we're
/// importing — a single "value: X, press space to flip" line is less
/// discoverable and mis-matches Enum's UX in the same panel.
#[test]
fn bool_editor_renders_both_options_with_marker_on_current() {
    let mut v = make_view();
    v.select_by_id("trace.llm_exchanges"); // default false
    v.handle_key(key(KeyCode::Enter));
    let width = 80u16;
    let h = 10u16;
    let area = Rect::new(0, 0, width, h);
    let mut buf = Buffer::empty(area);
    v.render(area, &mut buf);
    let mut text = String::new();
    for y in 0..area.height {
        for x in 0..area.width {
            text.push_str(buf[(x, y)].symbol());
        }
    }
    // Both options must be on screen.
    assert!(text.contains("On"), "bool editor missing `true`: {text}");
    assert!(text.contains("Off"), "bool editor missing `false`: {text}");
    // The cursor/marker (›) must sit on the *current* value, which is
    // `false` by default here. A trailing space avoids matching a prefix
    // of a future label.
    let marker_on_false = text.contains("› Off");
    assert!(
        marker_on_false,
        "cursor must start on the current value (false), got: {text}"
    );
}

#[test]
fn bool_editor_arrow_key_moves_selection_between_options() {
    let mut v = make_view();
    v.select_by_id("trace.llm_exchanges"); // current false
    v.handle_key(key(KeyCode::Enter));
    // ↓ moves from false to true.
    v.handle_key(key(KeyCode::Down));
    v.handle_key(key(KeyCode::Enter)); // accept
    assert!(!v.has_inner_editor());
    assert!(
        v.working_config_for_test()
            .trace
            .category_enabled(astra_config::runtime_config::TraceCategory::LlmExchanges),
        "Down + Enter must commit the other option (true)"
    );
}

#[test]
fn terminal_color_editor_keeps_invalid_input_local_and_accepts_a_pasted_color() {
    use astra_config::runtime_config::TuiColor;

    let mut view = make_view();
    view.select_by_id("tui.background");
    view.handle_key(key(KeyCode::Enter));
    assert!(view.handle_paste("#invalid"));
    view.handle_key(key(KeyCode::Enter));
    assert!(view.has_inner_editor());
    assert!(!view.is_dirty());

    assert!(view.handle_paste("#263445"));
    view.handle_key(key(KeyCode::Enter));
    assert!(!view.has_inner_editor());
    assert_eq!(
        view.working_config_for_test().tui.background,
        Some(TuiColor::Rgb(38, 52, 69))
    );
}

// ─── Save prompt: navigation + preview ──────────────────────────────────

fn enter_dirty_state(v: &mut ConfigEditView) {
    v.select_by_id("trace.llm_exchanges");
    v.handle_key(key(KeyCode::Enter));
    v.handle_key(ch(' '));
    v.handle_key(key(KeyCode::Enter));
    assert!(v.is_dirty(), "helper failed to dirty the view");
    v.handle_key(key(KeyCode::Esc)); // pops save prompt
    assert!(v.save_prompt_open_for_test(), "save prompt must be open");
}

#[test]
fn save_prompt_arrow_keys_move_selection_and_enter_commits() {
    // ↑↓ must move the highlighted row; Enter commits whichever row
    // is highlighted. Matches the Bool/Enum editor UX — one mental
    // model across the whole panel. Old number/letter shortcuts
    // keep working but are no longer the primary affordance.
    let mut v = make_view();
    enter_dirty_state(&mut v);
    // Default row is "Save to user" (index 0). Move down once to
    // "Save to project" (index 1) and commit with Enter.
    v.handle_key(key(KeyCode::Down));
    v.handle_key(key(KeyCode::Enter));
    assert_eq!(v.pending_action(), ConfigEditAction::SaveToProject);
}

#[test]
fn save_prompt_arrow_wraps_and_enter_saves_to_user_by_default() {
    // Fresh prompt: Enter without moving must save to user (the
    // highest-priority, least-surprising default). No navigation keys
    // at all.
    let mut v = make_view();
    enter_dirty_state(&mut v);
    v.handle_key(key(KeyCode::Enter));
    assert_eq!(v.pending_action(), ConfigEditAction::SaveToUser);
}

#[test]
fn completion_carries_a_typed_config_disposition_not_a_display_token() {
    let mut v = make_view();
    enter_dirty_state(&mut v);
    v.handle_key(ch('d'));

    assert_eq!(
        v.completion().and_then(|completion| completion.result),
        Some(ViewResult::ConfigEdit {
            disposition: ConfigEditDisposition::Discard,
            toml_body: String::new(),
        })
    );
}

#[test]
fn save_prompt_shows_absolute_project_path_not_relative_sugar() {
    // "./.astra/config/runtime.toml" is misleading when the user's
    // shell is somewhere other than the project root. Render must
    // include the actual working directory so the user sees the real
    // destination of a project-scope save.
    let mut v = make_view();
    enter_dirty_state(&mut v);
    let area = Rect::new(0, 0, 120, 12);
    let mut buf = Buffer::empty(area);
    v.render(area, &mut buf);
    let mut text = String::new();
    for y in 0..area.height {
        for x in 0..area.width {
            text.push_str(buf[(x, y)].symbol());
        }
    }
    let cwd = std::env::current_dir().expect("cwd").display().to_string();
    // The cwd is a long path; render truncates. Check a leading
    // component (first 20 chars of cwd) appears AND the filename.
    let lead: String = cwd.chars().take(20).collect();
    assert!(
        text.contains(&lead),
        "save prompt must show the real project path prefix; got: {text}"
    );
    assert!(
        text.contains("runtime.toml"),
        "save prompt must show the target filename: {text}"
    );
}

#[test]
fn save_prompt_has_a_preview_option_that_shows_diff() {
    // Preview answers "what am I about to save?" without committing.
    // The prompt must list it as one of the selectable rows, and
    // activating it must switch the view into a preview mode where
    // the changed fields are visible (id, old → new).
    let mut v = make_view();
    enter_dirty_state(&mut v);
    let area = Rect::new(0, 0, 120, 12);
    let mut buf = Buffer::empty(area);
    v.render(area, &mut buf);
    let mut text = String::new();
    for y in 0..area.height {
        for x in 0..area.width {
            text.push_str(buf[(x, y)].symbol());
        }
    }
    // The prompt row for preview must be on screen before activation.
    assert!(
        text.to_lowercase().contains("preview"),
        "save prompt must advertise a Preview row: {text}"
    );

    // Walk down to the preview row. Layout is:
    //   0 save user
    //   1 save project
    //   2 preview
    //   3 discard
    v.handle_key(key(KeyCode::Down));
    v.handle_key(key(KeyCode::Down));
    v.handle_key(key(KeyCode::Enter));
    assert!(
        v.preview_open_for_test(),
        "Enter on preview row must open the preview mode"
    );

    // Preview must list the changed field with its new value.
    let area = Rect::new(0, 0, 120, 18);
    let mut buf = Buffer::empty(area);
    v.render(area, &mut buf);
    let mut text = String::new();
    for y in 0..area.height {
        for x in 0..area.width {
            text.push_str(buf[(x, y)].symbol());
        }
    }
    assert!(
        text.contains("llm_exchanges"),
        "preview must list the changed field id: {text}"
    );
    assert!(
        text.contains("On"),
        "preview must show the new value: {text}"
    );
}

#[test]
fn save_prompt_preview_esc_returns_to_prompt() {
    let mut v = make_view();
    enter_dirty_state(&mut v);
    v.handle_key(key(KeyCode::Down));
    v.handle_key(key(KeyCode::Down));
    v.handle_key(key(KeyCode::Enter));
    assert!(v.preview_open_for_test());
    v.handle_key(key(KeyCode::Esc));
    assert!(
        !v.preview_open_for_test(),
        "Esc in preview returns to prompt"
    );
    assert!(v.save_prompt_open_for_test(), "save prompt still open");
    assert!(!v.is_complete(), "view not complete yet");
}

#[test]
fn save_prompt_esc_returns_to_edit_without_completing() {
    let mut v = make_view();
    enter_dirty_state(&mut v);

    v.handle_key(key(KeyCode::Esc));

    assert!(
        !v.save_prompt_open_for_test(),
        "Esc from the save prompt should close only the prompt"
    );
    assert_eq!(v.pending_action(), ConfigEditAction::None);
    assert!(v.is_dirty(), "unsaved edits must remain available");
    assert!(!v.is_complete(), "view should return to editing");
}

#[test]
fn save_prompt_numeric_shortcuts_still_work_for_muscle_memory() {
    // The old 1/2/d/Esc shortcuts keep working so existing docs and
    // quick-path users aren't stranded by the new arrow UX.
    let mut v = make_view();
    enter_dirty_state(&mut v);
    v.handle_key(ch('1'));
    assert_eq!(v.pending_action(), ConfigEditAction::SaveToUser);

    let mut v = make_view();
    enter_dirty_state(&mut v);
    v.handle_key(ch('2'));
    assert_eq!(v.pending_action(), ConfigEditAction::SaveToProject);

    let mut v = make_view();
    enter_dirty_state(&mut v);
    v.handle_key(ch('d'));
    assert_eq!(v.pending_action(), ConfigEditAction::Discarded);
}

#[test]
fn bool_editor_space_still_toggles_for_muscle_memory() {
    // Space has been "flip" forever; keep it working so users who
    // trained on the old editor aren't stranded.
    let mut v = make_view();
    v.select_by_id("trace.llm_exchanges"); // current false
    v.handle_key(key(KeyCode::Enter));
    v.handle_key(ch(' '));
    v.handle_key(key(KeyCode::Enter));
    assert!(
        v.working_config_for_test()
            .trace
            .category_enabled(astra_config::runtime_config::TraceCategory::LlmExchanges),
        "space still toggles"
    );
}

#[test]
fn number_edit_round_trips_and_marks_dirty() {
    let mut v = make_view();
    v.select_by_id("memory.retrieval_top_k");
    v.handle_key(key(KeyCode::Enter)); // open number editor
    // Replace initial value with 12
    // (the number editor pre-fills with current; we wipe and retype)
    for _ in 0..10 {
        v.handle_key(key(KeyCode::Backspace));
    }
    for c in "12".chars() {
        v.handle_key(ch(c));
    }
    v.handle_key(key(KeyCode::Enter));
    assert!(!v.has_inner_editor());
    assert!(v.is_dirty());
    assert_eq!(v.working_config_for_test().memory.retrieval_top_k, 12);
}

#[test]
fn fractional_threshold_edit_round_trips_and_marks_dirty() {
    let mut v = make_view();
    v.select_by_id("compression.compression_threshold");
    v.handle_key(key(KeyCode::Enter));

    for _ in 0..8 {
        v.handle_key(key(KeyCode::Backspace));
    }
    for c in "0.85".chars() {
        v.handle_key(ch(c));
    }
    v.handle_key(key(KeyCode::Enter));

    assert!(
        !v.has_inner_editor(),
        "valid fractional threshold should close the number editor"
    );
    assert!(v.is_dirty());
    let actual = v
        .working_config_for_test()
        .compression
        .compression_threshold;
    assert!(
        (actual - 0.85).abs() < f64::EPSILON,
        "fractional threshold should round-trip, got {actual}"
    );
}

#[test]
fn fractional_number_editor_shows_inline_guidance_for_lone_decimal_before_enter() {
    let mut v = make_view();
    v.select_by_id("compression.compression_threshold");
    v.handle_key(key(KeyCode::Enter));

    for _ in 0..8 {
        v.handle_key(key(KeyCode::Backspace));
    }
    v.handle_key(ch('.'));

    let area = Rect::new(0, 0, 90, 8);
    let mut buf = Buffer::empty(area);
    v.render(area, &mut buf);
    let mut text = String::new();
    for y in 0..area.height {
        for x in 0..area.width {
            text.push_str(buf[(x, y)].symbol());
        }
    }

    assert!(
        text.contains("add a digit") && text.contains("0.5"),
        "lone decimal should show friendly inline guidance before Enter, got: {text}"
    );
}

#[test]
fn fractional_number_editor_clears_lone_decimal_guidance_when_value_becomes_valid() {
    let mut v = make_view();
    v.select_by_id("compression.compression_threshold");
    v.handle_key(key(KeyCode::Enter));

    for _ in 0..8 {
        v.handle_key(key(KeyCode::Backspace));
    }
    for c in ".85".chars() {
        v.handle_key(ch(c));
    }

    let area = Rect::new(0, 0, 90, 8);
    let mut buf = Buffer::empty(area);
    v.render(area, &mut buf);
    let mut text = String::new();
    for y in 0..area.height {
        for x in 0..area.width {
            text.push_str(buf[(x, y)].symbol());
        }
    }

    assert!(
        !text.contains("add a digit"),
        "guidance should clear once .85 is a valid number, got: {text}"
    );

    v.handle_key(key(KeyCode::Enter));
    assert!(
        !v.has_inner_editor(),
        "valid fractional shorthand should still save and close the editor"
    );
}

// ─── Esc flow ───────────────────────────────────────────────────────────

#[test]
fn esc_while_child_editor_open_cancels_child_only() {
    let mut v = make_view();
    v.select_by_id("trace.llm_exchanges");
    v.handle_key(key(KeyCode::Enter));
    assert!(v.has_inner_editor());
    v.handle_key(key(KeyCode::Esc));
    assert!(
        !v.has_inner_editor(),
        "Esc in child closes the child, not the parent"
    );
    assert!(
        !v.is_dirty(),
        "cancelled child must not alter working config"
    );
    assert!(!v.is_complete(), "parent view still alive");
}

#[test]
fn esc_on_clean_outer_view_exits_with_no_action() {
    let mut v = make_view();
    v.handle_key(key(KeyCode::Esc));
    assert!(v.is_complete());
    assert_eq!(v.pending_action(), ConfigEditAction::Cancelled);
}

#[test]
fn esc_on_dirty_outer_view_surfaces_save_prompt() {
    let mut v = make_view();
    v.select_by_id("trace.llm_exchanges");
    v.handle_key(key(KeyCode::Enter));
    v.handle_key(ch(' '));
    v.handle_key(key(KeyCode::Enter));
    assert!(v.is_dirty());
    v.handle_key(key(KeyCode::Esc));
    // Dirty exit must NOT silently drop edits. Either the view asks
    // for confirmation via its pending_action, or it completes with a
    // Save* action. Both paths produce a non-None pending_action.
    let action = v.pending_action();
    assert!(
        matches!(
            action,
            ConfigEditAction::PromptingSave | ConfigEditAction::SaveToUser
        ),
        "dirty Esc must prompt to save, got {action:?}"
    );
}

// ─── render doesn't panic on small areas ────────────────────────────────

#[test]
fn render_fits_height_budget_at_reasonable_width() {
    let v = make_view();
    let h = v.desired_height(80);
    assert!(h >= 5, "too short: {h}");
    let area = Rect::new(0, 0, 80, h);
    let mut buf = Buffer::empty(area);
    v.render(area, &mut buf);
    // Spot-check: the list should render at least one setting's id or
    // label somewhere in the buffer.
    let mut text = String::new();
    for y in 0..area.height {
        for x in 0..area.width {
            text.push_str(buf[(x, y)].symbol());
        }
    }
    assert!(
        text.contains("memory") || text.contains("compression") || text.contains("Search"),
        "rendered buffer lacks any catalog content (first 200 chars): {}",
        text.chars().take(200).collect::<String>()
    );
}

#[test]
fn render_at_narrow_width_degrades_gracefully() {
    let v = make_view();
    // 30 cols is tight — the detail pane should collapse, list stays.
    let area = Rect::new(0, 0, 30, v.desired_height(30));
    let mut buf = Buffer::empty(area);
    v.render(area, &mut buf); // must not panic
}

fn render_settings(view: &ConfigEditView, width: u16, height: u16) -> String {
    // Use a nonzero origin, as in a real bottom pane.
    let area = Rect::new(3, 2, width, height);
    let mut buf = Buffer::empty(area);
    view.render(area, &mut buf);
    let mut text = String::new();
    for y in area.y..area.bottom() {
        for x in area.x..area.right() {
            text.push_str(buf[(x, y)].symbol());
        }
        text.push('\n');
    }
    text
}

fn toggle_selected(view: &mut ConfigEditView) {
    for code in [KeyCode::Enter, KeyCode::Char(' '), KeyCode::Enter] {
        view.handle_key(key(code));
    }
}

#[test]
fn filtered_tips_keep_the_pty_path_and_show_when_changes_take_effect() {
    let mut view = make_view();
    assert!(render_settings(&view, 80, 15).contains("Settings · type to filter"));
    assert!(view.handle_paste("tips"));
    for width in [32, 80] {
        let text = render_settings(&view, width, 10);
        assert!(text.contains("› Show terminal tips"), "{text}");
        assert!(text.contains("Immediately on save"), "{text}");
    }
    toggle_selected(&mut view);
    let text = render_settings(&view, 80, 15);
    assert!(
        text.contains("1 changed") && text.contains("On → Off"),
        "{text}"
    );
    view.handle_key(key(KeyCode::Esc));
    let prompt = render_settings(&view, 36, 10);
    for expected in [
        "Save changes?",
        "Save for user",
        "Save for project",
        "runtime.toml",
    ] {
        assert!(prompt.contains(expected), "{prompt}");
    }
    view.handle_key(key(KeyCode::Esc));
    assert_eq!(view.visible_ids(), vec!["tui.show_tips"]);
    toggle_selected(&mut view);
    assert!(!view.is_dirty());
    assert_eq!(
        view.working_config_for_test().tui.show_tips,
        RuntimeConfig::default().tui.show_tips
    );
    view.handle_key(key(KeyCode::Esc));
    assert!(view.is_complete());
}

#[test]
fn confirming_the_current_trace_value_does_not_switch_profiles() {
    let mut view = make_view();
    view.select_by_id("trace.llm_exchanges");
    view.handle_key(key(KeyCode::Enter));
    view.handle_key(key(KeyCode::Enter));
    assert!(!view.is_dirty());
    assert_eq!(
        view.working_config_for_test().trace.profile,
        RuntimeConfig::default().trace.profile
    );
}

#[test]
fn empty_filter_results_can_be_cleared_without_closing_or_losing_changes() {
    let mut view = make_view();
    view.select_by_id("tui.show_tips");
    toggle_selected(&mut view);
    assert!(view.handle_paste("不存在的选项".repeat(16).as_str()));
    let text = render_settings(&view, 30, 6);
    assert!(
        text.contains("No matching settings") && text.contains("Ctrl+U"),
        "{text}"
    );
    view.handle_key(key(KeyCode::Enter));
    assert!(!view.has_inner_editor());
    view.handle_key(KeyEvent::new(KeyCode::Char('u'), KeyModifiers::CONTROL));
    assert!(!view.visible_ids().is_empty());
    assert!(view.is_dirty());
    assert!(view.handle_paste("theme"));
    assert!(render_settings(&view, 32, 6).contains("Next launch"));
}

#[test]
fn compact_editors_keep_the_active_choice_visible_and_consume_pastes() {
    let mut view = make_view();
    view.select_by_id("tui.show_tips");
    view.handle_key(key(KeyCode::Enter));
    assert!(view.handle_paste("/exit"));
    assert!(render_settings(&view, 20, 1).contains("› On"));
    view.handle_key(key(KeyCode::Esc));
    view.select_by_id("tui.theme");
    view.handle_key(key(KeyCode::Enter));
    view.handle_key(key(KeyCode::Up));
    assert!(render_settings(&view, 25, 2).contains("› plain"));
    view.handle_key(key(KeyCode::Esc));
    assert!(!view.is_dirty());
}

#[test]
fn save_prompt_ignores_modified_shortcuts_and_scrolls_the_preview() {
    let mut view = make_view();
    view.select_by_id("compression.preserve_tool_calls");
    toggle_selected(&mut view);
    view.select_by_id("tui.show_tips");
    toggle_selected(&mut view);
    view.handle_key(key(KeyCode::Esc));
    for c in ['d', 'u', 'p', '1', '2'] {
        view.handle_key(KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL));
        assert!(view.save_prompt_open_for_test() && !view.is_complete());
    }
    assert!(view.handle_paste("d"));
    view.handle_key(ch('v'));
    let first = render_settings(&view, 40, 3);
    assert!(first.contains("compression.preserve_tool_calls"), "{first}");
    assert!(!first.contains("tui.show_tips"), "{first}");
    view.handle_key(key(KeyCode::Down));
    let next = render_settings(&view, 40, 3);
    assert!(
        next.contains("tui.show_tips") && next.contains("On → Off"),
        "{next}"
    );
    assert!(view.handle_paste("1"));
    view.handle_key(key(KeyCode::Esc));
    assert!(view.save_prompt_open_for_test());
    view.handle_key(key(KeyCode::Up));
    assert!(render_settings(&view, 32, 2).contains("› [d] Discard changes"));
    view.handle_key(key(KeyCode::Esc));
    assert!(view.is_dirty() && !view.is_complete());
}

fn replace_value(view: &mut ConfigEditView, id: &str, value: &str) {
    view.select_by_id(id);
    view.handle_key(key(KeyCode::Enter));
    assert!(view.handle_paste(value));
    view.handle_key(key(KeyCode::Enter));
    assert!(!view.has_inner_editor());
}

fn finish_save(view: &mut ConfigEditView, scope: char) -> (ConfigEditDisposition, String) {
    view.handle_key(key(KeyCode::Esc));
    view.handle_key(ch(scope));
    let Some(ViewResult::ConfigEdit {
        disposition,
        toml_body,
    }) = view.completion().and_then(|c| c.result)
    else {
        panic!("expected a typed save");
    };
    (disposition, toml_body)
}

#[test]
fn memory_switch_requires_user_save_and_can_be_reenabled() {
    let mut view = make_view();
    view.select_by_id("memory.enabled");
    toggle_selected(&mut view);
    view.handle_key(key(KeyCode::Esc));
    view.handle_key(ch('2'));
    assert!(!view.is_complete());
    view.handle_key(ch('1'));
    let Some(ViewResult::ConfigEdit {
        disposition: ConfigEditDisposition::SaveUser,
        toml_body,
    }) = view.completion().and_then(|c| c.result)
    else {
        panic!("expected user save")
    };
    let config: astra_config::RuntimeConfig = toml::from_str(&toml_body).unwrap();
    assert!(!config.memory.enabled);
    let mut view = ConfigEditView::new(config);
    view.select_by_id("memory.enabled");
    toggle_selected(&mut view);
    let (_, body) = finish_save(&mut view, '1');
    assert!(
        toml::from_str::<RuntimeConfig>(&body)
            .unwrap()
            .memory
            .enabled
    );
}

#[test]
fn compression_edits_survive_default_save_and_reload() {
    use astra_config::runtime_config::CompressionStrategy;
    // Exercise the real file loader without inheriting a project or mutating
    // HOME, the working directory, or the CLI overlay of parallel tests.
    const CHILD: &str = "ASTRA_TEST_CONFIG_COMPRESSION_RELOAD";
    if std::env::var_os(CHILD).is_none() {
        let workspace = tempfile::tempdir().unwrap();
        let state = tempfile::tempdir().unwrap();
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tui::bottom_pane::config_edit_tests::compression_edits_survive_default_save_and_reload", "--nocapture"])
            .env(CHILD, "1")
            .env("ASTRA_LOCAL_STATE_ROOT", state.path())
            .env_remove("ASTRA_COMPRESSION_THRESHOLD")
            .current_dir(workspace.path())
            .output().unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert!(state.path().join("config/runtime.toml").is_file());
        return;
    }

    for (id, value, threshold, turns) in [
        ("compression.compression_threshold", "0.5", 0.5, 3),
        ("compression.preserve_recent_turns", "7", 0.8, 7),
    ] {
        let mut view = make_view();
        replace_value(&mut view, id, value);
        let (disposition, body) = finish_save(&mut view, '1');
        assert_eq!(disposition, ConfigEditDisposition::SaveUser);
        crate::tui::config_edit_router::finalize(disposition, &body).unwrap();
        let loaded = RuntimeConfig::load().compression;
        assert_eq!(loaded.strategy, CompressionStrategy::Custom);
        assert_eq!(loaded.compression_threshold, threshold);
        assert_eq!(loaded.preserve_recent_turns, turns);
    }
}

#[test]
fn reverting_compression_limits_restores_the_preset_with_other_pending_edits() {
    use astra_config::runtime_config::CompressionStrategy;
    let mut view = make_view();
    replace_value(&mut view, "memory.retrieval_top_k", "12");
    replace_value(&mut view, "compression.compression_threshold", "0.5");
    replace_value(&mut view, "compression.preserve_recent_turns", "7");
    replace_value(&mut view, "compression.compression_threshold", "0.8");
    assert_eq!(
        view.working_config_for_test().compression.strategy,
        CompressionStrategy::Custom
    );
    replace_value(&mut view, "compression.preserve_recent_turns", "3");
    let (_, body) = finish_save(&mut view, '2');
    let saved: RuntimeConfig = toml::from_str(&body).unwrap();
    assert_eq!(saved.compression.strategy, CompressionStrategy::Balanced);
    assert_eq!(saved.memory.retrieval_top_k, 12);
}

#[test]
fn reverting_inherited_options_keeps_them_out_of_project_toml() {
    let mut view = make_view();
    replace_value(&mut view, "memory.retrieval_top_k", "12");
    view.select_by_id("tui.show_tips");
    toggle_selected(&mut view);
    toggle_selected(&mut view);
    for id in ["tui.theme", "tui.glyphs", "explain.report_format"] {
        view.select_by_id(id);
        for direction in [KeyCode::Down, KeyCode::Up] {
            view.handle_key(key(KeyCode::Enter));
            view.handle_key(key(direction));
            view.handle_key(key(KeyCode::Enter));
        }
    }
    replace_value(&mut view, "tui.background", "#123456");
    replace_value(&mut view, "tui.background", "auto");
    assert!(render_settings(&view, 80, 15).contains("1 changed"));
    let (disposition, body) = finish_save(&mut view, '2');
    assert_eq!(disposition, ConfigEditDisposition::SaveProject);
    let saved: toml::Value = toml::from_str(&body).unwrap();
    assert_eq!(saved["memory"]["retrieval_top_k"].as_integer(), Some(12));
    for field in ["show_tips", "theme", "glyphs", "background"] {
        assert!(
            saved.get("tui").and_then(|tui| tui.get(field)).is_none(),
            "{field}"
        );
    }
    assert!(
        saved
            .get("explain")
            .and_then(|cfg| cfg.get("report_format"))
            .is_none()
    );
}

#[test]
fn filtered_height_keeps_the_tip_description_and_editor_near_the_footer() {
    let mut view = make_view();
    assert!(view.handle_paste("tips"));
    for width in [42, 80, 120] {
        let height = view.desired_height(width);
        assert!(
            (5..=7).contains(&height),
            "{width} columns requested {height} rows"
        );
        let text = render_settings(&view, width, height);
        assert!(text.contains("Show tips in the input box."), "{text}");
        view.handle_key(key(KeyCode::Enter));
        let height = view.desired_height(width);
        assert!(height <= 7);
        let text = render_settings(&view, width, height);
        assert!(text.contains("› On") && text.contains("Off"), "{text}");
        view.handle_key(key(KeyCode::Esc));
    }
}
