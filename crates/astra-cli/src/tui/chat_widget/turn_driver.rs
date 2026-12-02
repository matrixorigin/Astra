//! End-to-end harness: drive a full canonical turn through
//! `ChatWidget` and assert on the committed `Vec<Arc<dyn
//! HistoryCell>>` + the rendered scrollback.
//!
//! Modelled after Codex's `chatwidget/tests/history_replay.rs`
//! (§3.5 of the design doc). The point is **turn-level**
//! verification: unit-test coverage proves each cell renders +
//! persists correctly, but only a turn-driver test catches the
//! interactions — e.g. "ToolStarted after AnswerDelta commits
//! the assistant cell before taking the active slot".
//!
//! The harness also renders the full scrollback to a vt100 snapshot
//! so any cross-cell layout regression (spacing, ordering,
//! backtick stripping, accent gutter) is caught as a file-level
//! diff rather than per-cell prose asserts.

#![cfg(test)]

use std::time::Instant;

use ratatui::text::Line;

use super::super::history_cell::HistoryCell;
use super::{AppEvent, ChatWidget, TurnStats, UserEvent, WireEvent};
use crate::tui::render::line_utils::history_cell_lines_for_buffer;
use crate::tui::testing::render::{buffer_to_string, draw_widget};

/// Render the widget's committed history as a single scrollback
/// blob. Uses the same spacing contract as the live TUI so the
/// snapshot catches transcript-density regressions, not just cell
/// content regressions.
fn render_history(w: &ChatWidget, width: u16) -> String {
    let mut all_lines: Vec<Line<'static>> = Vec::new();
    let history = w.history();
    for (idx, cell) in history.iter().enumerate() {
        all_lines.extend(history_cell_lines_for_buffer(cell.as_ref(), width));
        let next = history.get(idx + 1).map(|next| next.as_ref());
        for _ in 0..crate::tui::history_cell::separator_rows_after(cell.as_ref(), next) {
            all_lines.push(Line::default());
        }
    }
    let height = (all_lines.len() as u16).max(1);
    let p =
        ratatui::widgets::Paragraph::new(all_lines).wrap(ratatui::widgets::Wrap { trim: false });
    buffer_to_string(&draw_widget(p, width, height))
}

// ────────────────────────────────────────────────────────────────
// Canonical turn: user → reasoning → tool → answer → summary.
// Covers every cell type + every cross-cell transition.
// ────────────────────────────────────────────────────────────────

#[test]
fn canonical_turn_commits_every_cell_kind_in_order() {
    let mut w = ChatWidget::new("");
    let _ = Instant::now();

    // User kicks off the turn.
    w.handle_event(AppEvent::User(UserEvent::Submit(
        "build the plan and run ls".into(),
    )));

    // Model reasons first.
    w.handle_event(AppEvent::wire(WireEvent::ReasoningDelta {
        model_item_id: None,
        text: "user wants X. ".into(),
    }));
    w.handle_event(AppEvent::wire(WireEvent::ReasoningDelta {
        model_item_id: None,
        text: "I'll do Y.".into(),
    }));
    w.handle_event(AppEvent::wire(WireEvent::ReasoningDone));

    // Tool invocation mid-turn.
    w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
        name: "bash".into(),
        description: "ls /tmp".into(),
        tool_use_id: "tu_drv_1".into(),
        parent_tool_use_id: None,
    }));
    w.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
        name: "bash".into(),
        description: String::new(),
        status: "completed".into(),
        duration_ms: 42,
        output_summary: Some("3 entries".into()),
        output: None,
        tool_use_id: "tu_drv_1".into(),
        parent_tool_use_id: None,
    }));

    // Answer streams in two chunks.
    w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
        model_item_id: None,
        text: "Here is the plan:\n\n".into(),
    }));
    w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
        model_item_id: None,
        text: "- step one\n- step two\n".into(),
    }));

    // Turn ends — widget emits the summary.
    w.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::new(
        TurnStats {
            elapsed_ms: Some(1_500),
            ttft_ms: Some(400),
            tokens_in: Some(220),
            tokens_out: Some(50),
            cache_read_tokens: None,
            cache_creation_tokens: None,
            model_name: None,
            auxiliary_summary: None,
            input_usage_complete: false,
            usage_partial: false,
            tools: 1,
            cumulative_tokens: Some(270),
            cumulative_cost_usd: Some(0.0015),
        },
    ))));

    assert!(w.active_cell().is_none(), "no dangling live cell");
    let kinds: Vec<&'static str> = w
        .history()
        .iter()
        .map(|c| cell_kind_name(c.as_ref()))
        .collect();
    // User → Reasoning → Tool → Assistant → TurnSummary.
    assert_eq!(
        kinds,
        vec!["User", "Reasoning", "Tool", "Assistant", "TurnSummary"],
        "unexpected committed cell order: {kinds:?}"
    );
}

#[test]
fn canonical_turn_snapshots_full_scrollback() {
    // Same shape as above, but pinned to a golden vt100 snapshot
    // so any cross-cell layout regression (spacing, ordering,
    // gutter, backtick strip) surfaces as a file diff.
    let mut w = ChatWidget::new("");

    w.handle_event(AppEvent::User(UserEvent::Submit("run ls".into())));
    w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
        name: "bash".into(),
        description: "ls /tmp".into(),
        tool_use_id: "tu_drv_2".into(),
        parent_tool_use_id: None,
    }));
    w.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
        name: "bash".into(),
        description: String::new(),
        status: "completed".into(),
        duration_ms: 42,
        output_summary: Some("3 entries".into()),
        output: None,
        tool_use_id: "tu_drv_2".into(),
        parent_tool_use_id: None,
    }));
    w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
        model_item_id: None,
        text: "There are 3 files.".into(),
    }));
    w.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::new(
        TurnStats {
            elapsed_ms: Some(1_200),
            ttft_ms: Some(400),
            tokens_in: Some(200),
            tokens_out: Some(40),
            cache_read_tokens: None,
            cache_creation_tokens: None,
            model_name: None,
            auxiliary_summary: None,
            input_usage_complete: false,
            usage_partial: false,
            tools: 1,
            cumulative_tokens: Some(240),
            cumulative_cost_usd: None,
        },
    ))));

    let rendered = render_history(&w, 80);
    for prefix in ["  You  ", "  Astra  "] {
        let time = rendered
            .lines()
            .find_map(|line| line.strip_prefix(prefix))
            .expect("speaker and timestamp");
        chrono::NaiveTime::parse_from_str(time, "%H:%M:%S").expect("readable local time");
    }
    let snapshot = rendered
        .split('\n')
        .map(|line| match line {
            line if line.starts_with("  You  ") => "  You  HH:MM:SS",
            line if line.starts_with("  Astra  ") => "  Astra  HH:MM:SS",
            line => line,
        })
        .collect::<Vec<_>>()
        .join("\n");
    crate::tui::testing::assert_tui_snapshot!("canonical_turn_80", snapshot);
}

#[test]
fn interleaved_reasoning_and_answer_collapses_reasoning_first() {
    // Some providers never emit a clean ReasoningDone — the
    // first AnswerDelta is the boundary. Widget must auto-commit
    // the reasoning cell so scrollback shows: Reasoning ✓,
    // Assistant ✓ (not a single mixed cell).
    let mut w = ChatWidget::new("");
    w.handle_event(AppEvent::User(UserEvent::Submit("hi".into())));
    w.handle_event(AppEvent::wire(WireEvent::ReasoningDelta {
        model_item_id: None,
        text: "some thought".into(),
    }));
    w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
        model_item_id: None,
        text: "answer".into(),
    }));
    w.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::new(
        TurnStats {
            elapsed_ms: Some(500),
            ..Default::default()
        },
    ))));

    let kinds: Vec<&'static str> = w
        .history()
        .iter()
        .map(|c| cell_kind_name(c.as_ref()))
        .collect();
    assert_eq!(
        kinds,
        vec!["User", "Reasoning", "Assistant", "TurnSummary"],
        "reasoning must commit before answer starts: {kinds:?}"
    );
}

#[test]
fn same_item_late_reasoning_preserves_one_continuous_reply() {
    for (reasoning, explicit_done) in [(" ", true), ("late detail", true), ("late detail", false)] {
        let mut w = ChatWidget::new("");
        let item = Some("model-attempt-A".to_owned());
        w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: item.clone(),
            text: "Can I help".into(),
        }));
        w.handle_event(AppEvent::wire(WireEvent::ReasoningDelta {
            model_item_id: item.clone(),
            text: reasoning.into(),
        }));
        if explicit_done {
            w.handle_event(AppEvent::wire(WireEvent::ReasoningDone));
        }
        w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: item,
            text: "?".into(),
        }));
        let live = w.active_cell().unwrap().display_lines(80);
        assert!(
            live.iter()
                .any(|line| line.to_string().contains("Can I help?"))
        );
        w.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));
        let rendered = render_history(&w, 80);
        assert!(rendered.contains("Can I help?"), "{rendered}");
        assert_eq!(rendered.matches("Astra").count(), 1, "{rendered}");
        assert_eq!(rendered.contains("Thought"), !reasoning.trim().is_empty());
        if !reasoning.trim().is_empty() {
            assert!(w.history().iter().any(|cell| matches!(
                cell.to_persist(),
                Some(crate::tui::turn_event::TurnEvent::Thinking { text, duration_ms: None, .. }) if text == reasoning
            )));
        }
    }
}

#[test]
fn alternating_same_item_deltas_collect_all_late_reasoning() {
    let mut widget = ChatWidget::new("");
    let item = Some("attempt-A".to_owned());
    for (answer, reasoning) in [("Can", "check"), (" I", " the result")] {
        widget.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: item.clone(),
            text: answer.into(),
        }));
        widget.handle_event(AppEvent::wire(WireEvent::ReasoningDelta {
            model_item_id: item.clone(),
            text: reasoning.into(),
        }));
        // The SSE dispatcher stops the thinking spinner when answer text resumes.
        widget.handle_event(AppEvent::wire(WireEvent::ReasoningDone));
    }
    widget.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
        model_item_id: item,
        text: " help?".into(),
    }));
    widget.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));
    let history: Vec<_> = widget
        .history()
        .iter()
        .filter_map(|cell| cell.to_persist())
        .collect();
    assert!(
        matches!(history.as_slice(), [
        crate::tui::turn_event::TurnEvent::Thinking {text, ..},
        crate::tui::turn_event::TurnEvent::Assistant {markdown, ..},
        ..
    ] if text == "check the result" && markdown == "Can I help?"),
        "{history:?}"
    );
}

#[test]
fn late_reasoning_does_not_join_answers_across_model_items() {
    for other in [Some("attempt-B"), None, Some("")] {
        let mut w = ChatWidget::new("");
        w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: Some("attempt-A".into()),
            text: "First reply.".into(),
        }));
        w.handle_event(AppEvent::wire(WireEvent::ReasoningDelta {
            model_item_id: other.map(String::from),
            text: "another attempt".into(),
        }));
        w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
            model_item_id: other.map(String::from),
            text: "Second reply.".into(),
        }));
        w.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));
        let rendered = render_history(&w, 80);
        let first = rendered.find("First reply.").unwrap();
        let thought = rendered.find("Thought").unwrap();
        let second = rendered.find("Second reply.").unwrap();
        assert!(first < thought && thought < second, "{rendered}");
    }
}

#[test]
fn tool_start_ends_an_answer_with_pending_same_item_reasoning() {
    let mut w = ChatWidget::new("");
    let item = Some("attempt-A".to_owned());
    w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
        model_item_id: item.clone(),
        text: "Checking files.".into(),
    }));
    w.handle_event(AppEvent::wire(WireEvent::ReasoningDelta {
        model_item_id: item.clone(),
        text: "inspect files".into(),
    }));
    w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
        name: "list_dir".into(),
        description: "List files".into(),
        tool_use_id: "list-1".into(),
        parent_tool_use_id: None,
    }));
    w.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
        name: "list_dir".into(),
        description: "List files".into(),
        status: "completed".into(),
        duration_ms: 1,
        output_summary: Some("hello.txt".into()),
        output: None,
        tool_use_id: "list-1".into(),
        parent_tool_use_id: None,
    }));
    w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
        model_item_id: item,
        text: "Found hello.txt.".into(),
    }));
    w.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));
    let rendered = render_history(&w, 80);
    let mut remaining = rendered.as_str();
    for expected in [
        "Thought",
        "Checking files.",
        "hello.txt",
        "Found hello.txt.",
    ] {
        remaining = remaining.split_once(expected).expect(expected).1;
    }
}

#[test]
fn two_back_to_back_tools_both_commit() {
    // Back-to-back tool calls without an Answer in between —
    // each ToolStarted must commit the previous ToolCell.
    let mut w = ChatWidget::new("");
    w.handle_event(AppEvent::User(UserEvent::Submit("do two things".into())));

    for (i, dur) in [(1u64, 10u64), (2, 20)] {
        let tid = format!("tu_drv_b2b_{i}");
        w.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: format!("t{i}"),
            description: format!("call {i}"),
            tool_use_id: tid.clone(),
            parent_tool_use_id: None,
        }));
        w.handle_event(AppEvent::wire(WireEvent::ToolCompleted {
            name: format!("t{i}"),
            description: String::new(),
            status: "completed".into(),
            duration_ms: dur,
            output_summary: None,
            output: None,
            tool_use_id: tid,
            parent_tool_use_id: None,
        }));
    }

    w.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));
    // user + t1 + t2 + summary
    assert_eq!(w.history().len(), 4);
}

#[test]
fn turn_error_mid_stream_commits_partial_assistant_then_error() {
    let mut w = ChatWidget::new("");
    w.handle_event(AppEvent::User(UserEvent::Submit("hi".into())));
    w.handle_event(AppEvent::wire(WireEvent::AnswerDelta {
        model_item_id: None,
        text: "half an answer".into(),
    }));
    w.handle_event(AppEvent::wire(WireEvent::TurnError("rate limited".into())));

    // User + partial Assistant + SystemError. No summary on
    // error-ended turns.
    let kinds: Vec<&'static str> = w
        .history()
        .iter()
        .map(|c| cell_kind_name(c.as_ref()))
        .collect();
    assert_eq!(kinds, vec!["User", "Assistant", "System"]);
    assert!(w.active_cell().is_none());
}

#[tokio::test]
async fn partial_interruption_keeps_answer_once_and_renders_safe_notice_separately() {
    use crate::cli::chat_stream::StreamEvent;
    use crate::tui::stream_bridge;

    let mut w = ChatWidget::new("");
    w.handle_event(AppEvent::User(UserEvent::Submit("update the file".into())));

    let (tui_tx, mut tui_rx) = stream_bridge::create_channels();
    let (stream_tx, control) = stream_bridge::create_controlled_per_turn_bridge(tui_tx);
    let assistant_text = "The requested file was updated successfully.";
    let user_message = "Execution did not reach a verified terminal state. Progress is saved. Review the saved progress, then continue to reconcile the unfinished work.";

    stream_tx
        .send(StreamEvent::Token {
            model_item_id: None,
            text: assistant_text.into(),
        })
        .await
        .expect("partial assistant text should enter the ordered stream");
    stream_tx
        .send(StreamEvent::AssistantOutputSettled)
        .await
        .expect("assistant settlement should enter the ordered stream");
    stream_tx
        .send(StreamEvent::RunInterrupted {
            user_message: user_message.into(),
        })
        .await
        .expect("interruption notice should enter the ordered stream");
    control.close_and_drain();

    loop {
        let event = tokio::time::timeout(std::time::Duration::from_secs(2), tui_rx.recv())
            .await
            .expect("bridge must drain the interrupted turn")
            .expect("TUI channel remains open");
        let drained = matches!(
            event,
            crate::tui::app_event::TuiAppEvent::TurnProjectionDrained
        );
        if let Some(event) = super::bridge::translate(event, Default::default()) {
            w.handle_event(event);
        }
        if drained {
            break;
        }
    }
    w.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));

    let kinds: Vec<&'static str> = w
        .history()
        .iter()
        .map(|cell| cell_kind_name(cell.as_ref()))
        .collect();
    assert_eq!(kinds, vec!["User", "Assistant", "System", "TurnSummary"]);
    let interruption_notice = w
        .history()
        .iter()
        .find_map(|cell| {
            cell.as_any_ref()
                .downcast_ref::<crate::tui::history_cell::system::SystemCell>()
        })
        .expect("interruption should render as a separate system cell");
    assert_eq!(interruption_notice.message(), user_message);
    let rendered = render_history(&w, 100);
    assert_eq!(rendered.matches(assistant_text).count(), 1);
    assert!(!rendered.contains("persistent unresolved tool outcome"));
}

#[test]
fn notice_only_interruption_renders_once_without_an_assistant_cell() {
    let mut widget = ChatWidget::new("");
    widget.handle_event(AppEvent::User(UserEvent::Submit("inspect the turn".into())));
    let notice = "The model provider is temporarily rate limited. Please wait before retrying.";
    widget.handle_event(AppEvent::wire(WireEvent::RunInterrupted(notice.into())));
    widget.handle_event(AppEvent::wire(WireEvent::TurnComplete(Box::default())));

    let kinds: Vec<_> = widget
        .history()
        .iter()
        .map(|cell| cell_kind_name(cell.as_ref()))
        .collect();
    assert_eq!(kinds, vec!["User", "System", "TurnSummary"]);
    assert_eq!(render_history(&widget, 200).matches(notice).count(), 1);
    assert!(widget.active_cell().is_none());
}

// ── helpers ─────────────────────────────────────────────────────

fn cell_kind_name(c: &dyn HistoryCell) -> &'static str {
    use crate::tui::history_cell::{
        assistant::AssistantCell, reasoning::ReasoningCell, system::SystemCell, tool::ToolCell,
        turn_summary::TurnSummaryCell, user::UserCell,
    };
    let a = c.as_any_ref();
    if a.is::<UserCell>() {
        "User"
    } else if a.is::<AssistantCell>() {
        "Assistant"
    } else if a.is::<ReasoningCell>() {
        "Reasoning"
    } else if a.is::<ToolCell>() {
        "Tool"
    } else if a.is::<SystemCell>() {
        "System"
    } else if a.is::<TurnSummaryCell>() {
        "TurnSummary"
    } else {
        "Other"
    }
}
