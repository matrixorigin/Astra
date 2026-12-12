//! Pure read-only `Timeline` model.

use std::sync::Arc;

/// Detail record for one tool call within a turn (mirrors journal's `ToolCallRecord`).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ToolCallDetail {
    pub name: String,
    pub ok: bool,
    pub ms: Option<u64>,
    pub error: Option<String>,
    pub input_bytes: Option<u32>,
    pub output_bytes: Option<u32>,
    pub args_preview: Option<String>,
    pub start_offset_ms: Option<u64>,
    pub parallel: Option<bool>,
    pub round: Option<u32>,
}

/// A single turn's worth of journal metadata rendered in the timeline.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TimelineTurn {
    pub turn: u32,
    pub started_at: String,
    pub duration_ms: Option<u64>,
    pub model: Option<String>,
    pub tokens_in: Option<u64>,
    pub tokens_out: Option<u64>,
    pub tool_count: Option<u32>,
    pub user_preview: Option<String>,
    pub assistant_preview: Option<String>,
    pub error: Option<String>,
    /// Cumulative total tokens in (including this turn).
    pub cumulative_tokens_in: u64,
    /// Cumulative total tokens out (including this turn).
    pub cumulative_tokens_out: u64,
    // ── Trace detail (populated from journal observability fields) ──
    pub ttft_ms: Option<u64>,
    pub context_ms: Option<u64>,
    pub memoria_ms: Option<u64>,
    pub llm_rounds: Option<u32>,
    pub selected_skills: Option<Vec<String>>,
    pub total_tool_ms: Option<u64>,
    pub total_llm_ms: Option<u64>,
    pub tool_calls: Vec<ToolCallDetail>,
    pub user_inputs: Vec<String>,
    pub assistant_output: Option<String>,
}

impl TimelineTurn {
    pub fn is_error(&self) -> bool {
        self.error.is_some()
    }
}

/// IO abstraction — tests inject [`StaticTurnSource`], production
/// uses `JournalTurnSource` (see `impl` below).
pub(crate) trait TurnSource: std::fmt::Debug + Send + Sync {
    fn load(&self, session_id: &str) -> Result<Vec<TimelineTurn>, String>;
}

// ── Journal-backed source (production) ────────────────────────────

const PREVIEW_CHARS: usize = 80;

fn preview(text: &str) -> Option<String> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    Some(trimmed.chars().take(PREVIEW_CHARS).collect())
}

#[derive(Debug, Default, Clone)]
pub(crate) struct JournalTurnSource;

impl JournalTurnSource {
    pub fn new() -> Self {
        Self
    }
}

impl TurnSource for JournalTurnSource {
    fn load(&self, session_id: &str) -> Result<Vec<TimelineTurn>, String> {
        use astra_services::session_journal::{JournalEventType, read_journal};
        let events = read_journal(session_id)
            .map_err(|error| format!("failed to read session journal for {session_id}: {error}"))?;
        Ok(events
            .into_iter()
            .filter(|e| {
                matches!(
                    e.event_type,
                    JournalEventType::Turn | JournalEventType::TurnError
                )
            })
            .filter_map(|e| {
                let tool_calls = e
                    .tool_calls
                    .as_ref()
                    .map(|calls| {
                        calls
                            .iter()
                            .map(|tc| ToolCallDetail {
                                name: tc.name.clone(),
                                ok: tc.ok,
                                ms: (tc.was_executed() && !tc.outcome_is_unknown())
                                    .then_some(tc.ms),
                                error: tc.error.clone(),
                                input_bytes: tc.input_bytes,
                                output_bytes: tc.output_bytes,
                                args_preview: tc.args_preview.clone(),
                                start_offset_ms: (tc.was_executed() && !tc.outcome_is_unknown())
                                    .then_some(tc.start_offset_ms)
                                    .flatten(),
                                parallel: tc.parallel,
                                round: tc.round,
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let user_inputs = crate::cli::journal_digest::display_user_inputs(&e);
                let user_preview = (!user_inputs.is_empty()).then(|| {
                    crate::cli::journal_digest::user_input_preview(&user_inputs, PREVIEW_CHARS)
                });
                Some(TimelineTurn {
                    turn: e.turn?,
                    started_at: e.ts.clone(),
                    duration_ms: e.duration_ms,
                    model: e.model.clone(),
                    tokens_in: e.tokens_in,
                    tokens_out: e.tokens_out,
                    tool_count: e.tool_count,
                    user_preview,
                    assistant_preview: e.assistant_output.as_deref().and_then(preview),
                    error: e.error.clone(),
                    cumulative_tokens_in: 0,
                    cumulative_tokens_out: 0,
                    ttft_ms: e.ttft_ms,
                    context_ms: e.context_ms,
                    memoria_ms: e.memoria_ms,
                    llm_rounds: e.llm_rounds,
                    selected_skills: e.selected_skills.clone(),
                    total_tool_ms: e.total_tool_ms,
                    total_llm_ms: e.total_llm_ms,
                    tool_calls,
                    user_inputs,
                    assistant_output: e.assistant_output.clone(),
                })
            })
            .collect())
    }
}

// ── Static source for tests ───────────────────────────────────────

#[derive(Debug, Clone)]
pub(crate) struct StaticTurnSource {
    pub turns: Vec<TimelineTurn>,
}

impl StaticTurnSource {
    pub fn new(turns: Vec<TimelineTurn>) -> Self {
        Self { turns }
    }
}

impl TurnSource for StaticTurnSource {
    fn load(&self, _session_id: &str) -> Result<Vec<TimelineTurn>, String> {
        Ok(self.turns.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::JournalTurnSource;
    use super::TurnSource;
    use astra_services::session_journal::{self, JournalDirGuard, JournalEvent, JournalWriter};
    use tempfile::tempdir;

    // `#[serial]` because `JournalDirGuard` is thread-local but
    // `JournalWriter` resolves the sessions dir under nextest's
    // shared thread pool — under heavy parallelism the writer can
    // observe a sibling test's HOME / cwd state if both run on the
    // same OS thread before the guard establishes the override.
    // Forcing serial execution removes the cross-test contention.
    #[test]
    #[serial_test::serial]
    fn journal_source_propagates_context_time() {
        let dir = tempdir().expect("tempdir");
        let sessions_dir = dir.path().join("sessions");
        std::fs::create_dir_all(&sessions_dir).expect("sessions dir");
        let _guard = JournalDirGuard::new(&sessions_dir);
        let writer = JournalWriter::new("sess-timeline").expect("writer");

        writer
            .append(
                &JournalEvent::turn(
                    Some("sess-timeline"),
                    1,
                    Some("sonnet-4.6"),
                    "inspect timeline",
                    "done",
                    0,
                    120,
                    40,
                    500,
                )
                .with_context_time(Some(91)),
            )
            .expect("append turn");

        let turns = JournalTurnSource::new().load("sess-timeline").unwrap();
        assert_eq!(turns.len(), 1);
        assert_eq!(turns[0].context_ms, Some(91));
    }

    #[test]
    #[serial_test::serial]
    fn journal_source_surfaces_unreadable_journal() {
        let dir = tempdir().expect("tempdir");
        let sessions_dir = dir.path().join("sessions");
        std::fs::create_dir_all(&sessions_dir).expect("sessions dir");
        let _guard = JournalDirGuard::new(&sessions_dir);
        std::fs::create_dir_all(session_journal::journal_file_path("sess-timeline"))
            .expect("bad journal path");

        let error = JournalTurnSource::new()
            .load("sess-timeline")
            .expect_err("directory journal path should surface an error");

        assert!(error.contains("failed to read session journal"), "{error}");
    }
}

// ── Timeline engine ───────────────────────────────────────────────

pub(crate) struct Timeline {
    source: Arc<dyn TurnSource>,
    turns: Vec<TimelineTurn>,
    load_error: Option<String>,
    selected: usize,
    drill_scroll: Option<std::cell::Cell<u16>>,
}

impl std::fmt::Debug for Timeline {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Timeline")
            .field("turns_len", &self.turns.len())
            .field("load_error", &self.load_error)
            .field("selected", &self.selected)
            .finish()
    }
}

impl Timeline {
    pub fn new<S: TurnSource + 'static>(source: S, session_id: &str) -> Self {
        Self::from_arc(Arc::new(source), session_id)
    }

    pub fn from_arc(source: Arc<dyn TurnSource>, session_id: &str) -> Self {
        let (mut turns, load_error) = match source.load(session_id) {
            Ok(turns) => (turns, None),
            Err(error) => (Vec::new(), Some(error)),
        };
        // Running totals for cumulative views.
        let mut cum_in = 0u64;
        let mut cum_out = 0u64;
        for t in turns.iter_mut() {
            cum_in = cum_in.saturating_add(t.tokens_in.unwrap_or(0));
            cum_out = cum_out.saturating_add(t.tokens_out.unwrap_or(0));
            t.cumulative_tokens_in = cum_in;
            t.cumulative_tokens_out = cum_out;
        }
        Self {
            source,
            turns,
            load_error,
            selected: 0,
            drill_scroll: None,
        }
    }

    pub fn total(&self) -> usize {
        self.turns.len()
    }

    pub fn is_empty(&self) -> bool {
        self.turns.is_empty()
    }

    pub fn load_error(&self) -> Option<&str> {
        self.load_error.as_deref()
    }

    pub fn turns(&self) -> &[TimelineTurn] {
        &self.turns
    }

    pub fn selected(&self) -> Option<usize> {
        if self.turns.is_empty() {
            None
        } else {
            Some(self.selected)
        }
    }

    pub fn selected_turn(&self) -> Option<&TimelineTurn> {
        self.turns.get(self.selected)
    }

    pub fn move_up(&mut self) {
        if self.turns.is_empty() {
            return;
        }
        self.selected = if self.selected == 0 {
            self.turns.len() - 1
        } else {
            self.selected - 1
        };
    }

    pub fn move_down(&mut self) {
        if self.turns.is_empty() {
            return;
        }
        self.selected = (self.selected + 1) % self.turns.len();
    }

    pub fn is_drilled(&self) -> bool {
        self.drill_scroll.is_some()
    }

    pub fn enter_drill(&mut self) {
        if !self.turns.is_empty() {
            self.drill_scroll = Some(std::cell::Cell::new(0));
        }
    }

    pub fn scroll_drill(&mut self, delta: i16) {
        if let Some(offset) = &self.drill_scroll {
            offset.set(offset.get().saturating_add_signed(delta));
        }
    }

    pub fn drill_offset(&self, max: u16) -> u16 {
        let Some(offset) = &self.drill_scroll else {
            return 0;
        };
        offset.set(offset.get().min(max));
        offset.get()
    }

    pub fn exit_drill(&mut self) {
        self.drill_scroll = None;
    }

    pub fn grand_total_tokens_in(&self) -> u64 {
        self.turns
            .last()
            .map(|t| t.cumulative_tokens_in)
            .unwrap_or(0)
    }

    pub fn grand_total_tokens_out(&self) -> u64 {
        self.turns
            .last()
            .map(|t| t.cumulative_tokens_out)
            .unwrap_or(0)
    }
}
