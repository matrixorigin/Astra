//! Core types and data structures for the background task view.

use astra_core::work_unit::WorkUnitStatus;
use ratatui::style::Color;

pub(crate) const PAGE_STEP: usize = 8;
pub(crate) const DETAIL_TAIL_LINES: usize = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BackgroundTaskKind {
    Shell,
    LocalAgent,
    CloudSession,
    MainSession,
    Monitor,
}

impl BackgroundTaskKind {
    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            Self::Shell => "shell",
            Self::LocalAgent => "local agent",
            Self::CloudSession => "cloud session",
            Self::MainSession => "main session",
            Self::Monitor => "monitor",
        }
    }
}

pub(crate) type BackgroundTaskStatus = WorkUnitStatus;

pub(crate) trait BackgroundTaskStatusExt {
    fn label(self) -> &'static str;
    fn presentation(self) -> crate::tui::style::StatusKind;
    fn color(self) -> Color;
    fn can_kill(self) -> bool;
    fn empty_output_state(self) -> &'static str;
}

impl BackgroundTaskStatusExt for WorkUnitStatus {
    fn label(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::WaitingForInput => "needs input",
            Self::Interrupted => "interrupted",
            Self::Failed => "failed",
            Self::Running => "running",
            Self::Stopping => "stopping",
            Self::Cancelled => "stopped",
            Self::Completed => "completed",
            Self::CompletedWithIssues => "completed with issues",
            Self::Unavailable => "unavailable",
        }
    }

    fn presentation(self) -> crate::tui::style::StatusKind {
        use crate::tui::style::StatusKind;
        match self {
            Self::Pending | Self::WaitingForInput => StatusKind::Waiting,
            Self::Interrupted => StatusKind::Interrupted,
            Self::Failed => StatusKind::Failure,
            Self::Running | Self::Stopping => StatusKind::Running,
            Self::Cancelled => StatusKind::Cancelled,
            Self::Completed => StatusKind::Success,
            Self::CompletedWithIssues => StatusKind::Warning,
            Self::Unavailable => StatusKind::Unknown,
        }
    }

    fn color(self) -> Color {
        crate::tui::style::status_style(self.presentation())
            .fg
            .unwrap_or(Color::Reset)
    }

    fn can_kill(self) -> bool {
        matches!(self, Self::Running | Self::WaitingForInput)
    }

    fn empty_output_state(self) -> &'static str {
        match self {
            Self::Pending => "Pending · no output yet",
            Self::WaitingForInput => "Waiting for input · no output yet",
            Self::Interrupted => "Interrupted with no output",
            Self::Running => "No output yet · still running",
            Self::Stopping => "Stopping · no output captured yet",
            Self::Completed => "Completed with no output",
            Self::CompletedWithIssues => "Completed with issues and no output",
            Self::Failed => "Failed with no output",
            Self::Cancelled => "Stopped with no output",
            Self::Unavailable => "Unavailable · stale handle or unsupported runner",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LiveControlState {
    Available,
    StaleHandle,
    UnsupportedInMode,
}

impl LiveControlState {
    pub(crate) fn label(self) -> Option<&'static str> {
        match self {
            Self::Available => None,
            Self::StaleHandle => Some("restored snapshot · no live control"),
            Self::UnsupportedInMode => Some("control unavailable in this mode"),
        }
    }

    pub(crate) fn can_stop(self) -> bool {
        matches!(self, Self::Available)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BackgroundTaskFanoutMembership {
    pub group_id: String,
    pub group_title: String,
    pub target_count: usize,
    pub slot_index: usize,
    pub slot_label: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BackgroundTaskNotice {
    OutcomeUnknown,
    CleanupUnconfirmed,
}

impl BackgroundTaskNotice {
    pub(crate) fn compact_label(self) -> &'static str {
        match self {
            Self::OutcomeUnknown => "unknown",
            Self::CleanupUnconfirmed => "cleanup",
        }
    }

    pub(crate) fn detail_label(self) -> &'static str {
        match self {
            Self::OutcomeUnknown => "outcome unknown",
            Self::CleanupUnconfirmed => "cleanup unconfirmed",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BackgroundTaskRow {
    pub id: String,
    pub kind: BackgroundTaskKind,
    pub status: BackgroundTaskStatus,
    /// Projection of the task owner's terminal-delivery and cleanup facts.
    pub needs_attention: bool,
    /// UI-only dismissal; it never acknowledges the model-facing delivery cursor.
    pub dismissed: bool,
    /// Authoritative capability projected by the shell task registry.
    pub dismissible: bool,
    /// Existing task-owner delivery cursor; rendering never acknowledges it.
    pub terminal_unobserved: bool,
    pub outcome_unsettled: bool,
    pub outcome_unknown: bool,
    pub cleanup_unconfirmed: bool,
    pub live_control: LiveControlState,
    pub elapsed_ms: u64,
    pub no_recent_output_ms: Option<u64>,
    pub started_at_ms: Option<u64>,
    pub ended_at_ms: Option<u64>,
    pub title: String,
    pub output_ref: Option<String>,
    pub output_tail: Option<String>,
    /// Local-only paths for a human inspecting withheld interactive output.
    /// Never include these paths in the model-facing task list.
    pub local_capture_paths: Option<(std::path::PathBuf, std::path::PathBuf)>,
    pub output_offset: Option<u64>,
    pub total_bytes: Option<u64>,
    pub total_lines: Option<u64>,
    pub exit_code: Option<i32>,
    pub terminal_reason: Option<String>,
    pub fanout: Option<BackgroundTaskFanoutMembership>,
    /// Whether the work unit has been explicitly detached from its parent.
    /// Foreground fan-in remains observable in this view without pretending
    /// that observation changed lifecycle ownership.
    pub run_in_background: bool,
    pub input_available: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BackgroundTaskRowInit {
    id: String,
    kind: BackgroundTaskKind,
    status: BackgroundTaskStatus,
    elapsed_ms: u64,
    title: String,
    output_ref: Option<String>,
    output_tail: Option<String>,
    total_bytes: Option<u64>,
}

impl BackgroundTaskRowInit {
    pub(crate) fn new(
        id: impl Into<String>,
        kind: BackgroundTaskKind,
        status: impl AsRef<str>,
        elapsed_ms: u64,
        title: impl Into<String>,
    ) -> Self {
        Self {
            id: id.into(),
            kind,
            status: BackgroundTaskStatus::parse(status.as_ref())
                .unwrap_or(BackgroundTaskStatus::Unavailable),
            elapsed_ms,
            title: title.into(),
            output_ref: None,
            output_tail: None,
            total_bytes: None,
        }
    }

    pub(crate) fn with_output(
        mut self,
        output_ref: Option<String>,
        output_tail: Option<String>,
        total_bytes: Option<u64>,
    ) -> Self {
        self.output_ref = output_ref;
        self.output_tail = output_tail;
        self.total_bytes = total_bytes;
        self
    }
}

impl BackgroundTaskRow {
    pub(crate) fn new(init: BackgroundTaskRowInit) -> Self {
        Self {
            id: init.id,
            kind: init.kind,
            status: init.status,
            needs_attention: matches!(
                init.status,
                BackgroundTaskStatus::Failed
                    | BackgroundTaskStatus::Interrupted
                    | BackgroundTaskStatus::CompletedWithIssues
                    | BackgroundTaskStatus::Unavailable
            ),
            dismissed: false,
            dismissible: false,
            terminal_unobserved: false,
            outcome_unsettled: false,
            outcome_unknown: false,
            cleanup_unconfirmed: false,
            live_control: LiveControlState::Available,
            elapsed_ms: init.elapsed_ms,
            no_recent_output_ms: None,
            started_at_ms: None,
            ended_at_ms: None,
            title: init.title,
            output_ref: init.output_ref,
            output_tail: init.output_tail,
            local_capture_paths: None,
            output_offset: None,
            total_bytes: init.total_bytes,
            total_lines: None,
            exit_code: None,
            terminal_reason: None,
            fanout: None,
            run_in_background: true,
            input_available: false,
        }
    }

    pub(crate) fn shell(
        id: impl Into<String>,
        status: BackgroundTaskStatus,
        elapsed_ms: u64,
        title: impl Into<String>,
        output_ref: Option<String>,
        output_tail: Option<String>,
        total_bytes: Option<u64>,
    ) -> Self {
        Self::new(BackgroundTaskRowInit {
            id: id.into(),
            kind: BackgroundTaskKind::Shell,
            status,
            elapsed_ms,
            title: title.into(),
            output_ref,
            output_tail,
            total_bytes,
        })
    }

    pub(crate) fn with_input_available(mut self, available: bool) -> Self {
        self.input_available = available;
        self
    }

    pub(crate) fn with_terminal_attention(
        mut self,
        needs_attention: bool,
        unsettled: bool,
    ) -> Self {
        self.needs_attention = needs_attention;
        self.outcome_unsettled = unsettled;
        self
    }

    pub(crate) fn with_outcome_unknown(mut self, outcome_unknown: bool) -> Self {
        self.outcome_unknown = outcome_unknown;
        self
    }

    pub(crate) fn with_cleanup_unconfirmed(mut self, cleanup_unconfirmed: bool) -> Self {
        self.cleanup_unconfirmed = cleanup_unconfirmed;
        self
    }

    /// A restored terminal result is history, not an active-state warning.
    pub(crate) fn has_stale_nonterminal_status(&self) -> bool {
        self.live_control == LiveControlState::StaleHandle
            && matches!(
                self.status,
                BackgroundTaskStatus::Pending
                    | BackgroundTaskStatus::Running
                    | BackgroundTaskStatus::WaitingForInput
                    | BackgroundTaskStatus::Stopping
                    | BackgroundTaskStatus::Unavailable
            )
    }

    pub(crate) fn notices(&self) -> Vec<BackgroundTaskNotice> {
        let mut notices = Vec::with_capacity(2);
        if self.has_stale_nonterminal_status() {
            return notices;
        }
        if self.outcome_unknown {
            notices.push(BackgroundTaskNotice::OutcomeUnknown);
        }
        if self.cleanup_unconfirmed {
            notices.push(BackgroundTaskNotice::CleanupUnconfirmed);
        }
        notices
    }

    pub(crate) fn with_dismissed(mut self, dismissed: bool) -> Self {
        self.dismissed = dismissed;
        self
    }

    pub(crate) fn with_dismissible(mut self, dismissible: bool) -> Self {
        self.dismissible = dismissible;
        self
    }

    /// The shell registry owns this decision; the view only renders it.
    pub(crate) fn can_dismiss(&self) -> bool {
        self.kind == BackgroundTaskKind::Shell && self.dismissible && !self.dismissed
    }

    pub(crate) fn with_local_capture_paths(
        mut self,
        paths: Option<(std::path::PathBuf, std::path::PathBuf)>,
    ) -> Self {
        self.local_capture_paths = paths;
        self
    }

    pub(crate) fn with_live_control(mut self, live_control: LiveControlState) -> Self {
        self.live_control = live_control;
        self
    }

    pub(crate) fn with_output_stats(
        mut self,
        output_offset: Option<u64>,
        total_lines: Option<u64>,
    ) -> Self {
        self.output_offset = output_offset;
        self.total_lines = total_lines;
        self
    }

    pub(crate) fn with_terminal(
        mut self,
        exit_code: Option<i32>,
        terminal_reason: Option<String>,
    ) -> Self {
        self.exit_code = exit_code;
        self.terminal_reason = terminal_reason;
        self
    }

    pub(crate) fn with_timing(
        mut self,
        started_at_ms: Option<u64>,
        ended_at_ms: Option<u64>,
    ) -> Self {
        self.started_at_ms = started_at_ms;
        self.ended_at_ms = ended_at_ms;
        self
    }

    pub(crate) fn with_no_recent_output(mut self, inactive_ms: Option<u64>) -> Self {
        self.no_recent_output_ms = inactive_ms;
        self
    }

    pub(crate) fn with_fanout(mut self, fanout: BackgroundTaskFanoutMembership) -> Self {
        self.fanout = Some(fanout);
        self
    }

    pub(crate) fn display_priority(&self) -> u8 {
        if matches!(
            self.status,
            BackgroundTaskStatus::Pending
                | BackgroundTaskStatus::Running
                | BackgroundTaskStatus::WaitingForInput
                | BackgroundTaskStatus::Stopping
        ) {
            0
        } else if self.needs_attention || self.outcome_unsettled || self.terminal_unobserved {
            1
        } else {
            2
        }
    }

    pub(crate) fn with_run_in_background(mut self, run_in_background: bool) -> Self {
        self.run_in_background = run_in_background;
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    List,
    Detail,
}

pub(crate) fn sort_rows(mut rows: Vec<BackgroundTaskRow>) -> Vec<BackgroundTaskRow> {
    use std::cmp::Reverse;

    // One rank/time anchor keeps each fanout contiguous. Clock ticks do not
    // change these keys; newly actionable work and newer history do.
    let key = |row: &BackgroundTaskRow| {
        (
            row.display_priority(),
            Reverse(row.ended_at_ms.or(row.started_at_ms).unwrap_or(0)),
        )
    };
    let mut groups = std::collections::HashMap::new();
    for row in &rows {
        if let Some(fanout) = &row.fanout {
            let rank = key(row);
            groups
                .entry(fanout.group_id.clone())
                .and_modify(|current: &mut (u8, Reverse<u64>)| *current = (*current).min(rank))
                .or_insert(rank);
        }
    }
    rows.sort_by_cached_key(|row| {
        let (rank, identity, slot) = match &row.fanout {
            Some(fanout) => (
                groups[&fanout.group_id],
                format!("fanout:{}", fanout.group_id),
                fanout.slot_index,
            ),
            None => (key(row), format!("task:{}", row.id), 0),
        };
        (rank, identity, slot, row.id.clone())
    });
    rows
}

pub(crate) fn format_elapsed(ms: u64) -> String {
    if ms < 1000 {
        format!("{ms}ms")
    } else if ms < 60_000 {
        format!("{:.1}s", ms as f64 / 1000.0)
    } else if ms < 3_600_000 {
        let mins = ms / 60_000;
        let secs = (ms % 60_000) / 1000;
        format!("{mins}m{secs:02}s")
    } else if ms < 86_400_000 {
        let hours = ms / 3_600_000;
        let minutes = (ms % 3_600_000) / 60_000;
        format!("{hours}h{minutes:02}m")
    } else {
        let days = ms / 86_400_000;
        let hours = (ms % 86_400_000) / 3_600_000;
        format!("{days}d{hours:02}h")
    }
}

pub(crate) fn format_timestamp_ms(ms: u64) -> String {
    let Ok(ms) = i64::try_from(ms) else {
        return format!("{ms}ms");
    };
    chrono::DateTime::<chrono::Utc>::from_timestamp_millis(ms)
        .map(|dt| dt.format("%Y-%m-%d %H:%M:%SZ").to_string())
        .unwrap_or_else(|| format!("{ms}ms"))
}

pub(crate) fn pluralize_with_count(count: usize, singular: &str, plural: &str) -> String {
    if count == 1 {
        format!("1 {singular}")
    } else {
        format!("{count} {plural}")
    }
}
