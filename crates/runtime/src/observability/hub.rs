use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use astra_services::session_journal::{JournalEvent, JournalWriter};
use astra_services::session_workspace::{
    ContextTraceBudgetSignal, ContextTraceHistorySignal, ContextTraceMemorySignal,
    ContextTraceSignal, ContextTraceTimingSignal, ContextTraceToolSurface,
};
use serde::{Deserialize, Serialize};

use astra_config::user_profile::{Scenario, UserProfile, UserProfileManager, UserProfileStore};
use astra_core::feedback::{FeedbackSignal, FeedbackSignalStore, SignalType};
use astra_turn_core::context_assembly_trace::ContextAssemblyTrace;

use super::types::*;

pub struct ObservabilityHub {
    /// User profile manager.
    profile_manager: UserProfileManager,

    /// Feedback signal store for observation and SelfModel inputs.
    feedback_signals: FeedbackSignalStore,

    /// Active sessions.
    sessions: RwLock<HashMap<String, Arc<RwLock<ObservabilitySession>>>>,
}

impl Default for ObservabilityHub {
    fn default() -> Self {
        Self::new()
    }
}

impl ObservabilityHub {
    /// Create a new hub with default stores.
    pub fn new() -> Self {
        let profile_store = Arc::new(UserProfileStore::new());
        Self {
            profile_manager: UserProfileManager::new(profile_store),
            feedback_signals: FeedbackSignalStore::new(),
            sessions: RwLock::new(HashMap::new()),
        }
    }

    /// Create a hub with persistent storage.
    pub fn with_storage(storage_root: std::path::PathBuf) -> Self {
        // Legacy cleanup: older versions stored data as a flat file at this path.
        // The new layout expects a directory. Just remove the stale file.
        if storage_root.is_file() {
            let _ = std::fs::remove_file(&storage_root);
        }

        let profile_path = observability_storage_file(&storage_root, "profiles.json");
        let feedback_path = observability_storage_file(&storage_root, "feedback-signals.json");
        let profile_store = Arc::new(UserProfileStore::with_storage(profile_path));
        Self {
            profile_manager: UserProfileManager::new(profile_store),
            feedback_signals: FeedbackSignalStore::with_storage(feedback_path),
            sessions: RwLock::new(HashMap::new()),
        }
    }

    // ─── Session Lifecycle ──────────────────────────────────────────────────

    /// Start a new observability session.
    pub fn start_session(
        &self,
        user_id: &str,
        session_id: &str,
    ) -> Arc<RwLock<ObservabilitySession>> {
        let session = ObservabilitySession::new(user_id, session_id, &self.profile_manager);
        let session = Arc::new(RwLock::new(session));
        self.sessions
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(session_id.to_string(), session.clone());
        session
    }

    /// Get an existing session.
    pub fn get_session(&self, session_id: &str) -> Option<Arc<RwLock<ObservabilitySession>>> {
        self.sessions
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(session_id)
            .cloned()
    }

    /// End a session and collect final metrics.
    pub fn end_session(&self, session_id: &str) -> Option<SessionSummary> {
        let session = self
            .sessions
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(session_id)?;
        let session = astra_core::sync_poison::recover_rwlock_read(&session);

        Some(SessionSummary {
            user_id: session.user_id.clone(),
            session_id: session.session_id.clone(),
            duration_ms: session.duration().as_millis() as u64,
            turns: session.turn_number,
            detected_scenario: session.profile.current_scenario,
            context_traces: session.context_traces.len() as u32,
            fuzzy_match_events: session.fuzzy_match_events.len() as u32,
        })
    }

    // ─── Feedback Recording ─────────────────────────────────────────────────

    /// Record a feedback signal for observation and SelfModel inputs.
    pub fn record_feedback(&self, signal: FeedbackSignal) {
        self.feedback_signals.record(signal);
    }

    fn signal_with_session_context(
        &self,
        session_id: &str,
        signal: FeedbackSignal,
    ) -> FeedbackSignal {
        let fallback = signal.with_context("session_id", serde_json::json!(session_id));
        let Some(session) = self.get_session(session_id) else {
            return fallback;
        };
        let session = astra_core::sync_poison::recover_rwlock_read(&session);
        let attribution = session_signal_attribution(&session);
        with_signal_attribution(fallback, Some(&attribution))
    }

    /// Record task success.
    pub fn record_success(&self, session_id: &str) {
        self.record_feedback(
            self.signal_with_session_context(
                session_id,
                FeedbackSignal::new(SignalType::TaskSuccess),
            ),
        );
    }

    /// Record task failure.
    pub fn record_failure(&self, session_id: &str, reason: &str) {
        self.record_feedback(self.signal_with_session_context(
            session_id,
            FeedbackSignal::new(SignalType::TaskFailure {
                reason: reason.to_string(),
            }),
        ));
    }

    /// Record user retry.
    pub fn record_retry(&self, session_id: &str) {
        self.record_feedback(self.signal_with_session_context(
            session_id,
            FeedbackSignal::new(SignalType::Retry { count: 1 }),
        ));
    }

    /// Record explicit rating.
    pub fn record_rating(&self, session_id: &str, positive: bool) {
        self.record_feedback(self.signal_with_session_context(
            session_id,
            FeedbackSignal::new(SignalType::ThumbsRating { positive }),
        ));
    }

    // ─── Query Observation ──────────────────────────────────────────────────

    /// Observe a user query for non-semantic usage statistics.
    pub fn observe_query(&self, user_id: &str, query: &str) {
        self.profile_manager.observe_query(user_id, query);
    }

    /// Observe a tool call (updates profile stats).
    pub fn observe_tool(&self, user_id: &str, tool_name: &str) {
        self.profile_manager.observe_tool(user_id, tool_name);
    }

    /// Return retained feedback signals from oldest to newest.
    pub fn recent_feedback_signals(&self) -> Vec<FeedbackSignal> {
        self.feedback_signals.recent_signals()
    }

    /// Flush buffered feedback signals to persistent storage.
    pub fn flush_feedback(&self) -> std::io::Result<()> {
        self.feedback_signals.flush()
    }

    /// Get the profile manager.
    pub fn profiles(&self) -> &UserProfileManager {
        &self.profile_manager
    }
}

fn observability_storage_file(root: &std::path::Path, filename: &str) -> std::path::PathBuf {
    root.join(filename)
}

// ─── Session Summary ────────────────────────────────────────────────────────

/// Summary of a completed session.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionSummary {
    pub user_id: String,
    pub session_id: String,
    pub duration_ms: u64,
    pub turns: u32,
    pub detected_scenario: Option<Scenario>,
    pub context_traces: u32,
    pub fuzzy_match_events: u32,
}

const QUICK_FOLLOW_UP_MAX_DELAY_MS: u64 = 20_000;
const LONG_PAUSE_MIN_DELAY_MS: u64 = 300_000;

#[derive(Debug, Clone)]
pub(crate) struct SessionSignalAttribution {
    session_id: String,
    user_id: String,
    turn_number: u32,
    scenario: Option<Scenario>,
}

pub(crate) fn session_signal_attribution(
    session: &ObservabilitySession,
) -> SessionSignalAttribution {
    SessionSignalAttribution {
        session_id: session.session_id.clone(),
        user_id: session.user_id.clone(),
        turn_number: session.turn_number,
        scenario: session.current_scenario(),
    }
}

pub(crate) fn with_signal_attribution(
    mut signal: FeedbackSignal,
    attribution: Option<&SessionSignalAttribution>,
) -> FeedbackSignal {
    let Some(attribution) = attribution else {
        return signal;
    };

    signal.context.insert(
        "session_id".to_string(),
        serde_json::json!(attribution.session_id),
    );
    signal.context.insert(
        "user_id".to_string(),
        serde_json::json!(attribution.user_id),
    );
    signal.context.insert(
        "turn_number".to_string(),
        serde_json::json!(attribution.turn_number),
    );
    if signal.turn_id.is_none() {
        signal.turn_id = Some(format!(
            "{}:turn-{}",
            attribution.session_id, attribution.turn_number
        ));
    }
    if let Some(scenario) = attribution.scenario.as_ref() {
        signal
            .context
            .insert("scenario".to_string(), serde_json::json!(scenario));
    }

    signal
}

// ─── Hook Points ────────────────────────────────────────────────────────────

/// Hook called at the start of each turn.
pub fn on_turn_start(hub: &ObservabilityHub, session_id: &str, user_id: &str, query: &str) {
    // Update query statistics without interpreting the query as intent.
    hub.observe_query(user_id, query);

    // Record query in session
    if let Some(session) = hub.get_session(session_id) {
        let mut session = astra_core::sync_poison::recover_rwlock_write(&session);
        let latest_profile = hub.profiles().get_profile(user_id);
        session.profile.preferences = latest_profile.preferences;
        session.profile.stats = latest_profile.stats;
        session.profile.updated_at = latest_profile.updated_at;
        let behavior = session.observe_query_behavior(query);
        let attribution = session_signal_attribution(&session);

        if let Some(delay_ms) = behavior.delay_since_last_query_ms {
            let signal = if delay_ms <= QUICK_FOLLOW_UP_MAX_DELAY_MS {
                Some(FeedbackSignal::new(SignalType::QuickFollowUp { delay_ms }))
            } else if delay_ms >= LONG_PAUSE_MIN_DELAY_MS {
                Some(FeedbackSignal::new(SignalType::LongPause { delay_ms }))
            } else {
                None
            };
            if let Some(signal) = signal {
                hub.record_feedback(
                    with_signal_attribution(signal, Some(&attribution))
                        .with_context("query_delay_ms", serde_json::json!(delay_ms)),
                );
            }
        }
    }
}

/// Count a turn only when compaction actually freed tokens.
pub fn record_context_savings(
    session: Option<&RwLock<ObservabilitySession>>,
    turn: u32,
    tokens_saved: u64,
) -> bool {
    if tokens_saved == 0 {
        return false;
    }
    if let Some(session) = session {
        astra_core::sync_poison::recover_rwlock_write(session).record_compression(turn);
    }
    true
}

pub fn on_context_assembled(session: &mut ObservabilitySession, trace: ContextAssemblyTrace) {
    session.record_context_trace(trace);
}

pub fn latest_context_trace_signal(session: &ObservabilitySession) -> Option<ContextTraceSignal> {
    let mut signal = context_trace_signal_from_trace(session.context_traces.last()?);
    signal.timing = session
        .turn_timings
        .last()
        .map(|timing| ContextTraceTimingSignal {
            turn: timing.turn,
            context_assembly_ms: timing.context_assembly_ms,
            ttft_ms: timing.ttft_ms,
            llm_total_ms: timing.llm_total_ms,
            tool_execution_ms: timing.tool_execution_ms,
            total_ms: timing.total_ms,
        });

    Some(signal)
}

/// Use one summary for a committed CLI trace, a resumed session and the
/// runtime observability ring. Never copy prompt previews into the workspace.
pub fn context_trace_signal_from_trace(trace: &ContextAssemblyTrace) -> ContextTraceSignal {
    let tool_surface = (!trace.tools.visible_tools.is_empty() || trace.tools.tools_available > 0)
        .then(|| ContextTraceToolSurface {
            tools_available: trace.tools.tools_available,
            visible_tools: trace
                .tools
                .visible_tools
                .iter()
                .map(|tool| tool.tool_name.clone())
                .collect(),
            surface_scope: "latest_round".to_string(),
            latency_ms: trace.tools.surface_latency_ms,
        });
    let prompt = &trace.system_prompt;
    let admitted = prompt.admitted_memories();
    let index = prompt.memory_index;
    let history_results = prompt.memory_history.results;
    let lookups = index.outcome.combine(prompt.compaction_memory.outcome);
    let memory = (lookups.was_attempted()
        || admitted.is_some_and(|notes| !notes.is_empty())
        || history_results > 0
        || !trace.memory.query.trim().is_empty()
        || !trace.memory.memories_selected.is_empty()
        || trace.memory.candidates_considered > 0
        || trace.memory.outcome.was_attempted())
    .then(|| ContextTraceMemorySignal {
        outcome: trace.memory.outcome.combine(lookups),
        prompt_excerpts: admitted.map(<[_]>::len),
        history_results,
        index_reused: index.reused,
        query: trace.memory.query.trim().chars().take(160).collect(),
        candidates_considered: trace.memory.candidates_considered,
        selected_memory_ids: trace
            .memory
            .memories_selected
            .iter()
            .map(|memory| memory.memory_id.clone())
            .collect(),
        total_tokens: trace.memory.total_tokens,
        latency_ms: trace.memory.retrieval_latency_ms,
    });
    let history = trace
        .history
        .as_ref()
        .map(|history| ContextTraceHistorySignal {
            retained_groups: history.turns_retained.len(),
            total_tokens: history.total_tokens,
        });
    let budget = (trace.token_budget.max_tokens > 0 || trace.token_budget.total_used > 0)
        .then_some(ContextTraceBudgetSignal {
            max_tokens: trace.token_budget.max_tokens,
            total_used: trace.token_budget.total_used,
            budget_pressure: trace.token_budget.budget_pressure,
            compression_triggered: trace.token_budget.compression_triggered,
        });
    ContextTraceSignal {
        turn_id: trace.turn_id.clone(),
        captured_at: Some(chrono::DateTime::<chrono::Utc>::from(trace.timestamp).to_rfc3339()),
        tool_surface,
        memory,
        history,
        budget,
        timing: None,
    }
}

/// Hook called after tool execution.
pub fn on_tool_executed(hub: &ObservabilityHub, user_id: &str, tool_name: &str) {
    hub.observe_tool(user_id, tool_name);
}

/// Hook called at turn end.
pub fn on_turn_end(
    _hub: &ObservabilityHub,
    session: &mut ObservabilitySession,
    timing: TurnTiming,
) {
    session.record_turn_timing(timing);
}

// ─── Tests ──────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workspace_memory_summary_tracks_final_delivery_without_copying_content() {
        use astra_turn_core::context_assembly_trace::{MemoryInjection, PromptMemoryLookup};
        let mut trace = ContextAssemblyTrace::default();
        assert!(context_trace_signal_from_trace(&trace).memory.is_none());
        trace.system_prompt.memory_index = PromptMemoryLookup {
            outcome: astra_turn_types::MemoryRetrievalOutcome::Complete,
            available: 3,
            reused: true,
        };
        trace.system_prompt.repository_memories = vec![MemoryInjection::from_excerpt(
            "preference-id",
            "profile",
            "private note",
            0.0,
        )];
        trace.system_prompt.memory_history.results = 2;
        assert_eq!(
            context_trace_signal_from_trace(&trace)
                .memory
                .unwrap()
                .prompt_excerpts,
            None
        );
        trace.system_prompt.memory_admission_recorded = true;
        let signal = context_trace_signal_from_trace(&trace);
        let memory = signal.memory.as_ref().unwrap();
        assert!(memory.index_reused);
        assert_eq!(memory.prompt_excerpts, Some(1));
        assert_eq!(memory.history_results, 2);
        assert!(signal.preview().contains("index reused"));
        assert!(signal.preview().contains("memory tool results in history"));
        let serialized = serde_json::to_string(&signal).unwrap();
        assert!(!serialized.contains("preference-id"));
        assert!(!serialized.contains("private note"));
    }

    #[test]
    fn with_storage_persists_feedback_signals_across_hub_restart() {
        let dir = tempfile::tempdir().unwrap();

        let hub = ObservabilityHub::with_storage(dir.path().to_path_buf());
        hub.record_feedback(FeedbackSignal::new(SignalType::Correction).with_turn("turn-1"));
        // Batch persist defers writes every BATCH_PERSIST_INTERVAL signals;
        // flush before dropping so the signal is visible on reload.
        hub.flush_feedback().expect("flush feedback signals");
        drop(hub);

        let reloaded = ObservabilityHub::with_storage(dir.path().to_path_buf());
        let signals = reloaded.recent_feedback_signals();
        assert_eq!(signals.len(), 1);
        assert_eq!(signals[0].turn_id.as_deref(), Some("turn-1"));
        assert_eq!(signals[0].signal_type, SignalType::Correction);
        assert!(
            dir.path().join("feedback-signals.json").exists(),
            "feedback signals must be stored beside the other observation-plane files"
        );
    }

    #[test]
    fn query_observation_does_not_classify_natural_language_as_reanchor() {
        let hub = ObservabilityHub::new();
        let session = hub.start_session("user-1", "session-1");

        on_turn_start(
            &hub,
            "session-1",
            "user-1",
            "我要的是长久健康运行，不是临时补丁",
        );

        let signals = hub.recent_feedback_signals();
        assert!(signals.is_empty());
        let session = astra_core::sync_poison::recover_rwlock_read(&session);
        assert!(session.user_corrections.is_empty());
    }

    #[test]
    fn observability_storage_files_are_isolated_under_root_directory() {
        let root = std::path::PathBuf::from("/tmp/observability.json");

        assert_eq!(
            observability_storage_file(&root, "profiles.json"),
            root.join("profiles.json")
        );
        assert_ne!(
            observability_storage_file(&root, "profiles.json"),
            observability_storage_file(&root, "feedback-signals.json"),
            "profile and feedback stores must never share the same JSON file"
        );
    }
}
