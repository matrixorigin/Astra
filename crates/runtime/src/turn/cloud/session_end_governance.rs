//! Session-end governance — cleanup + episode persistence + reflection.
//!
//! At session end we:
//!
//! 1. **Read the final canonical session snapshot** while it still exists.
//! 2. **Write an `episodic` memory** summarising goals, outcomes, corrections,
//!    learnings, and structured [`SessionFacts`] (deterministic, no LLM call).
//! 3. **Purge working memory** tied to the session only after the snapshot read
//!    succeeds and any required episode is durable.
//! 4. **Request reflection candidates** and persist optional semantic scenes.
//!    Reflection is best-effort and does not control consolidation cooldown.
//!
//! Governance is best-effort. A failed snapshot read stops subsequent work;
//! a failed episode write retains working memory while reflection may proceed.

use astra_turn_types::session_facts::SessionFacts;

use crate::session_memory::runner::SessionNarrative;

/// Build the episodic summary content for a finished session. Pure
/// function — deterministic, no LLM call. ~200-500 chars.
///
/// Shape (matches the category layout in `astra_prompts::memory_types`):
/// ```text
/// [episode] turn=N, ~Kt tokens
/// Files touched: <k1>, <k2>, ...
/// Tools: <n1>:ok, <n2>:fail, ...
/// Errors: <last_error>
/// ```
pub fn build_episode_overview(facts: &SessionFacts) -> Option<String> {
    build_episode_overview_with_narrative(facts, None)
}

/// Build a cross-session episode from the final working snapshot plus
/// deterministic runtime facts. Working state answers "where were we?";
/// episodes answer "what happened and what is worth reconstructing later?".
/// Keeping the conversion deterministic prevents a second summarizer from
/// inventing long-term facts at the most durable boundary.
pub fn build_episode_overview_with_narrative(
    facts: &SessionFacts,
    narrative: Option<&SessionNarrative>,
) -> Option<String> {
    // Skip trivial sessions (nothing happened worth remembering).
    if facts.active_files.is_empty()
        && facts.recent_tool_calls.is_empty()
        && facts.error_state.total_errors == 0
        && narrative.is_none_or(session_narrative_is_empty)
    {
        return None;
    }

    let mut s = String::with_capacity(512);
    if let Some(narrative) = narrative {
        let goal = if !narrative.task_spec.trim().is_empty() {
            narrative.task_spec.as_str()
        } else {
            narrative.session_title.as_str()
        };
        push_episode_scalar(&mut s, "Goal", goal, 320);
        push_episode_items(&mut s, "Outcome/state", &narrative.current_state, 3, 220);
        push_episode_items(&mut s, "Open loops", &narrative.pending_todos, 3, 180);
        push_episode_items(&mut s, "Corrections", &narrative.corrections, 3, 220);
        push_episode_items(&mut s, "Learnings", &narrative.learnings, 3, 220);
    }
    s.push_str(&format!(
        "Runtime: turn={}, ~{}K tokens\n",
        facts.turn,
        facts.estimated_tokens / 1000
    ));

    // Files (most recent last — keep final FILES_CAP for brevity).
    // When truncating, append `(+N more)` so the reader knows the list
    // is abbreviated — silent truncation makes the episode look
    // complete when it isn't.
    const FILES_CAP: usize = 8;
    if !facts.active_files.is_empty() {
        let total = facts.active_files.len();
        let recent: Vec<&str> = facts
            .active_files
            .iter()
            .rev()
            .take(FILES_CAP)
            .map(|f| f.path.as_str())
            .collect();
        s.push_str("Files: ");
        s.push_str(&recent.iter().rev().copied().collect::<Vec<_>>().join(", "));
        if total > FILES_CAP {
            s.push_str(&format!(" (+{} more)", total - FILES_CAP));
        }
        s.push('\n');
    }

    // Tools: a compact ok/fail tally by name.
    const TOOLS_CAP: usize = 6;
    if !facts.recent_tool_calls.is_empty() {
        use std::collections::BTreeMap;
        let mut by_name: BTreeMap<&str, (u32, u32)> = BTreeMap::new();
        for tc in &facts.recent_tool_calls {
            let e = by_name.entry(tc.name.as_str()).or_insert((0, 0));
            if tc.ok {
                e.0 += 1;
            } else {
                e.1 += 1;
            }
        }
        let total = by_name.len();
        let parts: Vec<String> = by_name
            .iter()
            .take(TOOLS_CAP)
            .map(|(name, (ok, fail))| match (*ok, *fail) {
                (o, 0) => format!("{name}:{o}ok"),
                (0, f) => format!("{name}:{f}fail"),
                (o, f) => format!("{name}:{o}ok/{f}fail"),
            })
            .collect();
        if !parts.is_empty() {
            s.push_str("Tools: ");
            s.push_str(&parts.join(", "));
            if total > TOOLS_CAP {
                s.push_str(&format!(" (+{} more)", total - TOOLS_CAP));
            }
            s.push('\n');
        }
    }

    // Errors (last one is the most informative; cap at 120 chars).
    if facts.error_state.total_errors > 0
        && let Some(err) = &facts.error_state.last_error
    {
        let err_snip: String = err.chars().take(120).collect();
        s.push_str("Last error: ");
        s.push_str(&err_snip);
        s.push('\n');
    }

    if s.trim().is_empty() { None } else { Some(s) }
}

fn session_narrative_is_empty(narrative: &SessionNarrative) -> bool {
    narrative.session_title.trim().is_empty()
        && narrative.task_spec.trim().is_empty()
        && narrative.current_state.is_empty()
        && narrative.active_goals.is_empty()
        && narrative.pending_todos.is_empty()
        && narrative.corrections.is_empty()
        && narrative.learnings.is_empty()
}

fn push_episode_scalar(out: &mut String, label: &str, value: &str, char_cap: usize) {
    let value = value.split_whitespace().collect::<Vec<_>>().join(" ");
    if value.is_empty() {
        return;
    }
    let value = value.chars().take(char_cap).collect::<String>();
    out.push_str(label);
    out.push_str(": ");
    out.push_str(&value);
    out.push('\n');
}

fn push_episode_items(
    out: &mut String,
    label: &str,
    items: &[String],
    item_cap: usize,
    char_cap: usize,
) {
    let items = items
        .iter()
        .filter_map(|item| {
            let item = item.split_whitespace().collect::<Vec<_>>().join(" ");
            (!item.is_empty()).then(|| item.chars().take(char_cap).collect::<String>())
        })
        .take(item_cap)
        .collect::<Vec<_>>();
    if items.is_empty() {
        return;
    }
    out.push_str(label);
    out.push_str(": ");
    out.push_str(&items.join("; "));
    out.push('\n');
}

/// Full session-end governance:
///
/// 1. Read the final working snapshot and persist a deterministic episode.
/// 2. Purge session-scoped working memory after consolidation input is read.
/// 3. Trigger Memoria reflection (cooldown-respecting).
pub async fn run_session_end_governance(
    facts: &SessionFacts,
    session_id: &str,
    client: &dyn super::memoria_compact::MemoriaPort,
) -> Result<SessionEndReport, String> {
    if client.schedule_session_finalization(session_id).await? {
        return Ok(SessionEndReport {
            scheduled: true,
            ..Default::default()
        });
    }
    if !client.admits_operation(true).await? {
        return Ok(SessionEndReport::default());
    }
    let mut report = SessionEndReport::default();

    // Read before purge: the canonical narrative is the most valuable
    // consolidation input and working-memory cleanup must not destroy it.
    let snapshot =
        crate::session_memory::runner::load_current_session_memory_snapshot(client, session_id)
            .await
            .map_err(|error| format!("session-end snapshot retrieval failed: {error}"))?;

    // ── 1. Persist episodic summary ────────────────────────────────
    let mut safe_to_purge_working = true;
    if let Some(overview) =
        build_episode_overview_with_narrative(facts, snapshot.as_ref().map(|s| &s.narrative))
    {
        let episode_receipt =
            client
                .store_episode(session_id, &overview)
                .await
                .and_then(|memory_id| {
                    astra_memoria::validate_memory_id(&memory_id)?;
                    Ok(memory_id)
                });
        match episode_receipt {
            Ok(memory_id) => {
                report.episode_memory_id = Some(memory_id);
                report.episode_chars = overview.chars().count();
                tracing::debug!(
                    session_id,
                    episode_chars = report.episode_chars,
                    "session-end episode stored"
                );
            }
            Err(e) => {
                safe_to_purge_working = false;
                report.working_retained_due_to_episode_failure = true;
                tracing::warn!(
                    session_id,
                    error = %e,
                    "session-end episode persistence failed; retaining working memory"
                );
            }
        }
    }

    // ── 2. Purge working memory ────────────────────────────────────
    if safe_to_purge_working {
        match client.purge_working(session_id).await {
            Ok(n) => {
                report.working_purged = n;
                tracing::debug!(
                    session_id,
                    working_memories_purged = n,
                    "session-end working memory processed"
                );
            }
            Err(e) => {
                report.working_purge_failed = true;
                tracing::warn!(
                    session_id,
                    error = %e,
                    "session-end working-memory purge failed"
                );
            }
        }
    } else {
        tracing::warn!(
            session_id,
            "session-end retained working memory because episode persistence failed"
        );
    }

    // ── 3. Reflect + forward-feed scene candidates ─────────────────
    //
    // Reflect in `candidates` mode returns a list of scene clusters the
    // backend has grouped but not synthesized into scene nodes (the v1
    // LLM path requires a backend-side LLM_API_KEY that often isn't
    // configured). We forward-feed those clusters as typed semantic
    // memories ourselves so query-relevant recall can surface them later.
    // Without this step `reflect`
    // runs, produces output, and the output is silently discarded.
    match client.reflect_session(session_id, false).await {
        Ok(summary) => {
            report.reflect_candidates = summary.candidates;
            report.reflect_synthesized = summary.synthesized;
            for cand in &summary.candidate_payloads {
                let scene_receipt = client
                    .store_scene(session_id, &cand.signal, &cand.summary)
                    .await
                    .and_then(|memory_id| {
                        astra_memoria::validate_memory_id(&memory_id)?;
                        Ok(memory_id)
                    });
                match scene_receipt {
                    Ok(_) => {
                        report.scenes_stored += 1;
                    }
                    Err(e) => {
                        report.scene_persist_failures += 1;
                        tracing::warn!(
                            session_id,
                            error = %e,
                            "session-end scene persistence failed"
                        );
                    }
                }
            }
        }
        Err(e) => {
            report.reflection_failed = true;
            // Reflection is optional. Preserve diagnostics without making a
            // later close replay already completed episode/purge stages.
            tracing::debug!(
                session_id,
                error = %e,
                "session-end reflection skipped or failed"
            );
        }
    }

    Ok(report)
}

/// Report from session-end governance.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct SessionEndReport {
    pub scheduled: bool,
    pub working_purged: u64,
    /// The episode was safe (or unnecessary), but working-memory purge failed.
    pub working_purge_failed: bool,
    /// True when an episode was worth writing but failed to persist, so the
    /// working snapshot was intentionally retained for a future retry.
    pub working_retained_due_to_episode_failure: bool,
    /// Memoria memory_id of the persisted episode, if any.
    pub episode_memory_id: Option<String>,
    /// Characters written to the episode content (0 = no episode stored).
    pub episode_chars: usize,
    /// Number of scene / cluster candidates produced by reflect.
    pub reflect_candidates: u64,
    /// Whether reflect synthesized new scene nodes (v2 only).
    pub reflect_synthesized: bool,
    /// Number of typed semantic memories the client forward-fed from
    /// reflect candidates into the store for later query-relevant recall.
    pub scenes_stored: usize,
    /// Scene candidates that could not be persisted after reflection.
    pub scene_persist_failures: usize,
    /// Optional reflection failed; this does not invalidate durable consolidation.
    pub reflection_failed: bool,
}

impl SessionEndReport {
    /// Only required episode persistence and working cleanup govern the success
    /// cooldown. Repeating those destructive stages to retry optional reflection
    /// or scene synthesis would replay already completed consolidation.
    pub fn consolidation_complete(&self) -> bool {
        !self.scheduled
            && !self.working_purge_failed
            && !self.working_retained_due_to_episode_failure
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use astra_turn_types::session_facts::{ErrorFact, FileEntry, ToolFact};

    #[test]
    fn episode_overview_none_for_trivial_session() {
        let facts = SessionFacts {
            turn: 2,
            estimated_tokens: 2_000,
            ..Default::default()
        };
        assert!(build_episode_overview(&facts).is_none());
    }

    #[test]
    fn episode_overview_captures_files_tools_errors() {
        let facts = SessionFacts {
            active_files: vec![
                FileEntry {
                    path: "src/main.rs".into(),
                    last_action: "read".into(),
                    turn: 1,
                },
                FileEntry {
                    path: "src/lib.rs".into(),
                    last_action: "write".into(),
                    turn: 2,
                },
            ],
            recent_tool_calls: vec![
                ToolFact {
                    name: "read_file".into(),
                    ok: true,
                    turn: 1,
                },
                ToolFact {
                    name: "read_file".into(),
                    ok: true,
                    turn: 2,
                },
                ToolFact {
                    name: "bash".into(),
                    ok: false,
                    turn: 3,
                },
            ],
            error_state: ErrorFact {
                total_errors: 1,
                last_error: Some("cargo build failed: missing dep".into()),
                last_error_turn: Some(3),
            },
            turn: 3,
            estimated_tokens: 12_000,
            blocked_tools: vec![],
        };
        let overview = build_episode_overview(&facts).expect("non-trivial session");
        assert!(overview.starts_with("Runtime:"));
        assert!(overview.contains("turn=3"));
        assert!(overview.contains("~12K tokens"));
        assert!(overview.contains("src/main.rs"));
        assert!(overview.contains("src/lib.rs"));
        assert!(overview.contains("read_file:2ok"));
        assert!(overview.contains("bash:1fail"));
        assert!(overview.contains("cargo build failed"));
    }

    #[test]
    fn episode_consolidates_resumable_narrative_instead_of_only_runtime_telemetry() {
        let facts = SessionFacts {
            turn: 7,
            estimated_tokens: 8_000,
            ..Default::default()
        };
        let narrative = SessionNarrative {
            session_title: "Memory lifecycle review".into(),
            task_spec: "Make session and long-term memory form one typed lifecycle".into(),
            current_state: vec!["Typed episode storage is implemented".into()],
            active_goals: vec!["Complete lifecycle validation".into()],
            pending_todos: vec!["Run deployment-path behavior tests".into()],
            corrections: vec!["Do not treat policy evidence as a command".into()],
            learnings: vec!["Consolidation must read working state before purge".into()],
        };

        let overview = build_episode_overview_with_narrative(&facts, Some(&narrative))
            .expect("narrative episode");

        assert!(overview.starts_with("Goal: Make session and long-term memory"));
        assert!(overview.contains("Outcome/state: Typed episode storage is implemented"));
        assert!(overview.contains("Open loops: Run deployment-path behavior tests"));
        assert!(overview.contains("Corrections: Do not treat policy evidence as a command"));
        assert!(overview.contains("Learnings: Consolidation must read working state before purge"));
        assert!(overview.contains("Runtime: turn=7"));
    }

    #[test]
    fn episode_overview_marks_files_overflow_with_plus_n_more() {
        // 12 files exceeds the 8-file cap → "(+4 more)" annotation.
        let files: Vec<FileEntry> = (0..12)
            .map(|i| FileEntry {
                path: format!("src/file_{i}.rs"),
                last_action: "read".into(),
                turn: i,
            })
            .collect();
        let facts = SessionFacts {
            active_files: files,
            turn: 12,
            estimated_tokens: 5_000,
            ..Default::default()
        };
        let overview = build_episode_overview(&facts).expect("non-trivial session");
        assert!(overview.contains("(+4 more)"), "got: {overview}");
    }

    #[test]
    fn episode_overview_files_under_cap_has_no_plus_n_more() {
        let files: Vec<FileEntry> = (0..3)
            .map(|i| FileEntry {
                path: format!("src/file_{i}.rs"),
                last_action: "read".into(),
                turn: i,
            })
            .collect();
        let facts = SessionFacts {
            active_files: files,
            turn: 3,
            estimated_tokens: 1_000,
            ..Default::default()
        };
        let overview = build_episode_overview(&facts).expect("non-trivial session");
        assert!(!overview.contains("+ more"));
        assert!(!overview.contains("(+"));
    }

    #[test]
    fn episode_overview_marks_tools_overflow_with_plus_n_more() {
        // 9 distinct tool names exceeds the 6-tool cap → "(+3 more)".
        let tools: Vec<ToolFact> = (0..9)
            .map(|i| ToolFact {
                name: format!("tool_{i}"),
                ok: true,
                turn: i,
            })
            .collect();
        let facts = SessionFacts {
            recent_tool_calls: tools,
            turn: 9,
            estimated_tokens: 2_000,
            ..Default::default()
        };
        let overview = build_episode_overview(&facts).expect("non-trivial session");
        let tools_line = overview
            .lines()
            .find(|l| l.starts_with("Tools:"))
            .expect("tools line");
        assert!(
            tools_line.contains("(+3 more)"),
            "tools line missing overflow marker: {tools_line}"
        );
    }

    #[test]
    fn episode_overview_truncates_long_error() {
        let mut facts = SessionFacts {
            turn: 1,
            estimated_tokens: 500,
            ..Default::default()
        };
        facts.error_state = ErrorFact {
            total_errors: 1,
            last_error: Some("x".repeat(500)),
            last_error_turn: Some(1),
        };
        let overview = build_episode_overview(&facts).expect("non-trivial session");
        // 120-char cap on error snippet.
        assert!(!overview.contains(&"x".repeat(121)));
    }

    // ── P7: reflect candidates forward-fed as scene memories ───────────

    use super::super::memoria_compact::{
        MemoriaMemory, MemoriaPort, ReflectCandidate, ReflectSummary,
    };
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct SceneCaptureClient {
        scenes: Mutex<Vec<(String, String, String)>>, // session, signal, summary
        episodes: Mutex<Vec<String>>,
        reflect_response: Mutex<ReflectSummary>,
        fail_scene: bool,
        empty_scene_receipt: bool,
    }

    #[async_trait::async_trait]
    impl MemoriaPort for SceneCaptureClient {
        async fn retrieve_ext(
            &self,
            _q: &str,
            _sid: Option<&str>,
            _k: usize,
            _fs: bool,
        ) -> Result<Vec<MemoriaMemory>, astra_memoria::MemoriaOperationError> {
            Ok(Vec::new())
        }
        async fn store(
            &self,
            _c: &str,
            _t: &str,
            _s: Option<&str>,
            _tier: Option<&str>,
        ) -> Result<String, String> {
            Ok("m".into())
        }
        async fn purge_working(&self, _s: &str) -> Result<u64, String> {
            Ok(0)
        }
        async fn store_episode(&self, sid: &str, overview: &str) -> Result<String, String> {
            self.episodes
                .lock()
                .unwrap()
                .push(format!("{sid}:{overview}"));
            Ok("ep_1".into())
        }
        async fn reflect_session(
            &self,
            _sid: &str,
            _force: bool,
        ) -> Result<ReflectSummary, String> {
            Ok(self.reflect_response.lock().unwrap().clone())
        }
        async fn store_scene(
            &self,
            sid: &str,
            signal: &str,
            summary: &str,
        ) -> Result<String, String> {
            if self.fail_scene {
                return Err("scene store unavailable".into());
            }
            if self.empty_scene_receipt {
                return Ok(String::new());
            }
            self.scenes.lock().unwrap().push((
                sid.to_string(),
                signal.to_string(),
                summary.to_string(),
            ));
            Ok("scene_1".into())
        }
    }

    #[tokio::test]
    async fn governance_does_not_count_unconfirmed_scenes_as_stored() {
        let client = SceneCaptureClient {
            empty_scene_receipt: true,
            ..Default::default()
        };
        *client.reflect_response.lock().unwrap() = ReflectSummary {
            candidate_payloads: vec![ReflectCandidate {
                signal: "pattern".into(),
                summary: "recurring evidence".into(),
                importance: 1.0,
            }],
            ..Default::default()
        };
        let report = run_session_end_governance(&SessionFacts::default(), "scene-receipt", &client)
            .await
            .unwrap();
        assert_eq!(report.scenes_stored, 0);
        assert_eq!(report.scene_persist_failures, 1);
        assert!(report.consolidation_complete());
    }

    #[tokio::test]
    async fn governance_forward_feeds_reflect_candidates_as_scenes() {
        let client = Arc::new(SceneCaptureClient::default());
        *client.reflect_response.lock().unwrap() = ReflectSummary {
            synthesized: false,
            candidates: 2,
            candidate_payloads: vec![
                ReflectCandidate {
                    signal: "auth".into(),
                    importance: 0.8,
                    summary: "- fixed OAuth redirect\n- added MFA".into(),
                },
                ReflectCandidate {
                    signal: "tests".into(),
                    importance: 0.5,
                    summary: "- flaky integration suite".into(),
                },
            ],
            diagnostics: String::new(),
        };
        let facts = SessionFacts {
            turn: 2,
            estimated_tokens: 1_000,
            ..Default::default()
        };
        let report = run_session_end_governance(&facts, "sess-p7", client.as_ref())
            .await
            .expect("governance ok");
        assert_eq!(report.scenes_stored, 2);
        let scenes = client.scenes.lock().unwrap().clone();
        assert_eq!(scenes.len(), 2);
        assert_eq!(scenes[0].0, "sess-p7");
        assert_eq!(scenes[0].1, "auth");
        assert!(scenes[0].2.contains("OAuth redirect"));
        assert_eq!(scenes[1].1, "tests");
    }

    #[tokio::test]
    async fn governance_skips_scene_store_when_reflect_has_no_candidates() {
        let client = Arc::new(SceneCaptureClient::default());
        // Default = empty candidate_payloads
        let facts = SessionFacts {
            turn: 2,
            estimated_tokens: 500,
            ..Default::default()
        };
        let report = run_session_end_governance(&facts, "sess-p7-empty", client.as_ref())
            .await
            .expect("governance ok");
        assert_eq!(report.scenes_stored, 0);
        assert!(client.scenes.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn governance_reports_each_failed_scene_persistence() {
        let client = Arc::new(SceneCaptureClient {
            fail_scene: true,
            ..Default::default()
        });
        *client.reflect_response.lock().unwrap() = ReflectSummary {
            candidates: 2,
            candidate_payloads: vec![
                ReflectCandidate {
                    signal: "one".into(),
                    summary: "first".into(),
                    importance: 1.0,
                },
                ReflectCandidate {
                    signal: "two".into(),
                    summary: "second".into(),
                    importance: 1.0,
                },
            ],
            ..Default::default()
        };

        let report =
            run_session_end_governance(&SessionFacts::default(), "scene-failures", client.as_ref())
                .await
                .expect("best-effort governance");
        assert_eq!(report.scenes_stored, 0);
        assert_eq!(report.scene_persist_failures, 2);
    }

    #[derive(Default)]
    struct LifecycleOrderClient {
        operations: Mutex<Vec<String>>,
        episode: Mutex<Option<String>>,
        read_error: Option<astra_memoria::MemoriaOperationError>,
        empty_snapshot: bool,
        fail_episode: bool,
        episode_receipt: Option<String>,
        fail_purge: bool,
        fail_reflect: bool,
    }

    #[async_trait::async_trait]
    impl super::super::memoria_compact::MemoriaPort for LifecycleOrderClient {
        async fn retrieve_ext(
            &self,
            _query: &str,
            _session_id: Option<&str>,
            _top_k: usize,
            _filter_session: bool,
        ) -> Result<
            Vec<super::super::memoria_compact::MemoriaMemory>,
            astra_memoria::MemoriaOperationError,
        > {
            self.operations.lock().unwrap().push("retrieve".into());
            if let Some(error) = &self.read_error {
                return Err(error.clone());
            }
            if self.empty_snapshot {
                return Ok(Vec::new());
            }
            Ok(vec![super::super::memoria_compact::MemoriaMemory {
                memory_id: "working-final".into(),
                content: crate::session_memory::runner::encode_session_memory_entry(
                    "session-lifecycle",
                    "# Session Memory\n\n## Task Specification\nBuild durable memory\n\n## Current State\n- Typed lifecycle complete\n\n## Learnings\n- Read working state before purge",
                ),
                memory_type: "working".into(),
                session_id: Some("session-lifecycle".into()),
                ..Default::default()
            }])
        }

        async fn store(
            &self,
            _content: &str,
            _memory_type: &str,
            _session_id: Option<&str>,
            _trust_tier: Option<&str>,
        ) -> Result<String, String> {
            Ok("unused".into())
        }

        async fn store_episode(&self, _session_id: &str, overview: &str) -> Result<String, String> {
            self.operations.lock().unwrap().push("store_episode".into());
            *self.episode.lock().unwrap() = Some(overview.to_string());
            if self.fail_episode {
                Err("episode store unavailable".into())
            } else {
                Ok(self
                    .episode_receipt
                    .clone()
                    .unwrap_or_else(|| "episode-1".into()))
            }
        }

        async fn purge_working(&self, _session_id: &str) -> Result<u64, String> {
            self.operations.lock().unwrap().push("purge".into());
            if self.fail_purge {
                Err("working purge unavailable".into())
            } else {
                Ok(1)
            }
        }

        async fn reflect_session(
            &self,
            _session_id: &str,
            _force: bool,
        ) -> Result<super::super::memoria_compact::ReflectSummary, String> {
            self.operations.lock().unwrap().push("reflect".into());
            if self.fail_reflect {
                return Err("reflection unavailable".into());
            }
            Ok(Default::default())
        }
    }

    #[tokio::test]
    async fn governance_retains_working_memory_when_snapshot_read_fails() {
        use astra_memoria::MemoriaOperationError;

        for read_error in [
            MemoriaOperationError::Failed("transient read failure".into()),
            MemoriaOperationError::AuthorityUnavailable("authority unavailable".into()),
            MemoriaOperationError::Disabled("memory disabled during closure".into()),
        ] {
            // Closure uses empty facts; nonempty facts must not authorize cleanup
            // of an unread snapshot either.
            for turn in [0, 3] {
                let client = LifecycleOrderClient {
                    read_error: Some(read_error.clone()),
                    ..Default::default()
                };
                let error = run_session_end_governance(
                    &SessionFacts {
                        turn,
                        ..Default::default()
                    },
                    "session-lifecycle",
                    &client,
                )
                .await
                .expect_err("an unread snapshot must prevent destructive governance");

                assert!(error.contains("session-end snapshot retrieval failed"));
                assert_eq!(client.operations.lock().unwrap().as_slice(), ["retrieve"]);
                assert!(client.episode.lock().unwrap().is_none());
            }
        }
    }

    #[tokio::test]
    async fn governance_allows_cleanup_after_a_successful_empty_snapshot_read() {
        let client = LifecycleOrderClient {
            empty_snapshot: true,
            ..Default::default()
        };
        let report =
            run_session_end_governance(&SessionFacts::default(), "session-lifecycle", &client)
                .await
                .expect("a successful empty read is not a read failure");

        assert_eq!(
            client.operations.lock().unwrap().as_slice(),
            ["retrieve", "purge", "reflect"]
        );
        assert_eq!(report.working_purged, 1);
        assert!(report.episode_memory_id.is_none());
    }

    #[tokio::test]
    async fn governance_consolidates_final_narrative_before_purging_working_state() {
        let client = LifecycleOrderClient::default();
        let facts = SessionFacts {
            turn: 9,
            estimated_tokens: 4_000,
            ..Default::default()
        };

        let report = run_session_end_governance(&facts, "session-lifecycle", &client)
            .await
            .expect("governance");

        assert_eq!(
            client.operations.lock().unwrap().as_slice(),
            ["retrieve", "store_episode", "purge", "reflect"]
        );
        let episode = client.episode.lock().unwrap().clone().expect("episode");
        assert!(episode.contains("Goal: Build durable memory"));
        assert!(episode.contains("Outcome/state: Typed lifecycle complete"));
        assert!(episode.contains("Learnings: Read working state before purge"));
        assert_eq!(report.working_purged, 1);
        assert_eq!(report.episode_memory_id.as_deref(), Some("episode-1"));
    }

    #[tokio::test]
    async fn governance_retains_working_snapshot_when_episode_persistence_fails() {
        let client = LifecycleOrderClient {
            fail_episode: true,
            ..Default::default()
        };
        let facts = SessionFacts {
            turn: 3,
            ..Default::default()
        };

        let report = run_session_end_governance(&facts, "session-lifecycle", &client)
            .await
            .expect("best-effort governance");

        assert_eq!(
            client.operations.lock().unwrap().as_slice(),
            ["retrieve", "store_episode", "reflect"]
        );
        assert_eq!(report.working_purged, 0);
        assert!(report.working_retained_due_to_episode_failure);
        assert!(!report.consolidation_complete());
    }

    #[tokio::test]
    async fn governance_retains_working_on_unconfirmed_episode_receipts() {
        for receipt in ["", " ", " episode-1"] {
            let client = LifecycleOrderClient {
                episode_receipt: Some(receipt.into()),
                ..Default::default()
            };
            let report =
                run_session_end_governance(&SessionFacts::default(), "session-lifecycle", &client)
                    .await
                    .unwrap();
            assert!(report.working_retained_due_to_episode_failure);
            assert!(!report.consolidation_complete());
            assert!(report.episode_memory_id.is_none());
            assert_eq!(report.episode_chars, 0);
            assert!(
                !client
                    .operations
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|operation| operation == "purge")
            );
        }
    }

    #[tokio::test]
    async fn completed_consolidation_starts_cooldown_after_optional_reflection_failure() {
        let client = LifecycleOrderClient {
            fail_reflect: true,
            ..Default::default()
        };
        let debouncer = crate::turn::session_end_debounce::SessionEndDebouncer::new();
        let permit = debouncer.try_begin("owner", "session-lifecycle").unwrap();
        let report =
            run_session_end_governance(&SessionFacts::default(), "session-lifecycle", &client)
                .await
                .unwrap();
        assert!(report.reflection_failed);
        assert_eq!(report.episode_memory_id.as_deref(), Some("episode-1"));
        assert_eq!(report.working_purged, 1);
        assert!(report.consolidation_complete());
        permit.complete();
        assert!(debouncer.try_begin("owner", "session-lifecycle").is_none());
        assert_eq!(
            client.operations.lock().unwrap().as_slice(),
            ["retrieve", "store_episode", "purge", "reflect"]
        );
    }

    #[test]
    fn optional_scene_failures_do_not_replay_completed_consolidation() {
        let report = SessionEndReport {
            scene_persist_failures: 1,
            ..Default::default()
        };
        assert!(report.consolidation_complete());
    }

    #[test]
    fn partial_governance_does_not_start_a_success_cooldown() {
        use crate::turn::session_end_debounce::SessionEndDebouncer;
        let debouncer = SessionEndDebouncer::new();
        for report in [
            SessionEndReport {
                scheduled: true,
                ..Default::default()
            },
            SessionEndReport {
                working_purge_failed: true,
                ..Default::default()
            },
            SessionEndReport {
                working_retained_due_to_episode_failure: true,
                ..Default::default()
            },
        ] {
            let permit = debouncer.try_begin("owner", "session").unwrap();
            assert!(!report.consolidation_complete());
            drop(permit);
        }
        let permit = debouncer.try_begin("owner", "session").unwrap();
        assert!(SessionEndReport::default().consolidation_complete());
        permit.complete();
        assert!(debouncer.try_begin("owner", "session").is_none());
    }

    #[tokio::test]
    async fn governance_reports_working_purge_failure_after_safe_episode_write() {
        let client = LifecycleOrderClient {
            fail_purge: true,
            ..Default::default()
        };
        let report = run_session_end_governance(
            &SessionFacts {
                turn: 3,
                ..Default::default()
            },
            "session-lifecycle",
            &client,
        )
        .await
        .expect("best-effort governance");

        assert!(report.working_purge_failed);
        assert_eq!(report.working_purged, 0);
        assert_eq!(report.episode_memory_id.as_deref(), Some("episode-1"));
    }
}
