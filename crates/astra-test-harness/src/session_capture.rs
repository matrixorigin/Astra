//! Session journal capture.
//!
//! Harness sessions span the local profile and server account. Merge the
//! authorized journals before checking a turn against its tool records.
//! This module loads and shapes those events so criteria
//! evaluators can reason over it ("verify the delegation tree has
//! exactly 2 children", "did a tool call named `spawn_agent` happen
//! at turn 3?") without each evaluator hand-rolling its own parser.
//!
//! Parsing is intentionally loose — each line is kept as a
//! `serde_json::Value` plus a pre-extracted `type` field for fast
//! discrimination. We never fail the whole harness if one line is
//! malformed; we skip it and report the count of skipped lines.

use std::path::{Path, PathBuf};

use astra_services::session_journal::ToolCallDisposition;
use serde::{Deserialize, Serialize};

const MAX_STRUCTURED_TOOL_RESULT_BYTES: usize = 8 * 1024 * 1024;

/// A single parsed journal line. The astra journal is jsonl; each
/// line has a `type` field (e.g. `llm_request_full`, `llm_round`,
/// `tool_invocation`, `subagent_spawned`) plus type-specific fields.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JournalEvent {
    /// Discriminator from the `type` field. Empty string if the line
    /// had no `type` (malformed).
    pub event_type: String,
    /// Raw JSON value — evaluators may probe arbitrary fields.
    pub raw: serde_json::Value,
}

/// One complete tool record from a durable `turn`/`llm_round` journal event.
/// Step events deliberately carry previews, so contract assertions use this
/// full record instead of mistaking truncated observability for lifecycle
/// evidence.
#[derive(Debug, Clone)]
pub struct JournalToolCall {
    /// Bounded executor-authored accounting facts from the durable record.
    /// Keep large arguments/results in their existing projections rather than
    /// cloning the complete raw tool record a second time.
    pub runtime_metadata: serde_json::Value,
    pub call_id: Option<String>,
    pub name: String,
    /// Visible user-turn number from the enclosing canonical `turn` or
    /// `llm_round` event. Provider round identity is intentionally separate;
    /// this field lets lifecycle criteria prove cross-turn value flow without
    /// inferring order from rendered text.
    pub turn: Option<u32>,
    /// Canonical producer identity; absent legacy identity stays unknown.
    pub run_id: Option<String>,
    /// Provider round from the tool record (or enclosing llm_round event).
    pub round: Option<u32>,
    pub batch_id: Option<String>,
    pub parallel: Option<bool>,
    pub ok: Option<bool>,
    pub arguments: Option<serde_json::Value>,
    pub result: Option<serde_json::Value>,
    /// Executor-authored failure preview. The complete failed body, when
    /// available, remains in `result`; otherwise this is the retained failure
    /// evidence. `ok` distinguishes it from a successful observation.
    pub error: Option<serde_json::Value>,
    pub result_artifact: Option<astra_services::session_journal::ToolResultArtifactDescriptor>,
}

impl JournalToolCall {
    pub(crate) fn execution_disposition(&self) -> Option<ToolCallDisposition> {
        serde_json::from_value(self.runtime_metadata["disposition"].clone()).ok()
    }

    /// A synthetic acknowledgement can be ok even when no tool ran.
    pub(crate) fn executed_outcome(&self) -> Option<bool> {
        if self.execution_disposition() == Some(ToolCallDisposition::Executed)
            && !self.outcome_is_unknown()
        {
            self.ok
        } else {
            None
        }
    }

    pub(crate) fn outcome_is_unknown(&self) -> bool {
        self.runtime_metadata
            .get("outcome_unknown")
            .and_then(serde_json::Value::as_bool)
            == Some(true)
    }
}

fn record_outcome_is_unknown(record: &serde_json::Value) -> bool {
    record
        .get("disposition")
        .and_then(serde_json::Value::as_str)
        == Some("unknown")
        || record.get("error_kind").and_then(serde_json::Value::as_str)
            == Some("tool_outcome_unknown")
        || record
            .get("recovery_evidence")
            .and_then(|evidence| evidence.get("cause"))
            .and_then(serde_json::Value::as_str)
            == Some("outcome_unknown")
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[non_exhaustive]
pub struct SessionCapture {
    pub session_id: String,
    pub journal_path: PathBuf,
    pub events: Vec<JournalEvent>,
    /// Count of jsonl lines that failed to parse. Surfaced in the
    /// report so we don't silently hide corruption.
    pub skipped_lines: u32,
    /// Count of older events discarded because a configured capture cap was
    /// reached. A non-zero value means the capture is not complete and must
    /// not drive destructive, session-scoped cleanup.
    #[serde(default)]
    pub dropped_lines: u32,
    /// Errors retained from decoding, joining owners or narrowing a capture.
    /// Use `has_integrity_errors` to include gaps in the current event set.
    #[serde(default)]
    pub integrity_errors: u32,
}

impl SessionCapture {
    /// Number of events matching `event_type`. Cheap helper used by
    /// criteria evaluators ("at least one `subagent_spawned` event").
    pub fn count_events(&self, event_type: &str) -> usize {
        self.events
            .iter()
            .filter(|e| e.event_type == event_type)
            .count()
    }

    /// Validate the assembled evidence, including in-memory and scoped captures.
    pub fn has_integrity_errors(&self) -> bool {
        self.integrity_errors > 0 || invalid_tool_records(&self.events, true)
    }

    pub(crate) fn integrity_error_count(&self) -> u32 {
        self.integrity_errors
            .max(u32::from(self.has_integrity_errors()))
    }

    /// An observed event can establish a lower bound even without all receipts.
    /// Conflicting identities invalidate the observation itself.
    pub(crate) fn has_conflicting_records(&self) -> bool {
        self.integrity_errors > 0 || invalid_tool_records(&self.events, false)
    }

    /// Latest canonical conversation turn represented in durable journal
    /// evidence. Child step-event local counters are intentionally excluded.
    pub fn latest_canonical_turn(&self) -> Option<u64> {
        self.events
            .iter()
            .filter(|event| matches!(event.event_type.as_str(), "turn" | "turn_error"))
            .filter_map(|event| event.raw.get("turn").and_then(|value| value.as_u64()))
            .max()
    }

    /// Verify that this capture contains a canonical turn written by the
    /// terminal run and after the invocation began. A settled session UUID is
    /// not sufficient evidence: an old, already-settled journal can be
    /// replayed with a stale terminal envelope. The producer persists the
    /// server run identity in canonical turn metadata; the timestamp bounds
    /// the identity to this invocation rather than any older turn.
    pub fn has_canonical_run_evidence_since(
        &self,
        run_id: &str,
        started_at: chrono::DateTime<chrono::Utc>,
    ) -> bool {
        if run_id.trim().is_empty() {
            return false;
        }
        self.events.iter().any(|event| {
            if !matches!(event.event_type.as_str(), "turn" | "turn_error") {
                return false;
            }
            let event_run_id = event
                .raw
                .get("metadata")
                .and_then(|metadata| metadata.get("run_id"))
                .and_then(|value| value.as_str())
                .or_else(|| {
                    event
                        .raw
                        .get("producer_scope")
                        .and_then(|scope| scope.get("run_id"))
                        .and_then(|value| value.as_str())
                });
            if event_run_id != Some(run_id) {
                return false;
            }
            let Some(ts) = event.raw.get("ts").and_then(|value| value.as_str()) else {
                return false;
            };
            chrono::DateTime::parse_from_rfc3339(ts)
                .map(|timestamp| timestamp.with_timezone(&chrono::Utc) >= started_at)
                .unwrap_or(false)
        })
    }

    /// Return only journal events causally attributable to this invocation.
    ///
    /// A session UUID is intentionally not an evidence boundary: sessions may
    /// be resumed and therefore contain older turns. Canonical journal rows
    /// carry RFC3339 `ts`; typed StepEvent rows carry epoch-millisecond
    /// `created_at`. Events without a typed run identity and timestamp are not
    /// eligible for current-run certification.
    pub fn scoped_to_invocation(
        &self,
        run_ids: &[String],
        started_at: chrono::DateTime<chrono::Utc>,
    ) -> Self {
        let invocation_run_ids = self.invocation_run_ids_with_descendants(run_ids, started_at);
        // Corruption survives projection. Receipt coverage belongs to the
        // selected invocation, so an unrelated run cannot poison this one.
        let mut integrity_errors = self
            .integrity_errors
            .max(u32::from(self.has_conflicting_records()));
        let events = self
            .events
            .iter()
            .filter(|event| {
                let Some((run_id, timestamp)) = event_invocation_binding(&event.raw) else {
                    // Known run ownership does not make unorderable time valid
                    // invocation evidence. Exclude the row, but preserve the
                    // uncertainty through subsequent scopes and projections.
                    if event_run_id(&event.raw)
                        .is_some_and(|run_id| invocation_run_ids.contains(run_id))
                    {
                        integrity_errors = integrity_errors.saturating_add(1);
                    }
                    return false;
                };
                invocation_run_ids.contains(run_id) && timestamp >= started_at
            })
            .cloned()
            .collect();

        Self {
            session_id: self.session_id.clone(),
            journal_path: self.journal_path.clone(),
            events,
            skipped_lines: self.skipped_lines,
            dropped_lines: self.dropped_lines,
            integrity_errors,
        }
    }

    /// Expand a root/step invocation through the server-owned delegation
    /// graph. A child run is admissible only when its StepEvent is causally
    /// linked to an admitted `agent`/`agent_fanout` dispatch, or when a complete
    /// typed fanout result names it under the matching parent run. This keeps
    /// resumable-session rows and unrelated child sessions out of hard
    /// evidence while preserving genuine fanout work.
    fn invocation_run_ids_with_descendants(
        &self,
        run_ids: &[String],
        started_at: chrono::DateTime<chrono::Utc>,
    ) -> std::collections::HashSet<String> {
        let mut admitted = run_ids
            .iter()
            .map(String::as_str)
            .filter(|run_id| !run_id.trim().is_empty())
            .map(ToOwned::to_owned)
            .collect::<std::collections::HashSet<_>>();
        if admitted.is_empty() {
            return admitted;
        }

        // Build the causal index once. The subsequent queue walk is O(events
        // + causal edges), rather than rescanning a large resumable journal
        // once per delegation depth.
        let mut children_by_cause = std::collections::HashMap::<String, Vec<String>>::new();
        let mut children_by_parent = std::collections::HashMap::<String, Vec<String>>::new();
        let mut fanout_by_parent =
            std::collections::HashMap::<String, Vec<(String, Vec<String>)>>::new();
        for event in &self.events {
            let Some((run_id, timestamp)) = event_invocation_binding(&event.raw) else {
                continue;
            };
            if timestamp < started_at {
                continue;
            }
            let logical = logical_event(&event.raw);
            // Canonical agent lifecycle rows are the producer-owned
            // delegation edge for server fanout.  They are not StepEvents and
            // therefore have no `caused_by` dispatch chain, but their typed
            // metadata carries the same parent/child identities used by the
            // durable lifecycle writer.  Admit only this exact event kind;
            // never treat an arbitrary parent_run_id in an unrelated row as
            // a descendant edge.
            if event_type(&event.raw) == Some("agent_spawned")
                && let Some(metadata) = event.raw.get("metadata")
            {
                let parent_run_id = metadata
                    .get("parent_run_id")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|value| !value.is_empty());
                let child_run_id = metadata
                    .get("run_id")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|value| !value.is_empty());
                if let (Some(parent_run_id), Some(child_run_id)) = (parent_run_id, child_run_id)
                    && child_run_id == run_id
                    && child_run_id != parent_run_id
                {
                    let children = children_by_parent
                        .entry(parent_run_id.to_string())
                        .or_default();
                    if !children.iter().any(|seen| seen == child_run_id) {
                        children.push(child_run_id.to_string());
                    }
                }
            }
            if let Some(caused_by) = logical
                .get("caused_by")
                .and_then(serde_json::Value::as_array)
            {
                for cause in caused_by.iter().filter_map(serde_json::Value::as_str) {
                    children_by_cause
                        .entry(cause.to_string())
                        .or_default()
                        .push(run_id.to_string());
                }
            }
            if is_agent_dispatch_event(&event.raw)
                && let Some(event_id) = logical_event_id(&event.raw)
            {
                fanout_by_parent
                    .entry(run_id.to_string())
                    .or_default()
                    .push((
                        event_id.to_string(),
                        fanout_result_child_run_ids(&event.raw, run_id),
                    ));
            }
        }

        let mut pending = std::collections::VecDeque::from_iter(admitted.iter().cloned());
        while let Some(parent_run_id) = pending.pop_front() {
            for child_run_id in children_by_parent.get(&parent_run_id).into_iter().flatten() {
                if admitted.insert(child_run_id.clone()) {
                    pending.push_back(child_run_id.clone());
                }
            }
            for (dispatch_id, result_child_run_ids) in
                fanout_by_parent.get(&parent_run_id).into_iter().flatten()
            {
                for child_run_id in result_child_run_ids
                    .iter()
                    .chain(children_by_cause.get(dispatch_id).into_iter().flatten())
                {
                    if admitted.insert(child_run_id.clone()) {
                        pending.push_back(child_run_id.clone());
                    }
                }
            }
        }

        admitted
    }

    /// Count canonical user-facing turns whose persisted tool surface exposes
    /// `tool_name`.  `turn` is deliberately used instead of child-step
    /// events: children may legitimately receive narrower, attempt-bound
    /// tools that must never leak into the coordinator's catalog.
    pub fn canonical_turn_tool_surface_count(&self, tool_name: &str) -> (usize, usize) {
        let mut turns = 0;
        let mut exposed = 0;
        for event in &self.events {
            if event.event_type != "turn" {
                continue;
            }
            let Some(visible_tools) = event
                .raw
                .get("visible_tools")
                .and_then(|value| value.as_array())
            else {
                continue;
            };
            turns += 1;
            if visible_tools
                .iter()
                .any(|value| value.as_str() == Some(tool_name))
            {
                exposed += 1;
            }
        }
        (turns, exposed)
    }

    /// Count provider rounds whose durable action union contains `action` for
    /// `tool_name`. This is stronger than `canonical_turn_tool_surface_count`:
    /// a tool name may be present while an authority projection removes the
    /// requested branch (for example `agent_fanout.start`).
    pub fn canonical_round_tool_action_count(
        &self,
        tool_name: &str,
        action: &str,
    ) -> (usize, usize) {
        let mut rounds = 0;
        let mut exposed = 0;
        for event in &self.events {
            if event.event_type != "llm_round" {
                continue;
            }
            let Some(actions) = event
                .raw
                .get("metadata")
                .and_then(|metadata| metadata.get("visible_tool_actions"))
                .and_then(|value| value.as_object())
            else {
                continue;
            };
            rounds += 1;
            if actions
                .get(tool_name)
                .and_then(|value| value.as_array())
                .is_some_and(|values| values.iter().any(|value| value.as_str() == Some(action)))
            {
                exposed += 1;
            }
        }
        (rounds, exposed)
    }

    /// True only when `subsystem` settled for the latest canonical turn.
    /// An older marker from a resumed long session is not completion evidence
    /// for the current run.
    pub fn subsystem_settled_for_latest_turn(&self, subsystem: &str) -> bool {
        let Some(latest_turn) = self.latest_canonical_turn() else {
            return false;
        };
        self.events.iter().any(|event| {
            event.event_type == "subsystem_settled"
                && event.raw.get("turn").and_then(|value| value.as_u64()) == Some(latest_turn)
                && event
                    .raw
                    .get("metadata")
                    .and_then(|value| value.get("subsystem"))
                    .and_then(|value| value.as_str())
                    == Some(subsystem)
        })
    }

    /// Distinct names observed in first-seen order. A step preview identifies
    /// a tool but cannot replace a receipt for outcome or absence checks.
    pub fn tools_invoked(&self) -> Vec<String> {
        let mut names = Vec::new();
        if self.has_conflicting_records() {
            return names;
        }
        let mut seen = std::collections::HashSet::new();
        for event in &self.events {
            let (calls, field) = match event.event_type.as_str() {
                "turn" | "turn_error" | "llm_round" => {
                    let Some(calls) = event.raw["tool_calls"].as_array() else {
                        continue;
                    };
                    (calls.as_slice(), "name")
                }
                "ToolCallCompleted" => (
                    std::slice::from_ref(&logical_event(&event.raw)["payload"]),
                    "tool_name",
                ),
                _ => continue,
            };
            for name in calls.iter().filter_map(|call| call[field].as_str()) {
                if !name.is_empty() && seen.insert(name) {
                    names.push(name.to_owned());
                }
            }
        }
        names
    }

    /// Count successful typed child tool completions causally descended from
    /// a parent dispatch tool. The child run must differ from the dispatching
    /// run; a coordinator using the same tool itself is not child evidence.
    pub fn causal_child_tool_call_count(&self, parent_tool: &str, child_tool: &str) -> usize {
        self.causal_child_tool_calls_by_run(parent_tool, child_tool)
            .values()
            .sum()
    }

    /// Successful causal descendant calls grouped by producing run. A child
    /// that terminated without executing the requested tool contributes none.
    pub fn causal_child_tool_calls_by_run(
        &self,
        parent_tool: &str,
        child_tool: &str,
    ) -> std::collections::BTreeMap<String, usize> {
        let mut children_by_cause = std::collections::HashMap::<String, Vec<String>>::new();
        let mut completed_tools =
            std::collections::HashMap::<String, (String, String, bool)>::new();
        let mut dispatches = Vec::<(String, String)>::new();

        for event in &self.events {
            if !is_step_event_type(&event.raw) {
                continue;
            }
            let logical = logical_event(&event.raw);
            let Some(event_id) = logical_event_id(&event.raw) else {
                continue;
            };
            let Some(run_id) = logical
                .get("run_id")
                .and_then(serde_json::Value::as_str)
                .filter(|run_id| !run_id.trim().is_empty())
            else {
                continue;
            };
            if let Some(caused_by) = logical
                .get("caused_by")
                .and_then(serde_json::Value::as_array)
            {
                for cause in caused_by.iter().filter_map(serde_json::Value::as_str) {
                    children_by_cause
                        .entry(cause.to_string())
                        .or_default()
                        .push(event_id.to_string());
                }
            }

            let Some(payload) = logical.get("payload") else {
                continue;
            };
            let Some(tool_name) = payload.get("tool_name").and_then(serde_json::Value::as_str)
            else {
                continue;
            };
            match event_type(logical) {
                Some("ToolCallStarted") if tool_name == parent_tool => {
                    dispatches.push((event_id.to_string(), run_id.to_string()));
                }
                Some("ToolCallCompleted") => {
                    completed_tools.insert(
                        event_id.to_string(),
                        (
                            run_id.to_string(),
                            tool_name.to_string(),
                            payload.get("is_error").and_then(serde_json::Value::as_bool)
                                == Some(false),
                        ),
                    );
                    if tool_name == parent_tool
                        && payload.get("is_error").and_then(serde_json::Value::as_bool)
                            == Some(false)
                    {
                        dispatches.push((event_id.to_string(), run_id.to_string()));
                    }
                }
                _ => {}
            }
        }

        let mut child_event_ids = std::collections::HashSet::new();
        for (dispatch_id, parent_run_id) in dispatches {
            let mut pending = std::collections::VecDeque::from([dispatch_id]);
            let mut reachable = std::collections::HashSet::new();
            while let Some(event_id) = pending.pop_front() {
                if !reachable.insert(event_id.clone()) {
                    continue;
                }
                for child_event_id in children_by_cause
                    .get(&event_id)
                    .into_iter()
                    .flatten()
                    .cloned()
                {
                    pending.push_back(child_event_id);
                }
            }
            for event_id in reachable {
                let Some((run_id, tool_name, succeeded)) = completed_tools.get(&event_id) else {
                    continue;
                };
                if *succeeded && run_id != &parent_run_id && tool_name == child_tool {
                    child_event_ids.insert(event_id);
                }
            }
        }
        let mut calls_by_run = std::collections::BTreeMap::new();
        for event_id in child_event_ids {
            if let Some((run_id, _, _)) = completed_tools.get(&event_id) {
                *calls_by_run.entry(run_id.clone()).or_insert(0) += 1;
            }
        }
        calls_by_run
    }

    /// Exact tool records from the existing authorized, invocation-scoped trace.
    /// Unlike display/journal queries, execution assertions cannot infer legacy
    /// dispositions or substitute previews for missing documents.
    pub(crate) fn execution_tool_calls(
        &self,
    ) -> Result<Vec<(JournalToolCall, &str, &str)>, &'static str> {
        if self.skipped_lines != 0 || self.dropped_lines != 0 || self.has_integrity_errors() {
            return Err("execution trace is incomplete or conflicting");
        }
        let mut documents = std::collections::HashMap::new();
        for event in &self.events {
            if event.event_type != "llm_round" {
                continue;
            }
            let Some(records) = event
                .raw
                .get("tool_calls")
                .and_then(serde_json::Value::as_array)
            else {
                continue;
            };
            if records.is_empty() {
                continue;
            }
            let run = event_run_id(&event.raw).ok_or("tool trace producer identity unavailable")?;
            for record in records {
                record
                    .get("name")
                    .and_then(serde_json::Value::as_str)
                    .filter(|name| !name.trim().is_empty())
                    .ok_or("tool name unavailable")?;
                if event.event_type == "llm_round" {
                    let (_, round, _, _) =
                        tool_occurrence(event, record).ok_or("tool producer round unavailable")?;
                    if event.raw.get("round").and_then(serde_json::Value::as_u64)
                        != Some(u64::from(round))
                    {
                        return Err("tool round contradicts producer round");
                    }
                }
                let call = record
                    .get("tool_call_id")
                    .and_then(serde_json::Value::as_str)
                    .filter(|id| !id.is_empty())
                    .ok_or("tool call identity unavailable")?;
                let arguments = record
                    .get("args_full")
                    .and_then(serde_json::Value::as_str)
                    .ok_or("complete tool arguments unavailable")?;
                let result = record
                    .get("result_full")
                    .and_then(serde_json::Value::as_str)
                    .ok_or("complete tool result unavailable")?;
                let ok = record
                    .get("ok")
                    .and_then(serde_json::Value::as_bool)
                    .ok_or("tool outcome unavailable")?;
                let disposition = serde_json::from_value::<ToolCallDisposition>(
                    record.get("disposition").cloned().unwrap_or_default(),
                )
                .map_err(|_| "explicit tool disposition unavailable")?;
                if disposition == ToolCallDisposition::Rejected && ok {
                    return Err("rejection contradicts tool success");
                }
                if documents
                    .insert((run, call), (arguments, result))
                    .is_some_and(|previous| previous != (arguments, result))
                {
                    return Err("tool documents conflict across trace records");
                }
            }
        }
        let calls = self.collect_tool_calls(false);
        if calls.len() != documents.len() {
            return Err("tool trace coverage unavailable");
        }
        calls
            .into_iter()
            .map(|mut call| {
                let key = (
                    call.run_id
                        .as_deref()
                        .ok_or("tool run identity unavailable")?,
                    call.call_id
                        .as_deref()
                        .ok_or("tool call identity unavailable")?,
                );
                let &(arguments, result) = documents
                    .get(&key)
                    .ok_or("complete tool documents unavailable")?;
                let disposition = call
                    .execution_disposition()
                    .ok_or("explicit tool disposition unavailable")?;
                if matches!(
                    disposition,
                    ToolCallDisposition::Reused
                        | ToolCallDisposition::Suppressed
                        | ToolCallDisposition::Deferred
                ) || call.outcome_is_unknown()
                {
                    call.ok = None;
                }
                // Preserve opaque text for exact diagnostics; it cannot become a JSON predicate document.
                if matches!(call.arguments, Some(serde_json::Value::String(_))) {
                    call.arguments = serde_json::from_str(arguments).ok();
                }
                if matches!(call.result, Some(serde_json::Value::String(_))) {
                    call.result = serde_json::from_str(result).ok();
                }
                Ok((call, arguments, result))
            })
            .collect()
    }

    /// Complete, de-duplicated tool calls persisted in turn records.
    pub fn journal_tool_calls(&self) -> Vec<JournalToolCall> {
        self.collect_tool_calls(true)
    }

    /// Shared count for the journal outcome assertion and its safe progress diagnostic.
    pub(crate) fn journal_tool_outcome_count(&self, name: &str, ok: bool) -> usize {
        self.journal_tool_calls()
            .iter()
            .filter(|call| call.name == name && !call.outcome_is_unknown() && call.ok == Some(ok))
            .count()
    }

    // Turn summaries may include child observations without per-call ownership.
    // Keep them for journal display, but only round witnesses certify execution.
    fn collect_tool_calls(&self, include_turn_summaries: bool) -> Vec<JournalToolCall> {
        if self.has_integrity_errors() {
            return Vec::new();
        }
        let mut calls: Vec<JournalToolCall> = Vec::new();
        let mut seen_ids = std::collections::HashMap::<_, usize>::new();
        let mut occurrences =
            std::collections::HashMap::<_, std::collections::BTreeMap<_, _>>::new();
        let mut turns = std::collections::HashMap::<_, std::collections::BTreeSet<u32>>::new();
        for event in &self.events {
            if event.event_type != "llm_round"
                && !(include_turn_summaries
                    && matches!(event.event_type.as_str(), "turn" | "turn_error"))
            {
                continue;
            }
            let Some(records) = event
                .raw
                .get("tool_calls")
                .and_then(|value| value.as_array())
            else {
                continue;
            };
            for (position, record) in records.iter().enumerate() {
                let Some(name) = record.get("name").and_then(|value| value.as_str()) else {
                    continue;
                };
                let call_id = record
                    .get("tool_call_id")
                    .or_else(|| record.get("call_id"))
                    .and_then(|value| value.as_str());
                let arguments =
                    embedded_json(record.get("args_full").or_else(|| record.get("args")));
                let result =
                    embedded_json(record.get("result_full").or_else(|| record.get("result")));
                let result_artifact = record
                    .get("result_artifact")
                    .cloned()
                    .and_then(|value| serde_json::from_value(value).ok());
                if let Some(call_id) = call_id {
                    let identity = (event_run_id(&event.raw), call_id);
                    if let Some(turn) = event
                        .raw
                        .get("turn")
                        .and_then(serde_json::Value::as_u64)
                        .and_then(|turn| u32::try_from(turn).ok())
                    {
                        turns.entry(identity).or_default().insert(turn);
                    }
                    if let Some((turn, round, batch, parallel)) = tool_occurrence(event, record) {
                        let occurrence = occurrences
                            .entry(identity)
                            .or_default()
                            .entry((turn, round))
                            .or_insert_with(|| (None, None, std::collections::BTreeSet::new()));
                        if batch.is_some() {
                            occurrence.0 = batch;
                        }
                        if parallel.is_some() {
                            occurrence.1 = parallel;
                        }
                        if event.event_type == "llm_round"
                            && event_run_id(&event.raw).is_some()
                            && event.raw.get("round").and_then(serde_json::Value::as_u64)
                                == Some(u64::from(round))
                        {
                            occurrence.2.insert(position);
                        }
                    }
                    if let Some(index) = seen_ids.get(&identity) {
                        // A terminal turn can precede its full round record in
                        // the authorized union. Preserve the verified artifact
                        // authority without duplicating the call. Its unique
                        // round occurrence determines canonical order below.
                        if calls[*index].result_artifact.is_none() {
                            calls[*index].result_artifact = result_artifact;
                        }
                        if record_outcome_is_unknown(record) {
                            calls[*index].runtime_metadata["outcome_unknown"] =
                                serde_json::json!(true);
                            calls[*index].ok = None;
                        }
                        for field in [
                            "work_attribution",
                            "execution_ok",
                            "disposition",
                            "error_kind",
                            "pre_dispatch_rejection",
                            "exit_semantics",
                            "result_class",
                        ] {
                            if calls[*index].runtime_metadata[field].is_null()
                                && let Some(value) = record.get(field)
                            {
                                calls[*index].runtime_metadata[field] = value.clone();
                            }
                        }
                        continue;
                    }
                    seen_ids.insert(identity, calls.len());
                }
                calls.push(JournalToolCall {
                    runtime_metadata: serde_json::json!({
                        "work_attribution": record.get("work_attribution"),
                        "execution_ok": record.get("execution_ok"),
                        "error_kind": record.get("error_kind"),
                        "outcome_unknown": record_outcome_is_unknown(record),
                        "disposition": record.get("disposition"),
                        "pre_dispatch_rejection": record.get("pre_dispatch_rejection"),
                        "exit_semantics": record.get("exit_semantics"),
                        // Keep the legacy fields needed to reproduce the
                        // canonical ToolCallRecord::effective_disposition
                        // when older journals omitted an explicit
                        // `disposition` value.
                        "surgically_removed": record.get("surgically_removed"),
                        "skill_reentry_count": record.get("skill_reentry_count"),
                        "skill_locked_out": record.get("skill_locked_out"),
                        "result_class": record.get("result_class"),
                    }),
                    call_id: call_id.map(str::to_owned),
                    name: name.to_string(),
                    turn: event
                        .raw
                        .get("turn")
                        .and_then(|value| value.as_u64())
                        .and_then(|turn| turn.try_into().ok()),
                    run_id: event_run_id(&event.raw).map(str::to_owned),
                    round: record
                        .get("round")
                        .or_else(|| {
                            (event.event_type == "llm_round")
                                .then(|| event.raw.get("round"))
                                .flatten()
                        })
                        .and_then(serde_json::Value::as_u64)
                        .and_then(|round| round.try_into().ok()),
                    batch_id: record
                        .get("batch_id")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_owned),
                    parallel: record.get("parallel").and_then(serde_json::Value::as_bool),
                    ok: if record_outcome_is_unknown(record) {
                        None
                    } else {
                        record.get("ok").and_then(|value| value.as_bool())
                    },
                    arguments,
                    result,
                    error: record.get("error").cloned(),
                    result_artifact,
                });
            }
        }
        let mut canonical_order = vec![None; calls.len()];
        for (identity, index) in seen_ids {
            let call = &mut calls[index];
            // A logical invocation may be replayed in another round. Only a
            // uniquely witnessed occurrence can certify batch provenance.
            call.round = None;
            call.batch_id = None;
            call.parallel = None;
            let known_turns = turns.get(&identity);
            call.turn = known_turns
                .filter(|turns| turns.len() == 1)
                .and_then(|turns| turns.first().copied());
            if let Some(known) = occurrences.get(&identity)
                && known.len() == 1
                && known_turns.is_some_and(|turns| turns.len() == 1)
            {
                let (&(turn, round), (batch, parallel, positions)) =
                    known.first_key_value().unwrap();
                // Aggregate round numbers alone do not witness an invocation's
                // actual provider round or its order relative to other calls.
                if positions.len() == 1 {
                    call.turn = Some(turn);
                    call.round = Some(round);
                    call.batch_id = batch.clone();
                    call.parallel = *parallel;
                    canonical_order[index] = Some((turn, round, *positions.first().unwrap()));
                }
            }
        }
        // A terminal aggregate may arrive before its producer's round records.
        // Only unique round evidence orders invocations. Unknown occurrences
        // and different runs remain boundaries; their timestamps establish no
        // relative execution order.
        let mut calls: Vec<_> = calls.into_iter().zip(canonical_order).collect();
        let mut start = 0;
        while start < calls.len() {
            let Some(run_id) = calls[start]
                .0
                .run_id
                .as_deref()
                .filter(|_| calls[start].1.is_some())
            else {
                start += 1;
                continue;
            };
            let end = start
                + calls[start..]
                    .iter()
                    .take_while(|(call, order)| {
                        call.run_id.as_deref() == Some(run_id) && order.is_some()
                    })
                    .count();
            calls[start..end].sort_by_key(|(_, order)| *order);
            start = end;
        }
        calls.into_iter().map(|(call, _)| call).collect()
    }

    /// Server round records and CLI sidecars may arrive in either order.
    /// Use the canonical user turns to bind both ends of the handoff.
    pub(crate) fn verify_memory_admission(
        &self,
        project_scope: &str,
        memory_type: &str,
        marker: &str,
    ) -> Result<(), &'static str> {
        use astra_turn_core::context_assembly_trace::{MemoryInjection, SystemPromptBreakdown};

        let calls = self.execution_tool_calls()?;
        let mut saves = calls.iter().filter_map(|(call, _, _)| {
            if call.name != "memory"
                || call.executed_outcome() != Some(true)
                || call.runtime_metadata["execution_ok"] == false
            {
                return None;
            }
            let args = call.arguments.as_ref()?;
            let receipt = call.result.as_ref()?;
            let content = args["content"].as_str()?;
            (args["action"] == "remember"
                && content.contains(marker)
                && receipt["status"] == "completed"
                && receipt["project_scope"] == project_scope
                && receipt["index_eligible"] == true)
                .then_some((call, content))
        });
        let (save, content) = saves
            .next()
            .ok_or("no matching executed save with an eligible receipt")?;
        if saves.next().is_some() {
            return Err("ambiguous memory save receipts");
        }
        let id = save
            .result
            .as_ref()
            .and_then(|v| v["memory_id"].as_str())
            .filter(|id| !id.trim().is_empty())
            .ok_or("missing memory ID")?;
        let turn = save.turn.ok_or("missing memory save turn")?;
        let next = turn.checked_add(1).ok_or("invalid memory save turn")?;
        let one_event = |kind: &str, turn: u32| {
            let mut events = self
                .events
                .iter()
                .filter(|e| e.event_type == kind && e.raw["turn"] == turn);
            let event = events.next()?;
            events.next().is_none().then_some(&event.raw)
        };
        let owner = |turn| one_event("turn", turn).and_then(event_run_id);
        let run = save.run_id.as_deref().ok_or("missing memory save run")?;
        if owner(turn) != Some(run) {
            return Err("memory save does not belong to its user turn");
        }
        let trace = one_event("context_assembly_recorded", next)
            .ok_or("expected one context trace on the next user turn")?;
        let follow = owner(next).ok_or("missing or ambiguous next user turn")?;
        if follow == run || event_run_id(trace) != Some(follow) {
            return Err("context trace does not belong to the next user turn");
        }
        let prompt =
            SystemPromptBreakdown::deserialize(&trace["context_assembly_trace"]["system_prompt"])
                .map_err(|_| "missing or invalid context breakdown")?;
        let notes = prompt
            .admitted_memories()
            .ok_or("memory admission not recorded")?;
        let note = notes
            .iter()
            .find(|note| note.memory_id == id && note.memory_type == memory_type && !note.is_topic)
            .ok_or("saved memory missing from the next prompt")?;
        if note.content_preview.contains(marker) {
            return Ok(());
        }

        // A display preview can end before the marker. Require evidence for
        // the entire saved text as rendered by the opening index, never just
        // an ID, token estimate or matching prefix.
        let text = astra_tools::memoria::memory_index_text(content);
        let expected = MemoryInjection::from_excerpt(id, memory_type, &text, 0.0);
        if !text.contains(marker)
            || note.excerpt_sha256.is_none()
            || note.excerpt_sha256 != expected.excerpt_sha256
            || note.content_preview != expected.content_preview
        {
            return Err("next-turn memory excerpt does not confirm the saved content");
        }
        Ok(())
    }

    /// A store receipt may refer to a pre-existing record. Only the CLI's
    /// authorized read can confirm session ownership before deletion.
    pub fn memory_cleanup_candidates(&self) -> Result<Vec<String>, &'static str> {
        use astra_tools::memory_tool_contract::{ForgetTarget, forget_target};
        let calls = self.execution_tool_calls()?;
        // A turn summary can reveal missing rounds, but cannot authorize cleanup.
        let rounds = calls
            .iter()
            .filter(|(call, _, _)| call.name == "memory")
            .map(|(call, _, _)| ((call.run_id.as_deref(), call.call_id.as_deref()), call))
            .collect::<std::collections::HashMap<_, _>>();
        for event in self
            .events
            .iter()
            .filter(|event| matches!(event.event_type.as_str(), "turn" | "turn_error"))
        {
            for record in event.raw["tool_calls"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|r| r["name"] == "memory")
            {
                let key = (event_run_id(&event.raw), record["tool_call_id"].as_str());
                let call = rounds
                    .get(&key)
                    .ok_or("memory turn lacks matching round evidence")?;
                if record_outcome_is_unknown(record) && !call.outcome_is_unknown()
                    || record["execution_ok"] == true
                        && call.runtime_metadata["execution_ok"] != true
                        && call.ok != Some(true)
                {
                    return Err("incomplete memory execution evidence");
                }
            }
        }
        let mut ids = std::collections::BTreeSet::new();
        for (call, _, _) in calls {
            if call.name != "memory" {
                continue;
            }
            // Delivery can fail after execution. Never treat a missing receipt
            // for a completed side effect as proof that no write occurred.
            if !call.outcome_is_unknown() {
                let executed = match &call.runtime_metadata["execution_ok"] {
                    serde_json::Value::Null => call.ok == Some(true),
                    serde_json::Value::Bool(ok) => *ok,
                    _ => return Err("invalid memory execution outcome"),
                };
                if !executed || call.runtime_metadata["disposition"] != "executed" {
                    continue;
                }
            }
            let args = call.arguments.as_ref().ok_or("missing memory arguments")?;
            let action = args["action"].as_str().ok_or("missing memory action")?;
            if matches!(action, "recall" | "expand" | "profile") {
                continue;
            }
            if call.outcome_is_unknown() {
                return Err("memory mutation outcome unknown");
            }
            let receipt = call.result.ok_or("missing memory receipt")?;
            if receipt["status"] != "completed" {
                return Err("memory mutation not confirmed");
            }
            let id = || {
                receipt["memory_id"]
                    .as_str()
                    .filter(|id| !id.is_empty())
                    .ok_or("missing memory ID")
            };
            match action {
                "remember" => {
                    ids.insert(id()?.to_owned());
                }
                "update" => {
                    let new = id()?;
                    let old = args["memory_id"]
                        .as_str()
                        .ok_or("unattributed memory correction")?;
                    if old != new && ids.contains(old) {
                        if receipt["replaces_memory_id"] != old {
                            return Err("unconfirmed memory replacement");
                        }
                        ids.remove(old);
                        ids.insert(new.to_owned());
                    }
                }
                "forget" => {
                    let ForgetTarget::Ids(deleted) = forget_target(args)? else {
                        return Err("unattributed memory deletion");
                    };
                    for id in deleted {
                        ids.remove(&id);
                    }
                }
                _ => return Err("untrackable memory mutation"),
            }
        }
        Ok(ids.into_iter().collect())
    }
}

fn session_artifact_dir_for_path(session_id: &str, journal_path: &Path) -> Option<PathBuf> {
    let file_name = journal_path.file_name()?.to_str()?;
    let candidate = if file_name == "step_events.jsonl" {
        journal_path.parent()?.to_path_buf()
    } else if file_name == format!("{session_id}.jsonl") {
        journal_path.parent()?.join(session_id)
    } else {
        return None;
    };
    candidate.is_dir().then_some(candidate)
}

/// Resolve persisted results against the exact artifact root that produced
/// each journal before owner captures are merged. Only the typed journal
/// descriptor is authority; the provider-facing display envelope is never
/// parsed to discover a file or identity.
fn materialize_persisted_tool_results(
    events: &mut [JournalEvent],
    session_dir: Option<&Path>,
) -> u32 {
    let mut errors = 0_u32;
    for event in events.iter_mut() {
        if !matches!(event.event_type.as_str(), "turn" | "llm_round") {
            continue;
        }
        let event_run_id = nested_tool_run_id(event).to_string();
        let Some(records) = event
            .raw
            .get_mut("tool_calls")
            .and_then(serde_json::Value::as_array_mut)
        else {
            continue;
        };
        for record in records {
            let Some(descriptor_value) = record.get("result_artifact") else {
                continue;
            };
            let Ok(descriptor) = serde_json::from_value::<
                astra_services::session_journal::ToolResultArtifactDescriptor,
            >(descriptor_value.clone()) else {
                errors = errors.saturating_add(1);
                continue;
            };
            let Some(call_id) = record
                .get("tool_call_id")
                .or_else(|| record.get("call_id"))
                .and_then(serde_json::Value::as_str)
                .map(str::to_string)
            else {
                errors = errors.saturating_add(1);
                continue;
            };
            if event_run_id == "legacy-unscoped" {
                errors = errors.saturating_add(1);
                continue;
            }
            let Some(result_key) = (if record.get("result_full").is_some() {
                Some("result_full")
            } else if record.get("result").is_some() {
                Some("result")
            } else {
                None
            }) else {
                errors = errors.saturating_add(1);
                continue;
            };
            if descriptor.call_id != call_id || descriptor.run_id != event_run_id {
                errors = errors.saturating_add(1);
                continue;
            }
            let Some(session_dir) = session_dir else {
                errors = errors.saturating_add(1);
                continue;
            };
            match astra_turn_core::tool::result::storage::read_verified_persisted_result(
                session_dir,
                &descriptor,
                MAX_STRUCTURED_TOOL_RESULT_BYTES as u64,
            ) {
                Ok(full) => {
                    record[result_key] = serde_json::Value::String(full);
                }
                Err(_) => errors = errors.saturating_add(1),
            }
        }
    }
    errors
}

/// Extract the producer-owned invocation binding from either journal family.
/// Canonical session events carry RFC3339 `ts` plus metadata.run_id. Typed
/// StepEvent artifacts carry run_id and epoch-ms created_at on the event
/// itself. No session/task/step label is accepted as a substitute identity.
pub(crate) fn event_invocation_binding(
    raw: &serde_json::Value,
) -> Option<(&str, chrono::DateTime<chrono::Utc>)> {
    let run_id = event_run_id(raw)?;
    Some((run_id, event_timestamp(raw)?))
}

/// Producer UTC wall-clock time shared by canonical and typed step rows.
/// This permits captured-time comparison across merged artifacts, not a
/// causal ordering guarantee across producers. Invalid/missing time is unknown.
pub(crate) fn event_timestamp(raw: &serde_json::Value) -> Option<chrono::DateTime<chrono::Utc>> {
    let logical = logical_event(raw);

    if let Some(ts) = raw.get("ts").and_then(|value| value.as_str()) {
        let timestamp = chrono::DateTime::parse_from_rfc3339(ts)
            .ok()?
            .with_timezone(&chrono::Utc);
        return Some(timestamp);
    }
    let created_at = logical.get("created_at").and_then(|value| value.as_u64())?;
    let created_at = i64::try_from(created_at).ok()?;
    chrono::DateTime::from_timestamp_millis(created_at)
}

fn logical_event_id(raw: &serde_json::Value) -> Option<&str> {
    let logical = logical_event(raw);
    event_id(logical).or_else(|| event_id(raw))
}

/// Whether an event is a server-owned delegation dispatch whose causal children
/// may be admitted to the same invocation. Completed events must be
/// successful; a failed result cannot authorize arbitrary child identities.
fn is_agent_dispatch_event(raw: &serde_json::Value) -> bool {
    if !is_step_event_type(raw) || logical_event_id(raw).is_none() {
        return false;
    }
    let logical = logical_event(raw);
    match event_type(logical) {
        Some("ToolCallStarted") => {
            let Some(payload) = logical.get("payload") else {
                return false;
            };
            matches!(
                payload.get("tool_name").and_then(serde_json::Value::as_str),
                Some("agent" | "agent_fanout")
            ) && payload
                .get("call_id")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|call_id| !call_id.trim().is_empty())
        }
        Some("ToolCallCompleted") => {
            let Some(payload) = logical.get("payload") else {
                return false;
            };
            matches!(
                payload.get("tool_name").and_then(serde_json::Value::as_str),
                Some("agent" | "agent_fanout")
            ) && payload
                .get("call_id")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|call_id| !call_id.trim().is_empty())
                && payload.get("is_error").and_then(serde_json::Value::as_bool) == Some(false)
        }
        _ => false,
    }
}

/// Extract child run identities only from a complete fanout result whose
/// typed parent identity matches the dispatching run. Truncated previews,
/// malformed JSON, missing per-agent projections, and foreign parent IDs are
/// intentionally non-authorizing.
fn fanout_result_child_run_ids(raw: &serde_json::Value, parent_run_id: &str) -> Vec<String> {
    let logical = logical_event(raw);
    let mut result_values = Vec::new();

    if event_type(logical) == Some("ToolCallCompleted") {
        let Some(payload) = logical.get("payload") else {
            return Vec::new();
        };
        if payload.get("tool_name").and_then(serde_json::Value::as_str) == Some("agent_fanout")
            && payload.get("is_error").and_then(serde_json::Value::as_bool) == Some(false)
            && let Some(result) = embedded_json(payload.get("output"))
        {
            result_values.push(result);
        }
    }

    let mut child_run_ids = Vec::new();
    for result in result_values {
        let Some(fanout) = result.get("fanout").and_then(serde_json::Value::as_object) else {
            continue;
        };
        if fanout
            .get("parent_run_id")
            .and_then(serde_json::Value::as_str)
            != Some(parent_run_id)
        {
            continue;
        }
        // A response has exactly one canonical per-agent projection: launch
        // receipts use `agents`, while result collection uses `results`.
        // Never concatenate these views when a producer accidentally includes
        // both; each child must still be authorized once.
        let per_agent_entries = result
            .get("agents")
            .and_then(serde_json::Value::as_array)
            .filter(|entries| !entries.is_empty())
            .or_else(|| {
                result
                    .get("results")
                    .and_then(serde_json::Value::as_array)
                    .filter(|entries| !entries.is_empty())
            });
        let Some(per_agent_entries) = per_agent_entries else {
            continue;
        };
        for run_id in per_agent_entries.iter().filter_map(|slot| {
            slot.get("run_id")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|run_id| !run_id.is_empty())
        }) {
            if !child_run_ids.iter().any(|seen| seen == run_id) {
                child_run_ids.push(run_id.to_string());
            }
        }
    }
    child_run_ids
}

fn embedded_json(value: Option<&serde_json::Value>) -> Option<serde_json::Value> {
    match value? {
        serde_json::Value::String(text) => serde_json::from_str(text)
            .ok()
            .or_else(|| Some(serde_json::Value::String(text.clone()))),
        value => Some(value.clone()),
    }
}

fn tool_occurrence(
    event: &JournalEvent,
    record: &serde_json::Value,
) -> Option<(u32, u32, Option<String>, Option<bool>)> {
    let turn = event.raw.get("turn")?.as_u64()?.try_into().ok()?;
    let round = record
        .get("round")
        .filter(|value| !value.is_null())
        .or_else(|| {
            (event.event_type == "llm_round")
                .then(|| event.raw.get("round"))
                .flatten()
        })?
        .as_u64()?
        .try_into()
        .ok()?;
    Some((
        turn,
        round,
        record
            .get("batch_id")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned),
        record.get("parallel").and_then(serde_json::Value::as_bool),
    ))
}

fn invalid_tool_records(events: &[JournalEvent], require_receipts: bool) -> bool {
    // A CLI turn can survive without the server journal. A terminal count
    // is a lower bound, never a substitute for the individual call records.
    let mut coverage = std::collections::HashMap::<&str, (u64, u64)>::new();
    let mut seen =
        std::collections::HashMap::<_, (&str, String, [Option<&serde_json::Value>; 8])>::new();
    let mut occurrences = std::collections::HashMap::<_, (Option<String>, Option<bool>)>::new();
    for event in events {
        match event.event_type.as_str() {
            "turn" | "turn_error" => {
                if let Some(run) = event_run_id(&event.raw) {
                    let (expected, _) = coverage.entry(run).or_default();
                    for count in [
                        event.raw.get("tool_count"),
                        event.raw.pointer("/tool_outcomes/requested"),
                    ] {
                        if let Some(n) = count.and_then(serde_json::Value::as_u64) {
                            *expected = (*expected).max(n);
                        }
                    }
                }
            }
            "llm_round" => {}
            _ => continue,
        }
        let Some(records) = event
            .raw
            .get("tool_calls")
            .and_then(|value| value.as_array())
        else {
            continue;
        };
        for record in records {
            let Some(call_id) = record
                .get("tool_call_id")
                .or_else(|| record.get("call_id"))
                .and_then(|value| value.as_str())
                .filter(|value| !value.trim().is_empty())
            else {
                continue;
            };
            let Some(name) = record.get("name").and_then(|value| value.as_str()) else {
                return true;
            };
            let result = embedded_json(record.get("result_full").or_else(|| record.get("result")));
            // `error` is a bounded presentation of either the body or its
            // artifact reference. Materialization already verified any
            // external body. Compare that complete failure rather than two
            // legitimate previews; error-only evidence stays strict.
            let complete_failure = record.get("ok").and_then(serde_json::Value::as_bool)
                == Some(false)
                && result.as_ref().is_some_and(|result| !result.is_null());
            let fingerprint = serde_json::to_string(&serde_json::json!({
                "ok": record.get("ok"),
                "arguments": embedded_json(record.get("args_full").or_else(|| record.get("args"))),
                "result": result,
                "error": (!complete_failure).then(|| record.get("error")).flatten(),
            }))
            .unwrap_or_default();
            let identity = (event_run_id(&event.raw), call_id);
            if let Some((turn, round, batch, parallel)) = tool_occurrence(event, record) {
                let previous = occurrences
                    .entry((identity, turn, round))
                    .or_insert((None, None));
                if matches!((&previous.0, &batch), (Some(a), Some(b)) if a != b)
                    || matches!((previous.1, parallel), (Some(a), Some(b)) if a != b)
                {
                    return true;
                }
                if batch.is_some() {
                    previous.0 = batch;
                }
                if parallel.is_some() {
                    previous.1 = parallel;
                }
            }
            // Authorized projections may omit retained facts, but two
            // explicit values for one invocation identity must agree.
            let descriptors = [
                "result_artifact",
                "work_attribution",
                "execution_ok",
                "disposition",
                "error_kind",
                "pre_dispatch_rejection",
                "exit_semantics",
                "result_class",
            ]
            .map(|field| record.get(field).filter(|value| !value.is_null()));
            let retained = if let Some((tool, existing, previous)) = seen.get(&identity) {
                if *tool != name
                    || existing != &fingerprint
                    || previous
                        .iter()
                        .zip(descriptors.iter())
                        .any(|(a, b)| matches!((a, b), (Some(a), Some(b)) if a != b))
                {
                    return true;
                }
                std::array::from_fn(|index| descriptors[index].or(previous[index]))
            } else {
                if let Some(run) = identity.0 {
                    coverage.entry(run).or_default().1 += 1;
                }
                descriptors
            };
            seen.insert(identity, (name, fingerprint, retained));
        }
    }
    if require_receipts
        && coverage
            .values()
            .any(|(expected, observed)| expected > observed)
    {
        return true;
    }
    // Child and interrupted runs can have step events without a terminal
    // turn. Check their identities after joining all owners, in either order.
    let mut previews = std::collections::HashMap::new();
    events.iter().any(|event| {
        if !matches!(
            event.event_type.as_str(),
            "ToolCallStarted" | "ToolCallCompleted" | "ToolCallFailed" | "ToolCallSkipped"
        ) {
            return false;
        }
        let payload = &logical_event(&event.raw)["payload"];
        let (Some(call_id), Some(name)) =
            (payload["call_id"].as_str(), payload["tool_name"].as_str())
        else {
            return true;
        };
        let key = (event_run_id(&event.raw), call_id);
        if call_id.trim().is_empty()
            || name.trim().is_empty()
            || (require_receipts && key.0.is_none_or(|run| run.trim().is_empty()))
        {
            return true;
        }
        match seen.get(&key) {
            Some((recorded, _, _)) => name != *recorded,
            None => {
                require_receipts
                    || previews
                        .insert(key, name)
                        .is_some_and(|previous| previous != name)
            }
        }
    })
}

fn nested_tool_run_id(event: &JournalEvent) -> &str {
    event_run_id(&event.raw).unwrap_or("legacy-unscoped")
}

fn event_run_id(raw: &serde_json::Value) -> Option<&str> {
    let logical = logical_event(raw);
    logical
        .get("run_id")
        .and_then(|value| value.as_str())
        .or_else(|| {
            raw.get("metadata")
                .and_then(|metadata| metadata.get("run_id"))
                .and_then(|value| value.as_str())
        })
        .or_else(|| {
            raw.get("producer_scope")
                .and_then(|scope| scope.get("run_id"))
                .and_then(|value| value.as_str())
        })
        .or_else(|| raw.get("run_id").and_then(|value| value.as_str()))
        .or_else(|| {
            logical
                .get("payload")
                .and_then(|payload| payload.get("trace_context"))
                .and_then(|context| context.get("run_id"))
                .and_then(|value| value.as_str())
        })
        .filter(|value| !value.trim().is_empty())
}

/// Resolve artifacts only inside the explicitly authorized owner roots.
///
/// The journal writer owns this layout decision. Reusing its public path API
/// keeps the harness in lock-step with storage layout changes without granting
/// an explicit-owner read access to a global fallback namespace.
fn session_artifact_paths_for_owners(
    session_id: &str,
    owner_scopes: &[astra_services::OwnerScope],
) -> Vec<PathBuf> {
    if astra_services::session_journal::validate_session_id(session_id).is_err() {
        return Vec::new();
    }
    let mut candidates = Vec::with_capacity(owner_scopes.len().saturating_mul(2));
    for owner_scope in owner_scopes {
        let Ok(scoped_journal) =
            astra_services::session_journal::journal_file_path_for_owner(owner_scope, session_id)
        else {
            continue;
        };
        let scoped_steps = scoped_journal
            .parent()
            .expect("session journal path always has a parent")
            .join(session_id)
            .join("step_events.jsonl");
        candidates.push(scoped_journal);
        candidates.push(scoped_steps);
    }
    let mut unique = Vec::with_capacity(candidates.len());
    for path in candidates {
        if !unique.contains(&path) {
            unique.push(path);
        }
    }
    unique
}

/// Return the logical event carried by a storage envelope.
///
/// `step_events.jsonl` moved from a direct `{event_type, payload}` shape to
/// `{artifact_kind: "step_event", payload: {event_type, payload}}`. Consumers
/// reason about the logical event in both cases, so unwrap only the explicit
/// artifact envelope and leave all legacy journal records unchanged.
pub(crate) fn logical_event(value: &serde_json::Value) -> &serde_json::Value {
    if value.get("artifact_kind").and_then(|kind| kind.as_str()) == Some("step_event") {
        value.get("payload").unwrap_or(value)
    } else {
        value
    }
}

/// Return the discriminator from either journal representation. A syntactically
/// valid JSON value without a non-empty discriminator is not an event: keeping
/// it would make a truncated/foreign payload look like complete evidence.
fn event_type(value: &serde_json::Value) -> Option<&str> {
    let object = value.as_object()?;
    ["type", "event_type"]
        .into_iter()
        .filter_map(|key| object.get(key).and_then(|value| value.as_str()))
        .find(|value| !value.trim().is_empty())
}

fn is_step_event_type(value: &serde_json::Value) -> bool {
    value.get("artifact_kind").and_then(|kind| kind.as_str()) == Some("step_event")
        || ["event_type", "type"].into_iter().any(|key| {
            let Some(kind) = value.get(key).and_then(serde_json::Value::as_str) else {
                return false;
            };
            use astra_pipeline::step_protocol::StepEventType;
            use serde::de::value::StrDeserializer;

            StepEventType::deserialize(StrDeserializer::<serde::de::value::Error>::new(kind))
                .is_ok()
        })
}

/// Stable identity for the current step-event protocol. Legacy session
/// journal events do not carry an event id, so the caller may use an exact
/// payload fingerprint when merging those records. Step events, however, are
/// required to carry `event_id` so counters can be deduplicated across owner
/// artifacts without guessing from turn numbers.
fn event_id(value: &serde_json::Value) -> Option<&str> {
    let object = value.as_object()?;
    object
        .get("event_id")
        .and_then(|value| value.as_str())
        .filter(|value| !value.trim().is_empty())
}

fn logical_with_event_id(value: &serde_json::Value) -> serde_json::Value {
    let logical = logical_event(value);
    let id = event_id(value).or_else(|| event_id(logical));
    let mut logical = logical.clone();
    if let Some(id) = id
        && let Some(object) = logical.as_object_mut()
        && !object.contains_key("event_id")
    {
        object.insert("event_id".into(), serde_json::Value::String(id.into()));
    }
    logical
}

fn canonical_json(value: &serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(fields) => {
            let mut ordered = std::collections::BTreeMap::new();
            for (key, value) in fields {
                ordered.insert(key.clone(), canonical_json(value));
            }
            serde_json::Value::Object(ordered.into_iter().collect())
        }
        serde_json::Value::Array(values) => {
            serde_json::Value::Array(values.iter().map(canonical_json).collect())
        }
        _ => value.clone(),
    }
}

fn canonical_event_fingerprint(value: &serde_json::Value) -> String {
    serde_json::to_string(&canonical_json(value)).unwrap_or_default()
}

/// Fingerprint the payload that is authoritative for typed legacy identities.
///
/// A live/persisted `pipeline_feedback` mirror is allowed to differ in its
/// transport envelope (`ts`, producer wrapper, and journal ordering), but it
/// must agree on the complete typed runtime frame. Comparing the whole
/// envelope would turn an expected mirror into a false integrity conflict;
/// comparing only a ratio or display field would hide a real disagreement.
fn canonical_event_fingerprint_for_identity(value: &serde_json::Value) -> String {
    if typed_legacy_event_identity(value).is_some()
        && let Some(runtime_feedback) = logical_event(value)
            .get("metadata")
            .and_then(|metadata| metadata.get("runtime_feedback"))
    {
        return canonical_event_fingerprint(&serde_json::json!({
            "type": "pipeline_feedback",
            "runtime_feedback": runtime_feedback,
        }));
    }
    canonical_event_fingerprint(value)
}

fn legacy_event_is_valid(value: &serde_json::Value, session_id: &str) -> bool {
    let Ok(event) =
        serde_json::from_value::<astra_services::session_journal::JournalEvent>(value.clone())
    else {
        return false;
    };
    if event.ts.trim().is_empty() {
        return false;
    }
    event
        .session_id
        .as_deref()
        .is_none_or(|event_session| event_session == session_id)
}

fn legacy_event_identity(value: &serde_json::Value) -> Option<String> {
    let object = value.as_object()?;
    let event_type = event_type(value)?;
    let ts = object.get("ts")?.as_str()?;
    let session_id = object
        .get("session_id")
        .and_then(|value| value.as_str())
        .unwrap_or("");
    let producer_run = object
        .get("producer_scope")
        .and_then(|scope| scope.get("run_id"))
        .and_then(|value| value.as_str())
        .unwrap_or("");
    let turn = object
        .get("turn")
        .and_then(|value| value.as_u64())
        .map(|value| value.to_string())
        .unwrap_or_default();
    let agentic_step = object
        .get("agentic_step")
        .and_then(|value| value.as_u64())
        .map(|value| value.to_string())
        .unwrap_or_default();
    // Concurrent children can share a timestamp and producer. Their recorded
    // execution identity distinguishes facts; other attributes remain subject
    // to the full-payload conflict check.
    let child_run = if matches!(event_type, "agent_spawned" | "agent_terminated") {
        object
            .get("metadata")
            .and_then(|metadata| metadata.get("run_id"))
            .and_then(|value| value.as_str())
            .unwrap_or("")
    } else {
        ""
    };
    Some(format!(
        "legacy:{event_type}|{ts}|{session_id}|{producer_run}|{turn}|{agentic_step}|{child_run}"
    ))
}

/// Return a stable identity for legacy envelopes that carry a typed
/// producer/request identity inside their metadata.
///
/// Pipeline feedback is emitted both on the live stream and when the
/// canonical turn buffer is persisted. Those mirrors can have different
/// envelope timestamps, so timestamp-based legacy identity would count one
/// physical provider request twice. The request id is the authority here;
/// it is already bound to the session/run and is not inferred from display
/// text or token values.
fn typed_legacy_event_identity(value: &serde_json::Value) -> Option<String> {
    let logical = logical_event(value);
    if event_type(logical) != Some("pipeline_feedback") {
        return None;
    }
    let runtime_feedback = logical
        .get("metadata")
        .and_then(|metadata| metadata.get("runtime_feedback"))?;
    let identity = runtime_feedback.get("identity")?;
    let request = identity.get("request")?;
    let request_id = request
        .get("request_id")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|id| !id.is_empty())?;
    let session_id = identity
        .get("session_id")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .unwrap_or_default();
    let run_id = identity
        .get("run_id")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .unwrap_or_default();
    Some(format!(
        "typed:pipeline_feedback|session={session_id}|run={run_id}|request={request_id}"
    ))
}

fn event_identity_key(value: &serde_json::Value) -> String {
    event_id(value)
        .map(|id| format!("step:{id}"))
        .or_else(|| typed_legacy_event_identity(value))
        .or_else(|| legacy_event_identity(value))
        .unwrap_or_else(|| format!("raw:{}", canonical_event_fingerprint(value)))
}

fn valid_step_event_shape(value: &serde_json::Value) -> bool {
    // The journal reader and the typed step decoder must agree on the event.
    if event_type(value) != value.get("event_type").and_then(serde_json::Value::as_str) {
        return false;
    }
    let Ok(event) =
        serde_json::from_value::<astra_pipeline::step_protocol::StepEvent>(value.clone())
    else {
        return false;
    };
    if event.event_id.trim().is_empty()
        || event.run_id.trim().is_empty()
        || event.step_id.trim().is_empty()
    {
        return false;
    }
    if event.caused_by.iter().any(|id| id.trim().is_empty()) {
        return false;
    }
    match event.event_type {
        astra_pipeline::step_protocol::StepEventType::ToolCallStarted
        | astra_pipeline::step_protocol::StepEventType::ToolCallCompleted
        | astra_pipeline::step_protocol::StepEventType::ToolCallFailed
        | astra_pipeline::step_protocol::StepEventType::ToolCallSkipped => {
            let Some(payload) = event.payload.as_ref().and_then(|value| value.as_object()) else {
                return false;
            };
            let has_tool_name = payload
                .get("tool_name")
                .and_then(|value| value.as_str())
                .is_some_and(|value| !value.trim().is_empty());
            let has_call_id = payload
                .get("call_id")
                .and_then(|value| value.as_str())
                .is_some_and(|value| !value.trim().is_empty());
            if !has_tool_name || !has_call_id {
                return false;
            }
            if matches!(
                event.event_type,
                astra_pipeline::step_protocol::StepEventType::ToolCallCompleted
                    | astra_pipeline::step_protocol::StepEventType::ToolCallFailed
            ) && (!payload
                .get("cached")
                .is_some_and(serde_json::Value::is_boolean)
                || !payload
                    .get("is_error")
                    .is_some_and(serde_json::Value::is_boolean))
            {
                return false;
            }
        }
        _ => {}
    }
    true
}

/// Load the canonical journal and complementary step events for the local
/// owner. Both paths are resolved through the owner-scoped journal API; this
/// entrypoint never scans the historic global namespace.
pub fn load_session(session_id: &str) -> Option<SessionCapture> {
    load_session_for_owners(session_id, &[astra_services::local_owner_scope()])
}

/// Load complementary artifacts from an explicit, authorized set of owners.
///
/// Local CLI journals are profile-scoped while server-produced step events are
/// account-scoped. Callers that cross that process boundary must supply both
/// identities rather than scanning every owner directory for a matching id.
/// A terminal count and its receipts can come from different owners. Check
/// coverage on the assembled capture, never on the input files separately.
pub fn load_session_for_owners(
    session_id: &str,
    owner_scopes: &[astra_services::OwnerScope],
) -> Option<SessionCapture> {
    let mut captures = session_artifact_paths_for_owners(session_id, owner_scopes)
        .into_iter()
        .filter(|path| path.is_file())
        .filter_map(|path| load_session_from_path(session_id, &path))
        .collect::<Vec<_>>();
    let primary_index = captures
        .iter()
        .enumerate()
        .max_by_key(|(_, capture)| capture.events.len())
        .map(|(index, _)| index)?;
    // The capture is a union, but one path is retained for diagnostics. Point
    // it at the richest contributing artifact instead of whichever owner was
    // listed first; CLI profile journals are often only a thin permission lane
    // while the account-scoped server journal contains the model/tool trace.
    let mut capture = captures.swap_remove(primary_index);
    for additional in captures {
        let mut seen = std::collections::HashMap::<String, String>::new();
        for event in &capture.events {
            let key = event_identity_key(&event.raw);
            seen.insert(key, canonical_event_fingerprint_for_identity(&event.raw));
        }
        for event in additional.events {
            let fingerprint = canonical_event_fingerprint_for_identity(&event.raw);
            let key = event_identity_key(&event.raw);
            match seen.get(&key) {
                Some(existing) if existing == &fingerprint => {
                    // The same owner-mirrored event is already represented.
                }
                Some(_) => {
                    // One stable event id with conflicting payloads cannot be
                    // resolved by the harness. Keep the first copy for
                    // diagnostics, but mark the capture incomplete so no
                    // criterion can certify the ambiguous union.
                    capture.skipped_lines = capture.skipped_lines.saturating_add(1);
                    capture.integrity_errors = capture.integrity_errors.saturating_add(1);
                }
                None => {
                    seen.insert(key, fingerprint);
                    capture.events.push(event);
                }
            }
        }
        capture.skipped_lines = capture
            .skipped_lines
            .saturating_add(additional.skipped_lines);
        capture.dropped_lines = capture
            .dropped_lines
            .saturating_add(additional.dropped_lines);
        capture.integrity_errors = capture
            .integrity_errors
            .saturating_add(additional.integrity_errors);
    }
    Some(capture)
}

/// Maximum journal file size the loader will read. Long-running
/// sessions with tens of thousands of events can legitimately blow
/// past the legacy default; the cap guards against a pathological
/// case pulling a 1GB jsonl into memory + cloning it into every
/// CaseRunReport. Override with
/// `load_session_from_path_with_caps` when a suite needs bigger.
pub const DEFAULT_MAX_JOURNAL_BYTES: u64 = 64 * 1024 * 1024;

/// Maximum events the loader will retain. Beyond this we evict
/// from the head (oldest events) on each insert, so the newest
/// events, such as `ToolCallCompleted` near the end of the run,
/// survive in the returned `SessionCapture` even for very long
/// sessions.
pub const DEFAULT_MAX_EVENTS: usize = 100_000;

/// Load a session journal from an explicit path — test seam. Detects
/// both layouts: lines with `type` (legacy) and lines with
/// `event_type` (step-events) both populate `event_type` so criteria
/// don't need to know which layout they got.
///
/// Uses `DEFAULT_MAX_JOURNAL_BYTES` + `DEFAULT_MAX_EVENTS` caps.
/// For custom caps, see `load_session_from_path_with_caps`.
pub fn load_session_from_path(session_id: &str, path: &Path) -> Option<SessionCapture> {
    load_session_from_path_with_caps(
        session_id,
        path,
        DEFAULT_MAX_JOURNAL_BYTES,
        DEFAULT_MAX_EVENTS,
    )
}

/// Cap-configurable version of [`load_session_from_path`] — useful
/// for tests that want to exercise the truncation paths without
/// materializing 64 MiB of jsonl.
pub fn load_session_from_path_with_caps(
    session_id: &str,
    path: &Path,
    max_bytes: u64,
    max_events: usize,
) -> Option<SessionCapture> {
    // Size pre-check: refuse to even try reading a file larger than
    // the cap. A pathological jsonl (wrong file, infinite loop bug)
    // otherwise OOMs via `read_to_string`. Reporting a zero-event
    // capture would mask the anomaly, so we emit a visible stderr
    // warning and return None (callers already treat that as
    // "session unavailable" which now fails criteria strictly).
    if let Ok(meta) = std::fs::metadata(path)
        && meta.len() > max_bytes
    {
        eprintln!(
            "[astra-test] WARNING: session {} journal {} bytes exceeds \
             {}-byte cap; skipping load. Raise with \
             load_session_from_path_with_caps or investigate the runaway.",
            session_id,
            meta.len(),
            max_bytes,
        );
        return None;
    }
    let body = std::fs::read_to_string(path).ok()?;
    let mut events: std::collections::VecDeque<JournalEvent> =
        std::collections::VecDeque::with_capacity(128);
    let mut seen_event_ids = std::collections::HashMap::<String, String>::new();
    let mut integrity_errors: u32 = 0;
    let mut skipped: u32 = 0;
    let mut dropped_from_head: u32 = 0;
    for line in body.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        match serde_json::from_str::<serde_json::Value>(line) {
            Ok(v) => {
                let is_step = is_step_event_type(&v);
                let raw_logical = logical_event(&v);
                if is_step && event_timestamp(raw_logical).is_none() {
                    // StepEvent's u64 representation admits timestamps that
                    // the invocation time domain cannot represent. Reject
                    // them here instead of silently losing them during scope.
                    skipped = skipped.saturating_add(1);
                    integrity_errors = integrity_errors.saturating_add(1);
                    continue;
                }
                if is_step
                    && (event_id(raw_logical).is_none() || !valid_step_event_shape(raw_logical))
                {
                    // Step-event evidence is a typed production artifact. A
                    // discriminator alone is not enough to certify a tool or
                    // lifecycle event; reject partial rows so required
                    // journal criteria fail closed.
                    skipped = skipped.saturating_add(1);
                    continue;
                }
                if !is_step && !legacy_event_is_valid(raw_logical, session_id) {
                    skipped = skipped.saturating_add(1);
                    continue;
                }
                let logical = logical_with_event_id(&v);
                let Some(event_type) = event_type(&logical).map(str::to_string) else {
                    // Valid JSON is not automatically a valid journal event.
                    // Reject scalars, empty objects, and wrong-typed/missing
                    // discriminators as incomplete evidence instead of
                    // retaining an event_type="" placeholder.
                    skipped = skipped.saturating_add(1);
                    continue;
                };
                let identity = event_id(&logical)
                    .map(|id| format!("step:{id}"))
                    .or_else(|| typed_legacy_event_identity(&logical))
                    .or_else(|| legacy_event_identity(&logical));
                if let Some(identity) = identity {
                    let fingerprint = canonical_event_fingerprint_for_identity(&logical);
                    if let Some(existing) = seen_event_ids.get(&identity) {
                        if existing != &fingerprint {
                            skipped = skipped.saturating_add(1);
                            integrity_errors = integrity_errors.saturating_add(1);
                        }
                        continue;
                    }
                    seen_event_ids.insert(identity, fingerprint);
                }
                if events.len() >= max_events {
                    events.pop_front();
                    dropped_from_head = dropped_from_head.saturating_add(1);
                }
                events.push_back(JournalEvent {
                    event_type,
                    raw: logical,
                });
            }
            Err(_) => skipped = skipped.saturating_add(1),
        }
    }
    if dropped_from_head > 0 {
        eprintln!(
            "[astra-test] WARNING: session {session_id} journal truncated to most-recent \
             {max_events} events ({dropped_from_head} older events dropped from the head). \
             Criteria that look for early events may need the uncapped loader."
        );
    }
    let mut events = events.into_iter().collect::<Vec<_>>();
    let artifact_dir = session_artifact_dir_for_path(session_id, path);
    integrity_errors = integrity_errors.saturating_add(materialize_persisted_tool_results(
        &mut events,
        artifact_dir.as_deref(),
    ));
    Some(SessionCapture {
        session_id: session_id.to_string(),
        journal_path: path.to_path_buf(),
        events,
        skipped_lines: skipped,
        dropped_lines: dropped_from_head,
        integrity_errors,
    })
}

#[cfg(test)]
mod tests {

    #[test]
    fn invocation_scope_preserves_unorderable_related_event_uncertainty() {
        use super::{JournalEvent, SessionCapture};
        use serde_json::json;
        for bad in [
            json!({"run_id":"root", "created_at":u64::MAX}),
            json!({"producer_scope":{"run_id":"root"}, "ts":"invalid-time"}),
            json!({"metadata":{"run_id":"root"}}),
        ] {
            let capture = SessionCapture {
                events: vec![
                    JournalEvent {
                        event_type: "LlmRoundFailed".into(),
                        raw: json!({"run_id":"root", "created_at":50}),
                    },
                    JournalEvent {
                        event_type: "LlmRoundFailed".into(),
                        raw: bad,
                    },
                    JournalEvent {
                        event_type: "LlmRoundFailed".into(),
                        raw: json!({"run_id":"unrelated", "created_at":u64::MAX}),
                    },
                ],
                ..Default::default()
            };
            let scoped =
                capture.scoped_to_invocation(&["root".into()], chrono::DateTime::UNIX_EPOCH);
            assert_eq!(scoped.events.len(), 1);
            assert_eq!(scoped.integrity_errors, 1);
            assert!(scoped.has_integrity_errors());
            let scoped_again =
                scoped.scoped_to_invocation(&["root".into()], chrono::DateTime::UNIX_EPOCH);
            assert_eq!(scoped_again.events.len(), 1);
            assert_eq!(scoped_again.integrity_errors, 1);
        }
    }

    #[test]
    fn execution_records_require_names_and_actual_round_witnesses() {
        let record = serde_json::json!({
            "tool_call_id":"a","name":"bash","args_full":"{}",
            "result_full":"{}","ok":true,"disposition":"executed","round":0
        });
        let event = JournalEvent {
            event_type: "llm_round".into(),
            raw: serde_json::json!({
                "turn":1,"round":0,"producer_scope":{"run_id":"root"},"tool_calls":[record]
            }),
        };
        let valid = SessionCapture {
            events: vec![event],
            ..Default::default()
        };
        assert_eq!(valid.execution_tool_calls().unwrap()[0].0.round, Some(0));
        for name in [
            serde_json::Value::Null,
            serde_json::json!(""),
            serde_json::json!("   "),
        ] {
            let mut invalid = valid.clone();
            invalid.events[0].raw["tool_calls"][0]["name"] = name;
            assert!(invalid.execution_tool_calls().is_err());
        }
        let mut missing = valid.clone();
        missing.events[0].raw["tool_calls"][0]
            .as_object_mut()
            .unwrap()
            .remove("name");
        assert!(missing.execution_tool_calls().is_err());
        let mut forged = valid.clone();
        let mut second = forged.events[0].raw["tool_calls"][0].clone();
        second["tool_call_id"] = "b".into();
        second["round"] = 1.into();
        forged.events[0].raw["tool_calls"]
            .as_array_mut()
            .unwrap()
            .push(second.clone());
        assert!(forged.execution_tool_calls().is_err());
        let mut aggregate = valid.clone();
        aggregate.events[0].event_type = "turn".into();
        assert!(aggregate.execution_tool_calls().unwrap().is_empty());
        assert_eq!(aggregate.journal_tool_calls().len(), 1);
        let mut serial = valid.clone();
        let mut next = serial.events[0].clone();
        next.raw["round"] = 1.into();
        next.raw["tool_calls"] = serde_json::json!([second]);
        serial.events.push(next);
        let calls = serial.execution_tool_calls().unwrap();
        assert_eq!(
            calls.iter().map(|c| c.0.round).collect::<Vec<_>>(),
            vec![Some(0), Some(1)]
        );
        assert!(
            SessionCapture::default()
                .execution_tool_calls()
                .unwrap()
                .is_empty()
        );
    }
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn load_session_parses_jsonl_and_counts_events() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s1.jsonl");
        let body = [
            r#"{"type":"llm_request_full","ts":"2026-08-09T00:00:00Z","session_id":"s1"}"#,
            r#"{"type":"llm_round","ts":"2026-08-09T00:00:01Z","session_id":"s1","turn":1}"#,
            r#"{"type":"llm_round","ts":"2026-08-09T00:00:02Z","session_id":"s1","turn":2}"#,
        ]
        .join("\n");
        std::fs::write(&path, body).unwrap();

        let cap = load_session_from_path("s1", &path).unwrap();
        assert_eq!(cap.events.len(), 3);
        assert_eq!(cap.count_events("llm_round"), 2);
        assert_eq!(cap.count_events("llm_request_full"), 1);
        assert_eq!(cap.skipped_lines, 0);
    }

    #[test]
    fn persisted_result_evidence_fails_closed_when_missing_or_cross_run() {
        let dir = tempdir().unwrap();
        let session_id = "s-ambiguous";
        let session_dir = dir.path().join(session_id);
        std::fs::create_dir_all(&session_dir).unwrap();
        let persisted =
            astra_turn_core::tool::result::storage::persist_tool_result_with_descriptor(
                &session_dir,
                "run-a",
                "shared-call",
                "agent_fanout",
                r#"{"result":"original"}"#,
            )
            .unwrap();
        let journal = dir.path().join(format!("{session_id}.jsonl"));
        let event = |run_id: &str| {
            serde_json::json!({
                "type": "turn",
                "ts": "2026-08-09T00:00:00Z",
                "session_id": session_id,
                "turn": 1,
                "producer_scope": {"run_id": run_id},
                "tool_calls": [{
                    "tool_call_id": "shared-call",
                    "name": "agent_fanout",
                    "ok": true,
                    "ms": 1,
                    "result_full": &persisted.replacement,
                    "result_artifact": &persisted.descriptor,
                }],
            })
        };
        std::fs::write(&journal, format!("{}\n", event("run-b"))).unwrap();

        let capture = load_session_from_path(session_id, &journal).expect("capture");
        assert!(capture.has_integrity_errors());
        assert!(capture.journal_tool_calls().is_empty());

        let artifact = only_run_scoped_result_file(&session_dir);
        std::fs::remove_file(artifact).unwrap();
        std::fs::write(&journal, format!("{}\n", event("run-a"))).unwrap();
        let missing = load_session_from_path(session_id, &journal).expect("capture");
        assert!(missing.has_integrity_errors());
        assert!(missing.journal_tool_calls().is_empty());
    }

    #[test]
    fn persisted_result_evidence_rejects_payload_above_the_structured_limit() {
        let dir = tempdir().unwrap();
        let session_id = "s-oversized";
        let session_dir = dir.path().join(session_id);
        std::fs::create_dir_all(&session_dir).unwrap();
        let full = "x".repeat(MAX_STRUCTURED_TOOL_RESULT_BYTES + 1);
        let persisted =
            astra_turn_core::tool::result::storage::persist_tool_result_with_descriptor(
                &session_dir,
                "run-large",
                "large-call",
                "bash",
                &full,
            )
            .expect("persisted result descriptor");
        let journal = dir.path().join(format!("{session_id}.jsonl"));
        let event = serde_json::json!({
            "type": "turn",
            "ts": "2026-08-09T00:00:00Z",
            "session_id": session_id,
            "turn": 1,
            "producer_scope": {"run_id": "run-large"},
            "tool_calls": [{
                "tool_call_id": "large-call",
                "name": "bash",
                "ok": true,
                "ms": 1,
                "result_full": persisted.replacement,
                "result_artifact": persisted.descriptor,
            }],
        });
        std::fs::write(&journal, format!("{event}\n")).unwrap();

        let capture = load_session_from_path(session_id, &journal).expect("capture");
        assert!(capture.has_integrity_errors());
        assert!(capture.journal_tool_calls().is_empty());
    }

    #[test]
    fn persisted_result_evidence_rejects_same_length_content_tampering() {
        let dir = tempdir().unwrap();
        let session_id = "s-tampered";
        let session_dir = dir.path().join(session_id);
        std::fs::create_dir_all(&session_dir).unwrap();
        let original = serde_json::json!({"owner": "original"}).to_string();
        let persisted =
            astra_turn_core::tool::result::storage::persist_tool_result_with_descriptor(
                &session_dir,
                "run-original",
                "call-tampered",
                "agent",
                &original,
            )
            .expect("persisted result descriptor");
        let artifact = only_run_scoped_result_file(&session_dir);
        let stored = std::fs::read_to_string(&artifact).unwrap();
        let tampered = stored.replace("original", "attacker");
        assert_eq!(
            stored.len(),
            tampered.len(),
            "fixture must preserve byte length"
        );
        std::fs::write(artifact, tampered).unwrap();

        let journal = dir.path().join(format!("{session_id}.jsonl"));
        let event = serde_json::json!({
            "type": "turn",
            "ts": "2026-08-09T00:00:00Z",
            "session_id": session_id,
            "turn": 1,
            "producer_scope": {"run_id": "run-original"},
            "tool_calls": [{
                "tool_call_id": "call-tampered",
                "name": "agent",
                "ok": true,
                "ms": 1,
                "result_full": persisted.replacement,
                "result_artifact": persisted.descriptor,
            }],
        });
        std::fs::write(&journal, format!("{event}\n")).unwrap();

        let capture = load_session_from_path(session_id, &journal).expect("capture");
        assert!(capture.has_integrity_errors());
        assert!(capture.journal_tool_calls().is_empty());
    }

    fn only_run_scoped_result_file(session_dir: &Path) -> PathBuf {
        let mut pending = vec![
            astra_turn_core::tool::result::storage::tool_results_dir(session_dir).join("runs"),
        ];
        let mut files = Vec::new();
        while let Some(path) = pending.pop() {
            for entry in std::fs::read_dir(path).expect("run-scoped result directory") {
                let path = entry.expect("run-scoped result entry").path();
                if path.is_dir() {
                    pending.push(path);
                } else if path.is_file() {
                    files.push(path);
                }
            }
        }
        assert_eq!(
            files.len(),
            1,
            "fixture must contain one authoritative result"
        );
        files.pop().unwrap()
    }

    #[test]
    fn persisted_display_envelope_is_not_materialization_authority() {
        let dir = tempdir().unwrap();
        let session_id = "s-display-only";
        let session_dir = dir.path().join(session_id);
        std::fs::create_dir_all(&session_dir).unwrap();
        let replacement =
            astra_turn_core::tool::result::storage::persist_tool_result_with_descriptor(
                &session_dir,
                "run-display-only",
                "call-display-only",
                "agent",
                r#"{"private":"artifact bytes"}"#,
            )
            .unwrap()
            .replacement;
        let journal = dir.path().join(format!("{session_id}.jsonl"));
        let event = serde_json::json!({
            "type": "turn",
            "ts": "2026-08-09T00:00:00Z",
            "session_id": session_id,
            "turn": 1,
            "producer_scope": {"run_id": "run-display-only"},
            "tool_calls": [{
                "tool_call_id": "call-display-only",
                "name": "agent",
                "ok": true,
                "ms": 1,
                "result_full": replacement,
            }],
        });
        std::fs::write(&journal, format!("{event}\n")).unwrap();

        let capture = load_session_from_path(session_id, &journal).expect("capture");
        assert!(!capture.has_integrity_errors());
        let calls = capture.journal_tool_calls();
        let result = calls[0]
            .result
            .as_ref()
            .and_then(serde_json::Value::as_str)
            .expect("display-only result remains display text");
        assert!(result.contains("<persisted-output>"));
    }

    #[test]
    fn canonical_run_evidence_requires_matching_run_id_and_fresh_timestamp() {
        let started_at = chrono::DateTime::parse_from_rfc3339("2026-08-09T00:00:02Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let capture = SessionCapture {
            session_id: "s".into(),
            journal_path: PathBuf::from("/fake"),
            events: vec![
                JournalEvent {
                    event_type: "turn".into(),
                    raw: serde_json::json!({
                        "type": "turn",
                        "ts": "2026-08-09T00:00:01Z",
                        "metadata": {"run_id": "old"},
                        "turn": 1
                    }),
                },
                JournalEvent {
                    event_type: "turn".into(),
                    raw: serde_json::json!({
                        "type": "turn",
                        "ts": "2026-08-09T00:00:03Z",
                        "metadata": {"run_id": "new"},
                        "turn": 2
                    }),
                },
            ],
            skipped_lines: 0,
            dropped_lines: 0,
            integrity_errors: 0,
        };
        assert!(!capture.has_canonical_run_evidence_since("old", started_at));
        assert!(capture.has_canonical_run_evidence_since("new", started_at));
        assert!(!capture.has_canonical_run_evidence_since("missing", started_at));
    }

    #[test]
    fn scoped_invocation_preserves_typed_step_events_and_drops_old_runs() {
        let started_at = chrono::DateTime::parse_from_rfc3339("2026-08-09T00:00:02Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let current_ms = started_at.timestamp_millis() as u64 + 1_000;
        let capture = SessionCapture {
            session_id: "s".into(),
            journal_path: PathBuf::from("/fake"),
            events: vec![
                JournalEvent {
                    event_type: "ToolCallCompleted".into(),
                    raw: serde_json::json!({
                        "event_id": "old-tool",
                        "run_id": "old-run",
                        "event_type": "ToolCallCompleted",
                        "step_id": "old-step",
                        "caused_by": [],
                        "created_at": 1_754_697_601_000u64,
                        "payload": {
                            "tool_name": "read_file",
                            "call_id": "old-call",
                            "cached": false,
                            "is_error": false
                        }
                    }),
                },
                JournalEvent {
                    event_type: "StepCompleted".into(),
                    raw: serde_json::json!({
                        "event_id": "current-step",
                        "run_id": "current-run",
                        "event_type": "StepCompleted",
                        "step_id": "current-step",
                        "caused_by": [],
                        "created_at": current_ms,
                        "payload": {}
                    }),
                },
                JournalEvent {
                    event_type: "pipeline_feedback".into(),
                    raw: serde_json::json!({
                        "type": "pipeline_feedback",
                        "ts": "2026-08-09T00:00:03Z",
                        "session_id": "s",
                        "producer_scope": {"run_id": "current-run"},
                        "turn": 2,
                        "metadata": {"cache_hit_ratio": 0.9}
                    }),
                },
            ],
            skipped_lines: 0,
            dropped_lines: 0,
            integrity_errors: 0,
        };
        // The old run has a preview without its receipt. It cannot prove
        // execution, but it also cannot disqualify the current invocation.
        assert!(capture.has_integrity_errors());
        let scoped = capture.scoped_to_invocation(&["current-run".into()], started_at);
        assert!(!scoped.has_integrity_errors());
        assert_eq!(scoped.count_events("ToolCallCompleted"), 0);
        assert_eq!(scoped.count_events("StepCompleted"), 1);
        assert_eq!(scoped.count_events("pipeline_feedback"), 1);
    }

    #[test]
    fn scoped_invocation_follows_typed_fanout_causality_to_child_tools() {
        let started_at = chrono::DateTime::parse_from_rfc3339("2026-08-09T00:00:02Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let root_ms = started_at.timestamp_millis() as u64 + 1_000;
        let child_ms = root_ms + 1;
        let capture = SessionCapture {
            session_id: "fanout-session".into(),
            journal_path: PathBuf::from("/fake"),
            events: vec![
                JournalEvent {
                    event_type: "ToolCallStarted".into(),
                    raw: serde_json::json!({
                        "event_id": "fanout-start",
                        "run_id": "root-run",
                        "event_type": "ToolCallStarted",
                        "step_id": "root-step",
                        "caused_by": [],
                        "created_at": root_ms,
                        "payload": {
                            "tool_name": "agent_fanout",
                            "call_id": "fanout-call"
                        }
                    }),
                },
                JournalEvent {
                    event_type: "StepCreated".into(),
                    raw: serde_json::json!({
                        "event_id": "child-created",
                        "run_id": "child-run",
                        "event_type": "StepCreated",
                        "step_id": "child-step",
                        "caused_by": ["fanout-start"],
                        "created_at": child_ms,
                        "payload": {}
                    }),
                },
                JournalEvent {
                    event_type: "ToolCallCompleted".into(),
                    raw: serde_json::json!({
                        "event_id": "root-read",
                        "run_id": "root-run",
                        "event_type": "ToolCallCompleted",
                        "step_id": "root-step",
                        "caused_by": ["fanout-start"],
                        "created_at": child_ms,
                        "payload": {
                            "tool_name": "read_file",
                            "call_id": "root-read-call",
                            "cached": false,
                            "is_error": false
                        }
                    }),
                },
                JournalEvent {
                    event_type: "ToolCallCompleted".into(),
                    raw: serde_json::json!({
                        "event_id": "child-read",
                        "run_id": "child-run",
                        "event_type": "ToolCallCompleted",
                        "step_id": "child-step",
                        "caused_by": ["child-created"],
                        "created_at": child_ms + 1,
                        "payload": {
                            "tool_name": "read_file",
                            "call_id": "read-call",
                            "cached": false,
                            "is_error": false
                        }
                    }),
                },
                JournalEvent {
                    event_type: "ToolCallCompleted".into(),
                    raw: serde_json::json!({
                        "event_id": "foreign-read",
                        "run_id": "unrelated-run",
                        "event_type": "ToolCallCompleted",
                        "step_id": "foreign-step",
                        "caused_by": [],
                        "created_at": child_ms + 2,
                        "payload": {
                            "tool_name": "read_file",
                            "call_id": "foreign-read-call",
                            "cached": false,
                            "is_error": false
                        }
                    }),
                },
            ],
            skipped_lines: 0,
            dropped_lines: 0,
            integrity_errors: 0,
        };

        let scoped = capture.scoped_to_invocation(&["root-run".into()], started_at);
        assert_eq!(scoped.count_events("ToolCallStarted"), 1);
        assert_eq!(scoped.count_events("StepCreated"), 1);
        assert_eq!(scoped.count_events("ToolCallCompleted"), 2);
        assert!(scoped.has_integrity_errors());
        assert_eq!(scoped.tools_invoked(), vec!["read_file"]);
        assert_eq!(
            scoped.causal_child_tool_call_count("agent_fanout", "read_file"),
            1
        );
        assert!(!scoped.events.iter().any(|event| {
            event.raw.get("run_id").and_then(serde_json::Value::as_str) == Some("unrelated-run")
        }));
    }

    #[test]
    fn scoped_invocation_follows_canonical_agent_lifecycle_children() {
        let started_at = chrono::DateTime::parse_from_rfc3339("2026-08-09T00:00:02Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let capture = SessionCapture {
            session_id: "canonical-fanout-session".into(),
            journal_path: PathBuf::from("/fake"),
            events: vec![
                JournalEvent {
                    event_type: "agent_spawned".into(),
                    raw: serde_json::json!({
                        "type": "agent_spawned",
                        "ts": "2026-08-09T00:00:03Z",
                        "session_id": "canonical-fanout-session",
                        "metadata": {
                            "parent_run_id": "root-run",
                            "run_id": "child-a",
                            "agent_type": "explore"
                        }
                    }),
                },
                JournalEvent {
                    event_type: "agent_spawned".into(),
                    raw: serde_json::json!({
                        "type": "agent_spawned",
                        "ts": "2026-08-09T00:00:03Z",
                        "session_id": "canonical-fanout-session",
                        "metadata": {
                            "parent_run_id": "root-run",
                            "run_id": "child-b",
                            "agent_type": "explore"
                        }
                    }),
                },
                JournalEvent {
                    event_type: "agent_terminated".into(),
                    raw: serde_json::json!({
                        "type": "agent_terminated",
                        "ts": "2026-08-09T00:00:04Z",
                        "session_id": "canonical-fanout-session",
                        "metadata": {
                            "run_id": "child-a",
                            "status": "completed"
                        }
                    }),
                },
                JournalEvent {
                    event_type: "agent_terminated".into(),
                    raw: serde_json::json!({
                        "type": "agent_terminated",
                        "ts": "2026-08-09T00:00:04Z",
                        "session_id": "canonical-fanout-session",
                        "metadata": {
                            "run_id": "child-b",
                            "status": "completed"
                        }
                    }),
                },
                JournalEvent {
                    event_type: "agent_spawned".into(),
                    raw: serde_json::json!({
                        "type": "agent_spawned",
                        "ts": "2026-08-09T00:00:03Z",
                        "session_id": "canonical-fanout-session",
                        "metadata": {
                            "parent_run_id": "foreign-root",
                            "run_id": "foreign-child",
                            "agent_type": "explore"
                        }
                    }),
                },
                JournalEvent {
                    event_type: "agent_terminated".into(),
                    raw: serde_json::json!({
                        "type": "agent_terminated",
                        "ts": "2026-08-09T00:00:04Z",
                        "session_id": "canonical-fanout-session",
                        "metadata": {
                            "run_id": "foreign-child",
                            "status": "completed"
                        }
                    }),
                },
            ],
            skipped_lines: 0,
            dropped_lines: 0,
            integrity_errors: 0,
        };

        let scoped = capture.scoped_to_invocation(&["root-run".into()], started_at);
        assert_eq!(scoped.count_events("agent_spawned"), 2);
        assert_eq!(scoped.count_events("agent_terminated"), 2);
        assert!(!scoped.events.iter().any(|event| {
            event
                .raw
                .get("metadata")
                .and_then(|metadata| metadata.get("run_id"))
                .and_then(serde_json::Value::as_str)
                == Some("foreign-child")
        }));
    }

    #[test]
    fn scoped_invocation_follows_typed_single_agent_causality_to_child_tools() {
        let started_at = chrono::DateTime::parse_from_rfc3339("2026-08-09T00:00:02Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let root_ms = started_at.timestamp_millis() as u64 + 1_000;
        let capture = SessionCapture {
            session_id: "agent-session".into(),
            journal_path: PathBuf::from("/fake"),
            events: vec![
                JournalEvent {
                    event_type: "ToolCallStarted".into(),
                    raw: serde_json::json!({
                        "event_id": "agent-start",
                        "run_id": "root-run",
                        "event_type": "ToolCallStarted",
                        "step_id": "root-step",
                        "caused_by": [],
                        "created_at": root_ms,
                        "payload": {"tool_name": "agent", "call_id": "agent-call"}
                    }),
                },
                JournalEvent {
                    event_type: "StepCreated".into(),
                    raw: serde_json::json!({
                        "event_id": "child-created",
                        "run_id": "child-run",
                        "event_type": "StepCreated",
                        "step_id": "child-step",
                        "caused_by": ["agent-start"],
                        "created_at": root_ms + 1,
                        "payload": {}
                    }),
                },
                JournalEvent {
                    event_type: "ToolCallCompleted".into(),
                    raw: serde_json::json!({
                        "event_id": "child-search",
                        "run_id": "child-run",
                        "event_type": "ToolCallCompleted",
                        "step_id": "child-step",
                        "caused_by": ["child-created"],
                        "created_at": root_ms + 2,
                        "payload": {
                            "tool_name": "tool_search",
                            "call_id": "search-call",
                            "cached": false,
                            "is_error": false
                        }
                    }),
                },
            ],
            skipped_lines: 0,
            dropped_lines: 0,
            integrity_errors: 0,
        };

        let scoped = capture.scoped_to_invocation(&["root-run".into()], started_at);
        assert!(scoped.events.iter().any(|event| {
            event.raw.get("run_id").and_then(serde_json::Value::as_str) == Some("child-run")
        }));
        assert_eq!(
            scoped.causal_child_tool_call_count("agent", "tool_search"),
            1
        );
    }

    #[test]
    fn scoped_invocation_rejects_foreign_fanout_parent_and_unrelated_child() {
        let started_at = chrono::DateTime::parse_from_rfc3339("2026-08-09T00:00:02Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let root_ms = started_at.timestamp_millis() as u64 + 1_000;
        let capture = SessionCapture {
            session_id: "fanout-session".into(),
            journal_path: PathBuf::from("/fake"),
            events: vec![
                JournalEvent {
                    event_type: "ToolCallCompleted".into(),
                    raw: serde_json::json!({
                        "event_id": "fanout-complete",
                        "run_id": "root-run",
                        "event_type": "ToolCallCompleted",
                        "step_id": "root-step",
                        "caused_by": [],
                        "created_at": root_ms,
                        "payload": {
                            "tool_name": "agent_fanout",
                            "call_id": "fanout-call",
                            "is_error": false,
                            "output": {
                                "fanout": {
                                    "parent_run_id": "other-root",
                                    "slots": [{"run_id": "foreign-child"}]
                                }
                            }
                        }
                    }),
                },
                JournalEvent {
                    event_type: "ToolCallCompleted".into(),
                    raw: serde_json::json!({
                        "event_id": "foreign-read",
                        "run_id": "foreign-child",
                        "event_type": "ToolCallCompleted",
                        "step_id": "foreign-step",
                        "caused_by": [],
                        "created_at": root_ms + 1,
                        "payload": {
                            "tool_name": "read_file",
                            "call_id": "foreign-read-call",
                            "cached": false,
                            "is_error": false
                        }
                    }),
                },
            ],
            skipped_lines: 0,
            dropped_lines: 0,
            integrity_errors: 0,
        };

        let scoped = capture.scoped_to_invocation(&["root-run".into()], started_at);
        assert_eq!(scoped.count_events("ToolCallCompleted"), 1);
        assert_eq!(scoped.tools_invoked(), vec!["agent_fanout"]);
    }

    #[test]
    fn load_session_skips_malformed_lines_but_keeps_going() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s2.jsonl");
        let body = [
            r#"{"type":"llm_round","ts":"2026-08-09T00:00:01Z","session_id":"s2"}"#,
            r#"this is not json"#,
            r#"{"type":"turn","ts":"2026-08-09T00:00:02Z","session_id":"s2","turn":1,"tool_calls":[{"name":"Read","ok":true,"ms":1}]}"#,
        ]
        .join("\n");
        std::fs::write(&path, body).unwrap();

        let cap = load_session_from_path("s2", &path).unwrap();
        assert_eq!(cap.events.len(), 2);
        assert_eq!(cap.skipped_lines, 1);
        assert_eq!(cap.tools_invoked(), vec!["Read".to_string()]);
    }

    #[test]
    fn load_session_rejects_json_without_a_typed_event_discriminator() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("invalid-envelope.jsonl");
        let body = [
            r#"{}"#,
            r#"42"#,
            r#"{"event_type":17}"#,
            r#"{"type":"turn","ts":"2026-08-09T00:00:03Z","turn":3,"event_type":"StepStarted","event_id":"e","run_id":"r","step_id":"s","created_at":1,"caused_by":[]}"#,
            r#"{"artifact_kind":"step_event","payload":{"type":"turn","event_type":"StepStarted","event_id":"e","run_id":"r","step_id":"s","created_at":1,"caused_by":[]}}"#,
            r#"{"artifact_kind":"step_event","payload":{"type":"turn","ts":"2026-08-09T00:00:02Z","turn":2}}"#,
            r#"{"type":"turn","ts":"2026-08-09T00:00:01Z","session_id":"invalid-envelope","turn":1}"#,
        ]
        .join("\n");
        std::fs::write(&path, body).unwrap();

        let capture = load_session_from_path("invalid-envelope", &path).unwrap();
        assert_eq!(capture.events.len(), 1);
        assert_eq!(capture.count_events("turn"), 1);
        assert_eq!(capture.skipped_lines, 6);
    }

    #[test]
    fn load_session_deduplicates_and_rejects_conflicting_event_ids() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("duplicate-events.jsonl");
        let first = r#"{"event_id":"evt-1","run_id":"run-1","event_type":"StepStarted","step_id":"step-1","caused_by":[],"created_at":1}"#;
        let conflicting = r#"{"event_id":"evt-1","run_id":"run-1","event_type":"StepCompleted","step_id":"step-1","caused_by":[],"created_at":2}"#;
        std::fs::write(&path, format!("{first}\n{first}\n{conflicting}")).unwrap();

        let capture = load_session_from_path("duplicate-events", &path).unwrap();
        assert_eq!(capture.events.len(), 1);
        assert_eq!(capture.count_events("StepStarted"), 1);
        assert_eq!(capture.skipped_lines, 1);
    }

    #[test]
    fn legacy_event_duplicates_are_canonicalized_and_conflicts_incomplete() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("legacy-duplicates.jsonl");
        let first = r#"{"type":"turn","ts":"2026-08-09T00:00:01Z","session_id":"legacy-duplicates","turn":1,"assistant_output":"ok"}"#;
        let reordered = r#"{"assistant_output":"ok","turn":1,"session_id":"legacy-duplicates","ts":"2026-08-09T00:00:01Z","type":"turn"}"#;
        let conflicting = r#"{"type":"turn","ts":"2026-08-09T00:00:01Z","session_id":"legacy-duplicates","turn":1,"assistant_output":"different"}"#;
        std::fs::write(&path, format!("{first}\n{reordered}\n{conflicting}")).unwrap();

        let capture = load_session_from_path("legacy-duplicates", &path).unwrap();
        assert_eq!(capture.events.len(), 1);
        assert_eq!(capture.skipped_lines, 1);
        assert!(capture.has_integrity_errors());
    }

    #[test]
    fn concurrent_child_lifecycle_identity_survives_owner_merge() {
        use astra_services::session_journal::JournalEvent as StoredEvent;

        let dir = tempdir().unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(dir.path());
        let owners = [
            astra_services::OwnerScope::user("child-mirror-a").unwrap(),
            astra_services::OwnerScope::user("child-mirror-b").unwrap(),
        ];
        let session = "concurrent-children";
        let paths = owners.each_ref().map(|owner| {
            let path = astra_services::session_journal::journal_file_path_for_owner(owner, session)
                .unwrap();
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            path
        });
        for terminated in [false, true] {
            for producer in [None, Some("parent-run")] {
                let event = |run: &str| {
                    let mut event = if terminated {
                        StoredEvent::agent_terminated(
                            Some(session),
                            run,
                            run,
                            "explore",
                            "completed",
                            None,
                            Some(1),
                            0,
                            1,
                            1,
                            1,
                            None,
                        )
                    } else {
                        StoredEvent::agent_spawned(
                            Some(session),
                            run,
                            run,
                            "parent-run",
                            "explore",
                            "inspect",
                            None,
                            false,
                            None,
                        )
                    }
                    .with_producer_scope(producer);
                    event.ts = "2026-10-04T09:21:38.776256+00:00".into();
                    serde_json::to_value(event).unwrap()
                };
                let first = event("child-a");
                let second = event("child-b");
                std::fs::write(&paths[0], format!("{first}\n{second}\n{first}")).unwrap();
                std::fs::write(&paths[1], format!("{second}\n{first}")).unwrap();
                for capture in [
                    load_session_from_path(session, &paths[0]).unwrap(),
                    load_session_for_owners(session, &owners).unwrap(),
                ] {
                    assert_eq!(capture.events.len(), 2);
                    assert!(!capture.has_integrity_errors());
                }
                // Subject attributes remain payload, not additional identities.
                for field in [
                    "agent_id",
                    "parent_run_id",
                    "description",
                    "fanout_slot",
                    "status",
                ] {
                    let mut conflict = first.clone();
                    conflict["metadata"][field] = serde_json::json!("changed");
                    std::fs::write(&paths[1], conflict.to_string()).unwrap();
                    let merged = load_session_for_owners(session, &owners).unwrap();
                    assert!(merged.has_integrity_errors(), "{field}");
                    std::fs::write(&paths[0], format!("{first}\n{second}\n{conflict}")).unwrap();
                    let local = load_session_from_path(session, &paths[0]).unwrap();
                    assert_eq!(local.events.len(), 2);
                    assert!(local.has_integrity_errors(), "{field}");
                    std::fs::write(&paths[0], format!("{first}\n{second}")).unwrap();
                }
            }
        }
    }

    #[test]
    fn pipeline_feedback_mirrors_use_typed_request_identity() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("pipeline-mirrors.jsonl");
        let feedback = |timestamp: &str, cache_read: u64| {
            serde_json::json!({
                "type": "pipeline_feedback",
                "ts": timestamp,
                "session_id": "pipeline-mirrors",
                "producer_scope": {"run_id": "run-1"},
                "turn": 1,
                "metadata": {
                    "kind": "Feedback",
                    "turn": 1,
                    "runtime_feedback": {
                        "schema_version": 4,
                        "identity": {
                            "session_id": "pipeline-mirrors",
                            "run_id": "run-1",
                            "agent_id": "main",
                            "model_id": "deepseek-v4-flash",
                            "topology": "server_only",
                            "request": {
                                "request_id": "request-1",
                                "request_hash": "hash-1",
                                "round": 0,
                                "attempt": 0
                            }
                        },
                        "progress": {
                            "session_turn": 1,
                            "agentic_round_index": 0,
                            "llm_rounds_completed": 1,
                            "slice_round_limit": 10,
                            "slice_rounds_remaining": 9
                        },
                        "context": {"compaction_tier": "normal"},
                        "request_usage": {
                            "prompt": 100,
                            "cache_read": cache_read,
                            "cache_creation": 0,
                            "completion": 10
                        },
                        "run_usage": {
                            "prompt": 100,
                            "cache_read": cache_read,
                            "cache_creation": 0,
                            "completion": 10
                        },
                        "was_truncated": false,
                        "policy_feedback": {"state": "not_evaluated"}
                    }
                }
            })
        };
        let first = feedback("2026-08-09T00:00:01Z", 900);
        let mirror = feedback("2026-08-09T00:00:02Z", 900);
        let conflicting = feedback("2026-08-09T00:00:03Z", 800);
        std::fs::write(
            &path,
            [
                first.to_string(),
                mirror.to_string(),
                conflicting.to_string(),
            ]
            .join("\n"),
        )
        .unwrap();

        let capture = load_session_from_path("pipeline-mirrors", &path).unwrap();
        assert_eq!(capture.count_events("pipeline_feedback"), 1);
        assert_eq!(capture.skipped_lines, 1);
        assert!(capture.has_integrity_errors());
    }

    #[test]
    fn owner_merge_deduplicates_identical_step_event_mirrors() {
        let dir = tempdir().unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(dir.path());
        let owner_a = astra_services::OwnerScope::user("mirror-a").unwrap();
        let owner_b = astra_services::OwnerScope::user("mirror-b").unwrap();
        let session_id = "mirror-session";
        for owner in [&owner_a, &owner_b] {
            let journal =
                astra_services::session_journal::journal_file_path_for_owner(owner, session_id)
                    .unwrap();
            let steps = journal
                .parent()
                .unwrap()
                .join(session_id)
                .join("step_events.jsonl");
            std::fs::create_dir_all(steps.parent().unwrap()).unwrap();
            let event = format!(
                r#"{{"schema_version":2,"layout_version":"v1","artifact_kind":"step_event","user_id":"{}","session_id":"{}","payload":{{"event_id":"same-event","run_id":"run-1","event_type":"LlmRoundStarted","step_id":"step-1","caused_by":[],"created_at":1,"payload":{{}}}}}}"#,
                owner.id(),
                session_id
            );
            std::fs::write(steps, event).unwrap();
        }

        let capture = load_session_for_owners(session_id, &[owner_a, owner_b]).unwrap();
        assert_eq!(capture.count_events("LlmRoundStarted"), 1);
        assert_eq!(capture.skipped_lines, 0);
        let stats = load_step_event_stats_for_owners(
            session_id,
            &[
                astra_services::OwnerScope::user("mirror-a").unwrap(),
                astra_services::OwnerScope::user("mirror-b").unwrap(),
            ],
        )
        .unwrap();
        assert_eq!(stats.turn_rounds, 1);
    }

    #[test]
    fn owner_merge_canonicalizes_legacy_duplicates_and_rejects_conflicts() {
        let dir = tempdir().unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(dir.path());
        let owner_a = astra_services::OwnerScope::user("legacy-mirror-a").unwrap();
        let owner_b = astra_services::OwnerScope::user("legacy-mirror-b").unwrap();
        let session_id = "legacy-owner-merge";
        let journal_a =
            astra_services::session_journal::journal_file_path_for_owner(&owner_a, session_id)
                .unwrap();
        let journal_b =
            astra_services::session_journal::journal_file_path_for_owner(&owner_b, session_id)
                .unwrap();
        std::fs::create_dir_all(journal_a.parent().unwrap()).unwrap();
        std::fs::create_dir_all(journal_b.parent().unwrap()).unwrap();
        let first = r#"{"type":"turn","ts":"2026-08-09T00:00:01Z","session_id":"legacy-owner-merge","turn":1,"assistant_output":"ok"}"#;
        let reordered = r#"{"assistant_output":"ok","turn":1,"session_id":"legacy-owner-merge","ts":"2026-08-09T00:00:01Z","type":"turn"}"#;
        std::fs::write(&journal_a, first).unwrap();
        std::fs::write(&journal_b, reordered).unwrap();

        let capture =
            load_session_for_owners(session_id, &[owner_a.clone(), owner_b.clone()]).unwrap();
        assert_eq!(capture.count_events("turn"), 1);
        assert!(!capture.has_integrity_errors());

        std::fs::write(
            &journal_b,
            r#"{"type":"turn","ts":"2026-08-09T00:00:01Z","session_id":"legacy-owner-merge","turn":1,"assistant_output":"tampered"}"#,
        )
        .unwrap();
        let conflicting = load_session_for_owners(session_id, &[owner_a, owner_b]).unwrap();
        assert!(conflicting.has_integrity_errors());
        assert_eq!(conflicting.skipped_lines, 1);
    }

    #[test]
    fn load_session_returns_none_when_missing() {
        let dir = tempdir().unwrap();
        let missing = dir.path().join("nope.jsonl");
        assert!(load_session_from_path("nope", &missing).is_none());
    }

    #[test]
    fn subsystem_settlement_must_cover_latest_canonical_turn() {
        let capture = SessionCapture {
            session_id: "resumed".into(),
            journal_path: PathBuf::from("/fixture"),
            events: vec![
                JournalEvent {
                    event_type: "turn".into(),
                    raw: serde_json::json!({"turn": 8}),
                },
                JournalEvent {
                    event_type: "subsystem_settled".into(),
                    raw: serde_json::json!({
                        "turn": 7,
                        "metadata": {"subsystem": "artifact_flush"}
                    }),
                },
            ],
            skipped_lines: 0,
            dropped_lines: 0,
            integrity_errors: 0,
        };

        assert_eq!(capture.latest_canonical_turn(), Some(8));
        assert!(!capture.subsystem_settled_for_latest_turn("artifact_flush"));
    }

    #[test]
    fn tools_invoked_dedups_and_supports_flat_shape() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s3.jsonl");
        // Cover both the metadata-nested shape and the flat shape.
        let body = [
            r#"{"type":"turn","ts":"2026-08-09T00:00:01Z","session_id":"s3","turn":1,"tool_calls":[{"name":"Read","ok":true,"ms":1}]}"#,
            r#"{"type":"turn","ts":"2026-08-09T00:00:02Z","session_id":"s3","turn":2,"tool_calls":[{"name":"Read","ok":true,"ms":1}]}"#,
            r#"{"type":"turn","ts":"2026-08-09T00:00:03Z","session_id":"s3","turn":3,"tool_calls":[{"name":"Grep","ok":true,"ms":1}]}"#,
        ]
        .join("\n");
        std::fs::write(&path, body).unwrap();

        let cap = load_session_from_path("s3", &path).unwrap();
        let tools = cap.tools_invoked();
        assert!(tools.contains(&"Read".to_string()));
        assert!(tools.contains(&"Grep".to_string()));
        assert_eq!(tools.len(), 2);
    }

    #[test]
    fn tools_invoked_walks_legacy_llm_round_nested_tool_calls() {
        // R4 Blocker regression. Real `~/.astra/sessions/<id>.jsonl`
        // files emit `llm_round` events with a nested
        // `tool_calls: [{name, ok, ms, ...}]` array — NOT top-level
        // `tool_invocation`. Before this fix, `tools_invoked()`
        // returned empty on every real session so
        // `journal_tool_called` criteria could never match.
        let dir = tempdir().unwrap();
        let path = dir.path().join("legacy.jsonl");
        let body = [
            r#"{"type":"llm_request_full","ts":"2026-08-09T00:00:00Z","session_id":"legacy","turn":1}"#,
            r#"{"type":"llm_round","ts":"2026-08-09T00:00:01Z","session_id":"legacy","turn":1,"tool_calls":[{"name":"read_file","ok":true,"ms":12},{"name":"list_dir","ok":true,"ms":8}]}"#,
            r#"{"type":"llm_round","ts":"2026-08-09T00:00:02Z","session_id":"legacy","turn":2,"tool_calls":[{"name":"list_dir","ok":true,"ms":3}]}"#,
        ]
        .join("\n");
        std::fs::write(&path, body).unwrap();

        let cap = load_session_from_path("legacy", &path).unwrap();
        let tools = cap.tools_invoked();
        // Both names surfaced, de-duplicated, first-seen order.
        assert_eq!(
            tools,
            vec!["read_file".to_string(), "list_dir".to_string()],
            "tools must walk llm_round.tool_calls[] in first-seen order"
        );
    }

    #[test]
    fn load_session_merges_both_layouts_when_both_exist() {
        let dir = tempdir().unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(dir.path());

        let sid = "merge-test";
        let journal = astra_services::session_journal::journal_file_path_for_owner(
            &astra_services::local_owner_scope(),
            sid,
        )
        .unwrap();
        std::fs::create_dir_all(journal.parent().unwrap()).unwrap();
        let round = serde_json::json!({
            "type":"llm_round","ts":"2026-08-09T00:00:01Z","session_id":sid,"turn":1,
            "producer_scope":{"run_id":"run-1"},
            "tool_calls":[{"tool_call_id":"read","name":"read_file","ok":true,"ms":5}]
        });
        let interrupted = serde_json::json!({
            "type":"turn_error","ts":"2026-08-09T00:00:02Z","session_id":sid,"turn":1,
            "metadata":{"run_id":"run-1"},"tool_count":2,
            "tool_calls":[{"tool_call_id":"call-merge","name":"list_dir","ok":true,"ms":3}]
        });
        std::fs::write(&journal, format!("{round}\n{interrupted}")).unwrap();
        let step_dir = journal.parent().unwrap().join(sid);
        std::fs::create_dir_all(&step_dir).unwrap();
        std::fs::write(
            step_dir.join("step_events.jsonl"),
            r#"{"event_id":"tool-merge","run_id":"run-1","event_type":"ToolCallCompleted","step_id":"step-merge","caused_by":["step-merge"],"created_at":1,"payload":{"tool_name":"list_dir","call_id":"call-merge","cached":false,"is_error":false}}"#,
        )
        .unwrap();

        let cap = load_session(sid).expect("both layouts must load");
        assert!(!cap.has_integrity_errors());
        assert_eq!(cap.count_events("ToolCallCompleted"), 1);
        // A terminal error can retain a receipt when its final round was lost.
        // It belongs in journal totals, but cannot replace round provenance.
        assert_eq!(cap.tools_invoked(), ["read_file", "list_dir"]);
        assert_eq!(cap.journal_tool_calls().len(), 2);
        assert_eq!(cap.collect_tool_calls(false).len(), 1);
    }

    // ── Caps (R3 #6) ──

    #[test]
    fn load_session_rejects_journal_exceeding_byte_cap() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("big.jsonl");
        // 2 KiB of content; cap at 1 KiB.
        let body = vec![b'{'; 2048];
        std::fs::write(&path, body).unwrap();
        // 1024-byte cap, plenty of events allowed.
        let cap = load_session_from_path_with_caps("big", &path, 1024, 1_000);
        assert!(
            cap.is_none(),
            "oversize journal must return None so callers see session-unavailable"
        );
    }

    #[test]
    fn load_session_drops_from_head_when_event_cap_exceeded() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("many.jsonl");
        // 500 events; cap at 10. Oldest 490 should be dropped from
        // the head of the buffer; the newest 10 (seq 490..=499) kept.
        let lines: Vec<String> = (0..500)
            .map(|i| format!(r#"{{"type":"llm_round","ts":"2026-08-09T00:00:{:02}Z","session_id":"many","turn":{},"seq":{}}}"#, i % 60, i, i))
            .collect();
        std::fs::write(&path, lines.join("\n")).unwrap();

        let cap = load_session_from_path_with_caps("many", &path, u64::MAX, 10).expect("load");
        assert_eq!(cap.events.len(), 10);
        // Ring-buffer drops from head (oldest) so the buffer retains
        // the tail of the jsonl (newest events). Check by seq field.
        let first_seq = cap.events[0].raw.get("seq").and_then(|v| v.as_u64());
        assert_eq!(
            first_seq,
            Some(490),
            "retained buffer must start at seq=490 (oldest of the kept window); \
             got first={first_seq:?}"
        );
        let last_seq = cap.events[9].raw.get("seq").and_then(|v| v.as_u64());
        assert_eq!(last_seq, Some(499));
    }

    #[test]
    fn load_session_under_caps_behaves_as_before() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("small.jsonl");
        let body = [
            r#"{"type":"llm_round","ts":"2026-08-09T00:00:01Z","session_id":"small","turn":1}"#,
            r#"{"type":"llm_round","ts":"2026-08-09T00:00:02Z","session_id":"small","turn":2}"#,
        ]
        .join("\n");
        std::fs::write(&path, body).unwrap();
        let cap = load_session_from_path_with_caps("small", &path, 1024, 100).unwrap();
        assert_eq!(cap.events.len(), 2);
        assert_eq!(cap.skipped_lines, 0);
    }

    #[test]
    fn step_event_stats_rejects_oversize_file() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("step_events.jsonl");
        let big = vec![b'x'; 2048];
        std::fs::write(&path, &big).unwrap();
        let result = super::load_step_event_stats_from_path(&path, 1024);
        assert!(result.is_none(), "oversize step_events must return None");
    }

    #[test]
    fn step_event_stats_parses_within_cap() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("step_events.jsonl");
        let body = [
            r#"{"event_id":"step-1","run_id":"run-1","event_type":"StepStarted","step_id":"step-1","caused_by":[],"created_at":1}"#,
            r#"{"event_id":"tool-1","run_id":"run-1","event_type":"ToolCallCompleted","step_id":"step-1","caused_by":["step-1"],"created_at":2,"payload":{"tool_name":"Read","call_id":"call-1","cached":true,"is_error":false}}"#,
            r#"{"event_id":"tool-2","run_id":"run-1","event_type":"ToolCallCompleted","step_id":"step-1","caused_by":["tool-1"],"created_at":3,"payload":{"tool_name":"Write","call_id":"call-2","cached":false,"is_error":false}}"#,
        ]
        .join("\n");
        std::fs::write(&path, &body).unwrap();
        let stats = super::load_step_event_stats_from_path(&path, 1024 * 1024).unwrap();
        assert_eq!(stats.turn_rounds, 0);
        assert_eq!(stats.total_tool_calls, 2);
        assert_eq!(stats.cache_hits, 1);
    }

    #[test]
    fn step_event_stats_counts_failed_tool_attempts() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("step_events.jsonl");
        let body = [
            r#"{"event_id":"tool-1","run_id":"run-1","event_type":"ToolCallCompleted","step_id":"step-1","caused_by":[],"created_at":1,"payload":{"tool_name":"read_file","call_id":"call-1","cached":true,"is_error":false}}"#,
            r#"{"event_id":"tool-2","run_id":"run-1","event_type":"ToolCallFailed","step_id":"step-1","caused_by":[],"created_at":2,"payload":{"tool_name":"start_work","call_id":"call-2","cached":false,"is_error":true}}"#,
        ]
        .join("\n");
        std::fs::write(&path, body).unwrap();
        let stats = super::load_step_event_stats_from_path(&path, 1024 * 1024).unwrap();
        assert_eq!(stats.total_tool_calls, 2);
        assert_eq!(stats.cache_hits, 1);
    }

    #[test]
    fn incomplete_step_before_provider_dispatch_has_zero_rounds() {
        let mut recorder = astra_pipeline::step_recorder::StepRecorder::new("test", "sid", "task");
        recorder.bind_authoritative_run("sid", "run-1");
        recorder.begin_turn_with_context(1, 0);
        recorder.end_turn(false);
        let dir = tempdir().unwrap();
        let path = dir.path().join("step_events.jsonl");
        let body = recorder
            .events()
            .iter()
            .map(|event| serde_json::to_string(event).unwrap())
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(&path, body).unwrap();
        let stats = load_step_event_stats_from_path(&path, 1024 * 1024).unwrap();
        assert_eq!(stats.turn_rounds, 0);
        let mut outcome = crate::runner::RunOutcome::new("test").with_exit_code(124);
        outcome.turn_rounds = stats.turn_rounds;
        assert_eq!(
            crate::classify::classify(&outcome, &[]),
            crate::classify::FailureClass::InfraTimeout
        );
    }

    #[test]
    fn step_event_stats_counts_each_provider_request_once() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("step_events.jsonl");
        let body = [
            r#"{"event_id":"step-1","run_id":"run-1","event_type":"StepStarted","step_id":"step-1","caused_by":[],"created_at":1}"#,
            r#"{"event_id":"round-1","run_id":"run-1","event_type":"LlmRoundStarted","step_id":"step-1","caused_by":["step-1"],"created_at":2}"#,
            r#"{"event_id":"round-2","run_id":"run-1","event_type":"LlmRoundStarted","step_id":"step-1","caused_by":["round-1"],"created_at":3}"#,
        ]
        .join("\n");
        std::fs::write(&path, body).unwrap();

        let stats = super::load_step_event_stats_from_path(&path, 1024 * 1024).unwrap();
        assert_eq!(stats.turn_rounds, 2);
    }

    #[test]
    fn step_event_stats_rejects_partial_or_identityless_evidence() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("partial-step-events.jsonl");
        let body = [
            r#"{"event_id":"step-1","event_type":"StepStarted","step_id":"step-1","caused_by":[],"created_at":1}"#,
            r#"{"event_id":"tool-1","event_type":"ToolCallCompleted","step_id":"step-1","caused_by":["step-1"],"created_at":2,"payload":{"tool_name":"Read","call_id":"call-1","cached":true,"is_error":false}}"#,
            r#"{"event_id":"tool-2","event_type":"ToolCallCompleted","payload":{"cached":false}"#,
        ]
        .join("\n");
        std::fs::write(&path, body).unwrap();
        assert!(load_step_event_stats_from_path(&path, 1024 * 1024).is_none());

        std::fs::write(&path, r#"{"event_id":"step-1","event_type":"StepStarted"}"#).unwrap();
        assert!(load_step_event_stats_from_path(&path, 1024 * 1024).is_none());

        std::fs::write(
            &path,
            [
                r#"{"event_id":"step-1","event_type":"StepStarted","step_id":"step-1","caused_by":[],"created_at":1}"#,
                r#"{"event_id":"tool-1","event_type":"ToolCallCompleted","step_id":"step-1","caused_by":["step-1"],"created_at":2,"payload":{"tool_name":"Read","cached":true,"is_error":false}}"#,
            ]
            .join("\n"),
        )
        .unwrap();
        assert!(load_step_event_stats_from_path(&path, 1024 * 1024).is_none());
    }

    #[test]
    fn current_step_event_envelope_is_unwrapped_for_capture_and_stats() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("step_events.jsonl");
        let body = [
            r#"{"event_id":"step-1","schema_version":2,"artifact_kind":"step_event","payload":{"event_id":"step-1","run_id":"run-1","event_type":"StepStarted","step_id":"step-1","caused_by":[],"created_at":1,"payload":{"trace_context":{"round_index":0,"run_id":"run-1"}}}}"#,
            r#"{"schema_version":2,"artifact_kind":"step_event","payload":{"event_id":"plan-1","run_id":"run-1","event_type":"StepPlanPrepared","step_id":"step-1","caused_by":["step-1"],"created_at":2}}"#,
            r#"{"event_id":"plan-2","run_id":"run-1","event_type":"StepPlanPrepared","step_id":"step-1","caused_by":["step-1"],"created_at":3}"#,
            r#"{"event_id":"tool-1","schema_version":2,"artifact_kind":"step_event","payload":{"event_id":"tool-1","run_id":"run-1","event_type":"ToolCallCompleted","step_id":"step-1","caused_by":["step-1"],"created_at":2,"payload":{"tool_name":"memory","call_id":"call-1","cached":true,"is_error":false}}}"#,
        ]
        .join("\n");
        std::fs::write(&path, body).unwrap();

        let capture = load_session_from_path("current", &path).unwrap();
        assert_eq!(capture.skipped_lines, 0);
        assert_eq!(capture.count_events("StepPlanPrepared"), 2);
        assert_eq!(capture.count_events("StepStarted"), 1);
        assert_eq!(capture.tools_invoked(), vec!["memory"]);

        let stats = super::load_step_event_stats_from_path(&path, 1024 * 1024).unwrap();
        assert_eq!(stats.turn_rounds, 0);
        assert_eq!(stats.total_tool_calls, 1);
        assert_eq!(stats.cache_hits, 1);
    }

    #[test]
    fn provider_failure_trace_survives_raw_and_artifact_capture() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("step_events.jsonl");
        let failure = serde_json::json!({
            "event_id": "round-failed", "run_id": "run-1",
            "event_type": "LlmRoundFailed", "step_id": "step-1",
            "caused_by": ["round-started"], "created_at": 3,
            "payload": {"error_kind": "provider_deadline", "qualified_usage": null}
        });
        for record in [
            failure.clone(),
            serde_json::json!({
                "schema_version":2, "artifact_kind":"step_event", "payload":failure,
            }),
        ] {
            std::fs::write(&path, format!("{record}\n")).unwrap();
            let capture = load_session_from_path("current", &path).unwrap();
            assert_eq!(capture.count_events("LlmRoundFailed"), 1);
            assert_eq!(capture.skipped_lines, 0);
        }
    }

    #[test]
    fn explicit_owner_set_merges_profile_journal_and_account_step_events() {
        let dir = tempdir().unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(dir.path());
        let profile_owner = astra_services::OwnerScope::user("profile-owner").unwrap();
        let account_owner = astra_services::OwnerScope::user("account-owner").unwrap();
        let session_id = "explicit-owner-namespace-test";

        let journal = astra_services::session_journal::journal_file_path_for_owner(
            &profile_owner,
            session_id,
        )
        .unwrap();
        std::fs::create_dir_all(journal.parent().unwrap()).unwrap();
        std::fs::write(
            &journal,
            r#"{"type":"session_start","ts":"2026-08-09T00:00:00Z","session_id":"explicit-owner-namespace-test"}"#,
        )
        .unwrap();

        let account_journal = astra_services::session_journal::journal_file_path_for_owner(
            &account_owner,
            session_id,
        )
        .unwrap();
        std::fs::create_dir_all(account_journal.parent().unwrap()).unwrap();
        std::fs::write(
            &account_journal,
            [
                r#"{"type":"llm_round","ts":"2026-08-09T00:00:01Z","session_id":"explicit-owner-namespace-test","turn":0,"round":0}"#,
                r#"{"type":"llm_round","ts":"2026-08-09T00:00:02Z","session_id":"explicit-owner-namespace-test","turn":1,"round":1}"#,
            ]
            .join("\n"),
        )
        .unwrap();
        let steps = account_journal
            .parent()
            .unwrap()
            .join(session_id)
            .join("step_events.jsonl");
        std::fs::create_dir_all(steps.parent().unwrap()).unwrap();
        std::fs::write(
            &steps,
            r#"{"event_id":"account-step-1","schema_version":2,"artifact_kind":"step_event","payload":{"event_id":"account-step-1","run_id":"run-1","event_type":"StepStarted","step_id":"step-1","caused_by":[],"created_at":1}}"#,
        )
        .unwrap();

        let profile_only =
            super::load_session_for_owners(session_id, std::slice::from_ref(&profile_owner))
                .unwrap();
        assert_eq!(profile_only.count_events("StepStarted"), 0);

        let owners = [profile_owner, account_owner];
        let capture = super::load_session_for_owners(session_id, &owners).unwrap();
        assert_eq!(capture.count_events("session_start"), 1);
        assert_eq!(capture.count_events("llm_round"), 2);
        assert_eq!(capture.count_events("StepStarted"), 1);
        assert_eq!(capture.journal_path, account_journal);
        let stats = super::load_step_event_stats_for_owners(session_id, &owners).unwrap();
        assert_eq!(stats.turn_rounds, 0);
        assert!(super::load_session_for_owners("../escape", &owners).is_none());
    }

    #[test]
    fn owner_scoped_persisted_results_materialize_before_merge() {
        let dir = tempdir().unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(dir.path());
        let first_owner = astra_services::OwnerScope::user("artifact-owner-a").unwrap();
        let second_owner = astra_services::OwnerScope::user("artifact-owner-b").unwrap();
        let session_id = "owner-scoped-persisted-results";
        let call_id = "shared-provider-call";

        let write_owner = |owner: &astra_services::OwnerScope,
                           run_id: &str,
                           ts: &str,
                           payload: serde_json::Value| {
            let journal =
                astra_services::session_journal::journal_file_path_for_owner(owner, session_id)
                    .unwrap();
            std::fs::create_dir_all(journal.parent().unwrap()).unwrap();
            let artifact_dir = journal.parent().unwrap().join(session_id);
            std::fs::create_dir_all(&artifact_dir).unwrap();
            let persisted =
                astra_turn_core::tool::result::storage::persist_tool_result_with_descriptor(
                    &artifact_dir,
                    run_id,
                    call_id,
                    "agent",
                    &payload.to_string(),
                )
                .unwrap();
            let event = serde_json::json!({
                "type": "turn",
                "ts": ts,
                "session_id": session_id,
                "turn": 1,
                "producer_scope": {"run_id": run_id},
                "tool_calls": [{
                    "tool_call_id": call_id,
                    "name": "agent",
                    "ok": true,
                    "ms": 1,
                    "result_full": persisted.replacement,
                    "result_artifact": persisted.descriptor,
                }],
            });
            std::fs::write(journal, format!("{event}\n")).unwrap();
        };

        write_owner(
            &first_owner,
            "run-a",
            "2026-08-09T00:00:01Z",
            serde_json::json!({"owner": "a"}),
        );
        write_owner(
            &second_owner,
            "run-b",
            "2026-08-09T00:00:02Z",
            serde_json::json!({"owner": "b"}),
        );
        let owners = [first_owner.clone(), second_owner.clone()];
        let capture = super::load_session_for_owners(session_id, &owners).expect("capture");
        assert!(!capture.has_integrity_errors());
        let mut materialized = capture
            .journal_tool_calls()
            .into_iter()
            .filter_map(|call| call.result)
            .filter_map(|result| {
                result
                    .get("owner")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string)
            })
            .collect::<Vec<_>>();
        materialized.sort();
        assert_eq!(materialized, ["a", "b"]);

        // The same provider call identity cannot legitimately produce two
        // different results in one run, even when owner namespaces differ.
        write_owner(
            &second_owner,
            "run-a",
            "2026-08-09T00:00:02Z",
            serde_json::json!({"owner": "b"}),
        );
        let conflicting =
            super::load_session_for_owners(session_id, &owners).expect("conflicting capture");
        assert!(conflicting.has_integrity_errors());
        assert!(conflicting.journal_tool_calls().is_empty());
    }

    #[test]
    fn same_invocation_cannot_change_frozen_work_attribution() {
        let event = |scope| JournalEvent {
            event_type: "turn".into(),
            raw: serde_json::json!({"producer_scope":{"run_id":"run"}, "tool_calls":[{
                "tool_call_id":"call", "name":"read_file", "ok":true,
                "disposition":"executed", "work_attribution":scope
            }]}),
        };
        let first = event(serde_json::json!({"state":"unbound"}));
        let mut capture = SessionCapture {
            events: vec![first.clone(), first],
            ..Default::default()
        };
        assert!(!capture.has_integrity_errors());
        assert_eq!(capture.journal_tool_calls().len(), 1);
        for reverse in [false, true] {
            let mut partial = capture.clone();
            partial.events[0].raw["tool_calls"][0]
                .as_object_mut()
                .unwrap()
                .remove("work_attribution");
            if reverse {
                partial.events.reverse();
            }
            assert!(!partial.has_integrity_errors());
            assert_eq!(
                partial.journal_tool_calls()[0].runtime_metadata["work_attribution"],
                serde_json::json!({"state":"unbound"})
            );
        }
        let round = |name: &str, call_id: &str, round: u32| JournalEvent {
            event_type: "llm_round".into(),
            raw: serde_json::json!({
                "producer_scope":{"run_id":"run"}, "turn":1, "round":round,
                "tool_calls":[{
                    "tool_call_id":call_id, "name":name, "ok":true,
                    "disposition":"executed", "work_attribution":{"state":"unbound"}
                }]
            }),
        };
        let start = round("start_work", "start", 0);
        let ordinary = round("read_file", "call", 1);
        let settle = round("settle_work_item", "settle", 2);
        let mut aggregate = ordinary.clone();
        aggregate.event_type = "turn".into();
        aggregate.raw.as_object_mut().unwrap().remove("round");
        for field in ["work_attribution", "disposition"] {
            aggregate.raw["tool_calls"][0]
                .as_object_mut()
                .unwrap()
                .remove(field);
        }
        let ordered = SessionCapture {
            events: vec![aggregate, start, ordinary, settle],
            ..Default::default()
        };
        let names = |capture: &SessionCapture| {
            capture
                .journal_tool_calls()
                .into_iter()
                .map(|call| call.name)
                .collect::<Vec<_>>()
        };
        assert!(!ordered.has_integrity_errors());
        assert_eq!(
            names(&ordered),
            ["start_work", "read_file", "settle_work_item"]
        );
        let calls = ordered.journal_tool_calls();
        assert_eq!(calls[1].round, Some(1));
        assert_eq!(
            calls[1].runtime_metadata["work_attribution"],
            serde_json::json!({"state":"unbound"})
        );
        assert_eq!(calls[1].runtime_metadata["disposition"], "executed");

        // The canonical occurrence, rather than tool names or arrival time,
        // decides order. Execution before genesis must remain visible.
        let mut before_claim = ordered.clone();
        before_claim.events[1].raw["round"] = 1.into();
        before_claim.events[2].raw["round"] = 0.into();
        assert_eq!(
            names(&before_claim),
            ["read_file", "start_work", "settle_work_item"]
        );
        for replay in [false, true] {
            let mut ambiguous = ordered.clone();
            if replay {
                let mut later = ambiguous.events[2].clone();
                later.raw["round"] = 3.into();
                ambiguous.events.push(later);
            } else {
                ambiguous.events.remove(2);
            }
            let calls = ambiguous.journal_tool_calls();
            assert_eq!(calls[0].name, "read_file");
            assert_eq!(calls[0].round, None);
            assert_eq!(calls[0].batch_id, None);
            assert_eq!(calls[0].parallel, None);
        }
        let mut cross_run = ordered.clone();
        let mut other_run = round("list_dir", "other", 0);
        other_run.raw["producer_scope"]["run_id"] = "other-run".into();
        cross_run.events.insert(1, other_run);
        assert_eq!(
            names(&cross_run),
            ["read_file", "list_dir", "start_work", "settle_work_item"]
        );
        capture.events[1] = event(serde_json::json!({"state":"control"}));
        assert!(capture.has_integrity_errors());
        assert!(capture.journal_tool_calls().is_empty());
    }

    #[test]
    fn explicit_owner_loader_never_adds_global_legacy_paths() {
        let dir = tempdir().unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(dir.path());
        let owner = astra_services::OwnerScope::user("only-this-owner").unwrap();
        let session_id = "strict-owner-paths";
        let journal =
            astra_services::session_journal::journal_file_path_for_owner(&owner, session_id)
                .unwrap();
        let expected = vec![
            journal.clone(),
            journal
                .parent()
                .unwrap()
                .join(session_id)
                .join("step_events.jsonl"),
        ];

        assert_eq!(
            session_artifact_paths_for_owners(session_id, &[owner]),
            expected
        );
    }

    #[test]
    fn persisted_result_cannot_cross_owner_artifact_roots() {
        let dir = tempdir().unwrap();
        let _guard = astra_services::session_journal::JournalDirGuard::new(dir.path());
        let journal_owner = astra_services::OwnerScope::user("journal-owner").unwrap();
        let foreign_owner = astra_services::OwnerScope::user("foreign-owner").unwrap();
        let session_id = "wrong-owner-result";
        let journal = astra_services::session_journal::journal_file_path_for_owner(
            &journal_owner,
            session_id,
        )
        .unwrap();
        std::fs::create_dir_all(journal.parent().unwrap()).unwrap();
        let foreign_journal = astra_services::session_journal::journal_file_path_for_owner(
            &foreign_owner,
            session_id,
        )
        .unwrap();
        let foreign_artifact_dir = foreign_journal.parent().unwrap().join(session_id);
        let persisted =
            astra_turn_core::tool::result::storage::persist_tool_result_with_descriptor(
                &foreign_artifact_dir,
                "run-owner",
                "call-owner",
                "agent",
                r#"{"owner":"foreign"}"#,
            )
            .unwrap();
        let event = serde_json::json!({
            "type": "turn",
            "ts": "2026-08-09T00:00:00Z",
            "session_id": session_id,
            "turn": 1,
            "producer_scope": {"run_id": "run-owner"},
            "tool_calls": [{
                "tool_call_id": "call-owner",
                "name": "agent",
                "ok": true,
                "ms": 1,
                "result_full": persisted.replacement,
                "result_artifact": persisted.descriptor,
            }],
        });
        std::fs::write(&journal, format!("{event}\n")).unwrap();

        let capture = load_session_for_owners(session_id, &[journal_owner]).expect("capture");
        assert!(capture.has_integrity_errors());
        assert!(capture.journal_tool_calls().is_empty());
    }

    #[test]
    fn fanout_child_identity_extraction_accepts_canonical_results_projection() {
        let raw = serde_json::json!({
            "event_type": "ToolCallCompleted",
            "payload": {
                "tool_name": "agent_fanout",
                "is_error": false,
                "output": serde_json::json!({
                    "fanout": {"parent_run_id": "parent-run"},
                    "results": [
                        {"slot_index": 0, "run_id": "child-a"},
                        {"slot_index": 1, "run_id": "child-b"}
                    ]
                }).to_string()
            }
        });
        assert_eq!(
            super::fanout_result_child_run_ids(&raw, "parent-run"),
            vec!["child-a".to_string(), "child-b".to_string()]
        );
    }

    #[test]
    fn fanout_child_identity_extraction_prefers_one_canonical_projection() {
        let raw = serde_json::json!({
            "event_type": "ToolCallCompleted",
            "payload": {
                "tool_name": "agent_fanout",
                "is_error": false,
                "output": serde_json::json!({
                    "fanout": {"parent_run_id": "parent-run"},
                    "agents": [
                        {"slot_index": 0, "run_id": "child-a"},
                        {"slot_index": 1, "run_id": "child-b"}
                    ],
                    "results": [{"slot_index": 0, "run_id": "child-a"}]
                })
                .to_string()
            }
        });

        assert_eq!(
            super::fanout_result_child_run_ids(&raw, "parent-run"),
            vec!["child-a".to_string(), "child-b".to_string()]
        );
    }

    #[test]
    fn journal_tool_calls_reject_conflicting_reused_identity() {
        let capture = SessionCapture {
            session_id: "conflict".into(),
            journal_path: PathBuf::from("/tmp/conflict.jsonl"),
            events: vec![
                JournalEvent {
                    event_type: "turn".into(),
                    raw: serde_json::json!({
                        "metadata": {"run_id": "conflicting-run"},
                        "tool_calls": [{
                            "tool_call_id": "call-1",
                            "name": "start_work",
                            "ok": true,
                            "args": r#"{"task":"build"}"#,
                            "result": r#"{"status":"started"}"#
                        }]
                    }),
                },
                JournalEvent {
                    event_type: "turn".into(),
                    raw: serde_json::json!({
                        "producer_scope": {"run_id": "conflicting-run"},
                        "tool_calls": [{
                            "tool_call_id": "call-1",
                            "name": "start_work",
                            "ok": false,
                            "args": r#"{"task":"different"}"#,
                            "result": r#"{"status":"failed"}"#
                        }]
                    }),
                },
            ],
            skipped_lines: 0,
            dropped_lines: 0,
            integrity_errors: 0,
        };

        assert!(
            capture.journal_tool_calls().is_empty(),
            "conflicting call identity must invalidate the entire nested projection"
        );
        assert!(
            capture.tools_invoked().is_empty(),
            "the simpler tool-name projection must fail closed on the same conflict"
        );
    }

    #[test]
    fn journal_tool_calls_reject_error_drift_for_reused_identity() {
        let capture = SessionCapture {
            session_id: "error-drift".into(),
            journal_path: PathBuf::from("/tmp/error-drift.jsonl"),
            events: vec![
                JournalEvent {
                    event_type: "turn".into(),
                    raw: serde_json::json!({
                        "run_id": "run-1",
                        "tool_calls": [{
                            "tool_call_id": "probe-1",
                            "name": "bash",
                            "ok": false,
                            "args_full": r#"{"command":"probe"}"#,
                            "error": "exit code 1"
                        }]
                    }),
                },
                JournalEvent {
                    event_type: "llm_round".into(),
                    raw: serde_json::json!({
                        "run_id": "run-1",
                        "tool_calls": [{
                            "tool_call_id": "probe-1",
                            "name": "bash",
                            "ok": false,
                            "args_full": r#"{"command":"probe"}"#,
                            "error": "exit code 127"
                        }]
                    }),
                },
            ],
            skipped_lines: 0,
            dropped_lines: 0,
            integrity_errors: 0,
        };

        assert!(
            capture.journal_tool_calls().is_empty(),
            "same invocation with different failure evidence must fail closed"
        );
        assert!(capture.tools_invoked().is_empty());
    }

    #[test]
    fn journal_tool_calls_scope_provider_call_ids_to_their_run() {
        let capture = SessionCapture {
            session_id: "continuation".into(),
            journal_path: PathBuf::from("/tmp/continuation.jsonl"),
            events: vec![
                JournalEvent {
                    event_type: "turn".into(),
                    raw: serde_json::json!({
                        "metadata": {"run_id": "run-1"},
                        "tool_calls": [{
                            "tool_call_id": "call-00",
                            "name": "start_work",
                            "ok": true,
                            "args": r#"{"activation":"start"}"#,
                            "result": r#"{"status":"started"}"#
                        }]
                    }),
                },
                JournalEvent {
                    event_type: "turn".into(),
                    raw: serde_json::json!({
                        "producer_scope": {"run_id": "run-2"},
                        "tool_calls": [{
                            "tool_call_id": "call-00",
                            "name": "inspect_work_plan",
                            "ok": true,
                            "args": "{}",
                            "result": r#"{"status":"active"}"#
                        }]
                    }),
                },
            ],
            skipped_lines: 0,
            dropped_lines: 0,
            integrity_errors: 0,
        };

        let calls = capture.journal_tool_calls();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].name, "start_work");
        assert_eq!(calls[1].name, "inspect_work_plan");
        assert!(!capture.has_integrity_errors());
    }

    #[test]
    fn cleanup_requires_round_evidence_even_when_delivery_failed() {
        use serde_json::json;
        let mut capture = SessionCapture::default();
        let record = json!({"tool_call_id":"save","name":"memory","round":0,
            "args_full":r#"{"action":"remember"}"#,
            "result_full":r#"{"status":"completed","memory_id":"created"}"#,
            "disposition":"executed","execution_ok":true,"ok":false});
        let raw = json!({"turn":1,"round":0,"run_id":"root","tool_calls":[record]});
        capture.events.push(JournalEvent {
            event_type: "turn".into(),
            raw: raw.clone(),
        });
        assert!(capture.memory_cleanup_candidates().is_err());
        capture.events.push(JournalEvent {
            event_type: "llm_round".into(),
            raw,
        });
        assert_eq!(capture.memory_cleanup_candidates().unwrap(), ["created"]);
        for event in &mut capture.events {
            event.raw["tool_calls"][0]["result_full"] = json!("delivery failed");
        }
        assert!(capture.memory_cleanup_candidates().is_err());
    }

    #[test]
    fn cleanup_candidates_follow_store_receipts_through_exact_replacements() {
        use serde_json::json;
        let mut capture = SessionCapture::default();
        let mut push = |args: serde_json::Value, receipt: serde_json::Value| {
            let round = capture.events.len();
            capture.events.push(JournalEvent {
                event_type:"llm_round".into(),
                raw:json!({"turn":1,"round":round,"run_id":"root","tool_calls":[{
                    "tool_call_id":format!("c{round}"),"name":"memory","round":round,
                    "args_full":args.to_string(),"result_full":receipt.to_string(),"disposition":"executed","ok":true
                }]})
            });
        };
        for id in ["original", "removed"] {
            push(
                json!({"action":"remember"}),
                json!({"status":"completed","memory_id":id}),
            );
        }
        push(
            json!({"action":"remember"}),
            json!({"status":"completed","memory_id":"dedup"}),
        );
        push(
            json!({"action":"recall"}),
            json!({"status":"completed","memory_id":"foreign"}),
        );
        for old in ["original", "foreign", "dedup"] {
            push(
                json!({"action":"update","memory_id":old}),
                json!({"status":"completed","memory_id":format!("{old}-new"),"replaces_memory_id":old}),
            );
        }
        push(
            json!({"action":"forget","memory_ids":["removed"]}),
            json!({"status":"completed"}),
        );
        assert_eq!(
            capture.memory_cleanup_candidates().unwrap(),
            ["dedup-new", "original-new"]
        );
        let mut ambiguous = capture.clone();
        ambiguous.events.last_mut().unwrap().raw["tool_calls"][0]["args_full"] =
            json!(r#"{"action":"forget","memory_id":"removed","memory_ids":["original-new"]}"#);
        assert!(ambiguous.memory_cleanup_candidates().is_err());
        for (action, disposition, result) in [
            ("reflect", "executed", r#"{"status":"completed"}"#),
            ("feedback", "unknown", "{}"),
            ("remember", "unknown", "{}"),
            ("update", "unknown", "{}"),
            ("remember", "executed", "not JSON"),
            ("update", "executed", r#"{"status":"completed"}"#),
            (
                "update",
                "executed",
                r#"{"status":"completed","memory_id":"new"}"#,
            ),
            ("forget", "executed", r#"{"status":"completed"}"#),
            ("forget", "executed", r#"{"status":"pending"}"#),
        ] {
            let mut uncertain = capture.clone();
            let last = &mut uncertain.events.last_mut().unwrap().raw["tool_calls"][0];
            last["args_full"] = json!(json!({"action":action,"query":"by topic"}).to_string());
            last["disposition"] = json!(disposition);
            last["result_full"] = json!(result);
            assert!(
                uncertain.memory_cleanup_candidates().is_err(),
                "{action} {disposition} {result}"
            );
        }
        capture.dropped_lines = 1;
        assert!(capture.memory_cleanup_candidates().is_err());
    }

    #[test]
    fn step_event_stats_since_returns_only_append_delta() {
        let before = super::StepEventStats {
            turn_rounds: 3,
            cache_hits: 1,
            total_tool_calls: 4,
        };
        let after = super::StepEventStats {
            turn_rounds: 5,
            cache_hits: 2,
            total_tool_calls: 7,
        };
        let delta = after.since(&before);
        assert_eq!(delta.turn_rounds, 2);
        assert_eq!(delta.cache_hits, 1);
        assert_eq!(delta.total_tool_calls, 3);
    }
}

/// Metrics extracted from `step_events.jsonl`.
#[derive(Debug, Default)]
pub struct StepEventStats {
    pub turn_rounds: u32,
    pub cache_hits: u32,
    pub total_tool_calls: u32,
}

impl StepEventStats {
    /// Events added since an earlier snapshot of the same session.
    ///
    /// Multi-turn harness cases execute separate CLI processes against one
    /// session. Stats files are append-only, so reporting the full file for
    /// every process would multiply earlier rounds in the aggregate. Treat a
    /// decreased counter as a rotation/reset rather than underflowing.
    pub fn since(&self, before: &Self) -> Self {
        Self {
            turn_rounds: self.turn_rounds.saturating_sub(before.turn_rounds),
            cache_hits: self.cache_hits.saturating_sub(before.cache_hits),
            total_tool_calls: self
                .total_tool_calls
                .saturating_sub(before.total_tool_calls),
        }
    }
}

/// Maximum step_events.jsonl file size the stats loader will read.
/// Guards against a pathological file OOM-ing the harness process.
pub const DEFAULT_MAX_STEP_EVENTS_BYTES: u64 = 64 * 1024 * 1024;

/// Parse `~/.astra/sessions/<session_id>/step_events.jsonl` and extract
/// turn rounds and cache hit counts. Returns `None` if the file doesn't
/// exist, is unreadable, or exceeds the size cap.
pub fn load_step_event_stats(session_id: &str) -> Option<StepEventStats> {
    load_step_event_stats_for_owners(session_id, &[astra_services::local_owner_scope()])
}

/// Load step-event counters from the explicit owner namespaces participating
/// in one CLI-to-server run.
pub fn load_step_event_stats_for_owners(
    session_id: &str,
    owner_scopes: &[astra_services::OwnerScope],
) -> Option<StepEventStats> {
    let mut records = Vec::new();
    let mut found = false;
    for path in session_artifact_paths_for_owners(session_id, owner_scopes)
        .into_iter()
        .filter(|path| path.file_name().and_then(|name| name.to_str()) == Some("step_events.jsonl"))
    {
        if !path.is_file() {
            continue;
        }
        found = true;
        records.extend(load_step_event_records_from_path(
            &path,
            DEFAULT_MAX_STEP_EVENTS_BYTES,
        )?);
    }
    found.then_some(aggregate_step_event_records(records)?)
}

/// Cap-configurable version — test seam.
pub fn load_step_event_stats_from_path(path: &Path, max_bytes: u64) -> Option<StepEventStats> {
    aggregate_step_event_records(load_step_event_records_from_path(path, max_bytes)?)
}

#[derive(Debug, Clone)]
struct StepEventRecord {
    event_id: String,
    event_type: String,
    cached: bool,
    fingerprint: String,
}

fn load_step_event_records_from_path(path: &Path, max_bytes: u64) -> Option<Vec<StepEventRecord>> {
    if let Ok(meta) = std::fs::metadata(path)
        && meta.len() > max_bytes
    {
        eprintln!(
            "[astra-test] WARNING: step_events {} bytes exceeds {}-byte cap; skipping stats.",
            meta.len(),
            max_bytes,
        );
        return None;
    }
    let content = std::fs::read_to_string(path).ok()?;
    let mut records = Vec::new();
    let mut seen = std::collections::HashMap::<String, String>::new();
    for line in content.lines() {
        let ev = serde_json::from_str::<serde_json::Value>(line).ok()?;
        let logical = logical_with_event_id(&ev);
        let event_type = event_type(&logical)?.to_string();
        let event_id = event_id(&ev)
            .or_else(|| event_id(&logical))
            .map(str::to_string)?;
        if !valid_step_event_shape(&logical) {
            return None;
        }
        // Owner-scoped VersionedStepArtifact envelopes intentionally carry
        // storage identity (user/session/layout) outside the logical event.
        // Fingerprint only the normalized logical StepEvent so two authorized
        // owner mirrors compare equal without weakening event-id conflicts.
        let fingerprint = serde_json::to_string(&logical).ok()?;
        if let Some(existing) = seen.get(&event_id) {
            if existing != &fingerprint {
                // Reusing one event id for different payloads is an
                // integrity conflict, not two independent observations.
                return None;
            }
            continue;
        }
        seen.insert(event_id.clone(), fingerprint.clone());
        let cached = logical
            .get("payload")
            .and_then(|payload| payload.get("cached"))
            .and_then(|cached| cached.as_bool())
            == Some(true);
        records.push(StepEventRecord {
            event_id,
            event_type,
            cached,
            fingerprint,
        });
    }
    Some(records)
}

fn aggregate_step_event_records(records: Vec<StepEventRecord>) -> Option<StepEventStats> {
    let mut stats = StepEventStats::default();
    let mut seen = std::collections::HashMap::<String, String>::new();
    for record in records {
        if let Some(existing) = seen.get(&record.event_id) {
            if existing != &record.fingerprint {
                return None;
            }
            continue;
        }
        seen.insert(record.event_id, record.fingerprint);
        match record.event_type.as_str() {
            "LlmRoundStarted" => stats.turn_rounds = stats.turn_rounds.saturating_add(1),
            "ToolCallCompleted" | "ToolCallFailed" => {
                stats.total_tool_calls = stats.total_tool_calls.saturating_add(1);
                if record.event_type == "ToolCallCompleted" && record.cached {
                    stats.cache_hits = stats.cache_hits.saturating_add(1);
                }
            }
            _ => {}
        }
    }
    Some(stats)
}
