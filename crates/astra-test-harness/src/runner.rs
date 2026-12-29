//! Run data types + configuration.
//!
//! This module holds the shared data model — [`RunOutcome`] and
//! [`RunnerConfig`] — plus the pure helpers used to parse the
//! `astra chat --json` envelope and resolve the model matrix.
//!
//! The actual subprocess invocation lives in [`crate::exec`] behind
//! the `CaseExecutor` trait, so tests can substitute a fake executor.
//!
//! Timeouts on the real executor are encoded as synthetic outcomes
//! with `exit_code = 124` (POSIX `timeout` convention) so downstream
//! tooling can classify them alongside real exits.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::case::Case;

pub(crate) const PROTOCOL_ERROR_MARKER: &str = "[astra-test:protocol-error]";

#[derive(Debug, Clone)]
pub struct RunnerProfileIdentity {
    pub profile_name: String,
    pub local_owner_scope: astra_services::OwnerScope,
    pub artifact_owner_scopes: Vec<astra_services::OwnerScope>,
}

/// Resolve the CLI profile and both artifact namespaces used by one remote
/// harness run: profile-scoped local CLI events and account-scoped server
/// events. Verification must never guess either identity.
pub fn resolve_runner_profile_owner(
    requested_profile: Option<&str>,
) -> Result<RunnerProfileIdentity, String> {
    let credentials = astra_credentials::CredentialStore::new()
        .load()
        .map_err(|error| format!("load CLI credentials for harness session capture: {error}"))?;
    let profile_name = astra_credentials::CredentialStore::resolve_profile_name(
        requested_profile,
        credentials.current_profile.as_deref(),
    );
    let profile = credentials.profiles.get(&profile_name).ok_or_else(|| {
        format!(
            "credential profile `{profile_name}` is unavailable after preflight; authenticate that profile before running the harness"
        )
    })?;
    let account_id = profile.account_id.as_deref().ok_or_else(|| {
        format!(
            "credential profile `{profile_name}` has no server-issued account_id; log in again before running owner-scoped harness verification"
        )
    })?;
    let local_owner_id =
        astra_credentials::local_profile_owner_id(&profile_name, Some(account_id))?;
    let local_owner_scope = astra_services::OwnerScope::user(local_owner_id)?;
    let server_owner_scope = astra_services::OwnerScope::user(account_id)?;
    let mut artifact_owner_scopes = vec![local_owner_scope.clone()];
    if server_owner_scope != local_owner_scope {
        artifact_owner_scopes.push(server_owner_scope);
    }
    Ok(RunnerProfileIdentity {
        profile_name,
        local_owner_scope,
        artifact_owner_scopes,
    })
}

/// Captured outcome of one `astra chat` subprocess run. Fields
/// mirror what `astra chat --json` prints on stdout, plus captured
/// stderr and timing.
///
/// `#[non_exhaustive]` is load-bearing: this struct is serialized
/// into `--format json` reports, so external consumers pattern-match
/// and / or deserialize it. We reserve the right to add fields (new
/// token buckets, new timing breakdowns, new observability tags)
/// without a SemVer breakage. In-crate construction is unaffected;
/// downstream crates must use `..` in struct patterns.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[non_exhaustive]
pub struct RunOutcome {
    pub model: String,
    pub exit_code: i32,
    pub text: String,
    pub stderr: String,
    pub session_id: Option<String>,
    pub run_id: Option<String>,
    /// Count reported by the CLI terminal envelope, summed across turns.
    pub tool_calls_count: u32,
    pub tools_used: Vec<String>,
    pub completion_tokens: u64,
    /// Fresh prompt/input tokens, excluding cache reads and cache writes.
    pub prompt_tokens: u64,
    /// Prompt/input tokens served from provider prompt cache.
    pub cached_input_tokens: u64,
    /// Prompt/input tokens written into provider prompt cache.
    pub cache_creation_tokens: u64,
    /// Coverage of token usage for the root invocation's logical provider
    /// calls. This is deliberately not a task-tree total: child executions
    /// may have their own provider calls and coverage.
    #[serde(default)]
    pub token_usage_coverage: Option<TokenUsageCoverage>,
    pub duration_ms: u64,
    /// Number of provider LLM round-trips from the typed terminal summary,
    /// with step-event evidence used when the terminal envelope is absent.
    pub turn_rounds: u32,
    /// Number of tool calls that hit the idempotency cache.
    pub cache_hits: u32,
    /// Tool calls observed in step events, the denominator for cache hits.
    pub total_tool_calls: u32,
    /// Multi-turn cases sum each turn's larger observation. Neither raw
    /// source can reconstruct this total when their coverage alternates.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub merged_tool_calls: Option<u32>,
    /// Time to first token in ms (from JSON envelope).
    pub ttft_ms: u64,
    /// Machine-readable terminal state from `astra chat --json`.
    #[serde(default)]
    pub final_state: Option<String>,
    /// Interruption kind label when final_state is interrupted.
    #[serde(default)]
    pub interruption_kind: Option<String>,
    /// Root product failure classification from the terminal envelope. This
    /// is intentionally separate from `interruption_kind`: a transport error
    /// can cause an interrupted outcome without being a user cancellation.
    #[serde(default)]
    pub error_kind: Option<String>,
    /// Stable source code retained independently of the failure category.
    #[serde(default)]
    pub error_code: Option<String>,
    /// True only when the CLI did not dispatch Server admission.
    #[serde(default)]
    pub server_admission_not_dispatched: bool,
    /// Counts of tool result classes observed during the run.
    #[serde(default)]
    pub tool_result_class_counts: std::collections::BTreeMap<String, u32>,
    /// Canonical per-attempt facts; never sum repeated snapshots as usage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub explain_capture: Option<crate::explain_capture::ExplainCapture>,
    /// Private diagnostic evidence, written only to the opted-in sidecar.
    /// Ordinary reports and dashboard serialization must not expose child text.
    #[serde(skip)]
    pub stream_capture: Option<StreamCapture>,
}

impl RunOutcome {
    /// The terminal summary and step-event archive overlap. A partial source
    /// must not lower the observed total used by budgets and their diagnostics.
    pub(crate) fn observed_tool_calls(&self) -> u32 {
        self.tool_calls_count
            .max(self.total_tool_calls)
            .max(self.merged_tool_calls.unwrap_or_default())
    }

    pub(crate) fn merge_tool_counts(&mut self, turn: &Self) {
        self.merged_tool_calls = Some(
            self.observed_tool_calls()
                .saturating_add(turn.observed_tool_calls()),
        );
        self.tool_calls_count = self.tool_calls_count.saturating_add(turn.tool_calls_count);
        self.total_tool_calls = self.total_tool_calls.saturating_add(turn.total_tool_calls);
        self.cache_hits = self.cache_hits.saturating_add(turn.cache_hits);
    }

    /// A local failure has no physical execution to bind, inspect, or cancel.
    pub(crate) fn is_pre_execution_failure(&self) -> bool {
        self.server_admission_not_dispatched
            && self.exit_code > 0
            && self.final_state.as_deref() == Some("failed")
            && self
                .error_kind
                .as_deref()
                .is_some_and(|kind| !kind.trim().is_empty())
            && self.run_id.is_none()
            && self.text.is_empty()
            && self.total_tool_calls == 0
            && self.cache_hits == 0
            && self.interruption_kind.is_none()
            && self.prompt_tokens == 0
            && self.completion_tokens == 0
            && self.cached_input_tokens == 0
            && self.cache_creation_tokens == 0
            && self.turn_rounds == 0
            && self.tool_calls_count == 0
            && self.tools_used.is_empty()
            && self
                .tool_result_class_counts
                .values()
                .all(|count| *count == 0)
            && self.token_usage_coverage.as_ref().is_none_or(|coverage| {
                coverage.attempts == 0
                    && coverage.provider_reported == 0
                    && coverage.unavailable == 0
            })
    }
}

pub(crate) const MAX_STREAM_CAPTURE_BYTES: usize = 1024 * 1024;
pub(crate) const MAX_STREAM_CAPTURE_RECORDS: usize = 4096;

/// A bounded archive of one subprocess stream, not a child transcript reducer.
/// Verified root bindings do not certify child lineage or final-result bytes.
#[derive(Debug, Clone, Default, Serialize)]
pub struct StreamCapture {
    pub session_id: Option<String>,
    pub root_run_id: Option<String>,
    pub identity_verified: bool,
    pub owner: Option<crate::execution_capture::ExecutionOwner>,
    pub execution: Option<crate::execution_capture::SessionExecutionCapture>,
    pub records: Vec<StreamCaptureRecord>,
    pub diagnostics: Vec<String>,
    #[serde(skip)]
    retained_bytes: usize,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StreamCaptureRecord {
    AgentLive {
        stream_index: u64,
        event: Box<astra_turn_core::agent_live_event::AgentLiveEvent>,
    },
    AgentLiveGap {
        stream_index: u64,
        gap: astra_turn_core::agent_live_event::AgentLiveGap,
    },
}

impl StreamCapture {
    pub(crate) fn diagnose(&mut self, code: &str) {
        if !self.diagnostics.iter().any(|existing| existing == code) {
            self.diagnostics.push(code.into());
        }
    }

    pub(crate) fn observe(&mut self, wire: &serde_json::Value, stream_index: u64) {
        use astra_turn_core::agent_live_event::{
            AgentLiveEvent, AgentLiveEventKind, AgentLiveGap, AgentLiveSignal,
        };

        let record = match wire.get("type").and_then(serde_json::Value::as_str) {
            Some("session_bound" | "run_bound") => {
                let Ok(owner) = serde_json::from_value::<crate::execution_capture::ExecutionOwner>(
                    wire["owner"].clone(),
                ) else {
                    self.diagnose("execution_owner_unavailable");
                    return;
                };
                if !owner.is_valid() || self.owner.as_ref().is_some_and(|old| old != &owner) {
                    self.diagnose("execution_owner_conflict");
                    return;
                }
                self.owner = Some(owner);
                return;
            }
            Some("agent_live") => {
                let Ok(event) = serde_json::from_value::<AgentLiveEvent>(wire["event"].clone())
                else {
                    self.diagnose("invalid_agent_live");
                    return;
                };
                if !matches!(
                    &event.kind,
                    AgentLiveEventKind::OutputDelta { .. }
                        | AgentLiveEventKind::AgentTerminated { .. }
                        | AgentLiveEventKind::Signal(
                            AgentLiveSignal::RunStarted { .. }
                                | AgentLiveSignal::TranscriptCommitted { .. }
                        )
                ) {
                    return;
                }
                StreamCaptureRecord::AgentLive {
                    stream_index,
                    event: Box::new(event),
                }
            }
            Some("agent_live_gap") => {
                let Ok(gap) = serde_json::from_value::<AgentLiveGap>(wire["gap"].clone()) else {
                    self.diagnose("invalid_agent_live_gap");
                    return;
                };
                if gap.dropped_event_count != 0 {
                    self.diagnose("agent_live_gap");
                }
                StreamCaptureRecord::AgentLiveGap { stream_index, gap }
            }
            _ => return,
        };
        // Reserve header space for the two validated UUIDs and fixed diagnostic
        // codes. Count serialized records and separators, including metadata.
        let bytes = serde_json::to_vec(&record)
            .expect("typed stream record serializes")
            .len()
            + 1;
        if self.records.len() >= MAX_STREAM_CAPTURE_RECORDS
            || self.retained_bytes.saturating_add(bytes) > MAX_STREAM_CAPTURE_BYTES - 4096
        {
            self.diagnose("capture_truncated");
            return;
        }
        self.retained_bytes += bytes;
        self.records.push(record);
    }
}

/// Provider-reported token usage coverage from the root CLI terminal summary.
/// Missing coverage remains `None`; it must not be interpreted as zero calls.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[non_exhaustive]
pub struct TokenUsageCoverage {
    pub scope: String,
    pub attempts: u32,
    pub provider_reported: u32,
    pub unavailable: u32,
    pub status: String,
}

#[derive(Deserialize)]
struct TokenUsageCoverageWire {
    scope: String,
    attempts: u32,
    provider_reported: u32,
    unavailable: u32,
    status: String,
}

impl<'de> Deserialize<'de> for TokenUsageCoverage {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let wire = TokenUsageCoverageWire::deserialize(deserializer)?;
        let parsed = Self {
            scope: wire.scope,
            attempts: wire.attempts,
            provider_reported: wire.provider_reported,
            unavailable: wire.unavailable,
            status: wire.status,
        };
        parsed.validate().map_err(serde::de::Error::custom)
    }
}

impl TokenUsageCoverage {
    fn from_terminal_json(value: &serde_json::Value) -> Option<Self> {
        serde_json::from_value(value.clone()).ok()
    }

    fn validate(self) -> Result<Self, &'static str> {
        let expected_status = if self.attempts == 0 || self.provider_reported == 0 {
            "none"
        } else if self.unavailable == 0 {
            "complete"
        } else {
            "partial"
        };
        if self.scope != "logical_provider_calls"
            || self.provider_reported.checked_add(self.unavailable) != Some(self.attempts)
            || self.status != expected_status
        {
            return Err("inconsistent logical provider-call token usage coverage");
        }
        Ok(self)
    }
}

impl RunOutcome {
    /// Public constructor that external callers (integration tests,
    /// embedders) can use without fighting `#[non_exhaustive]`.
    /// Starts from defaults and sets `model`. Override additional
    /// fields with the dedicated `with_*` setters since
    /// `#[non_exhaustive]` prevents struct-update syntax from other
    /// crates.
    ///
    /// ```
    /// use astra_test_harness::runner::RunOutcome;
    /// let out = RunOutcome::new("my-model")
    ///     .with_exit_code(42)
    ///     .with_session_id("sess-x");
    /// # let _ = out;
    /// ```
    pub fn new(model: impl Into<String>) -> Self {
        Self {
            model: model.into(),
            ..Default::default()
        }
    }

    pub fn with_exit_code(mut self, code: i32) -> Self {
        self.exit_code = code;
        self
    }

    pub fn with_text(mut self, text: impl Into<String>) -> Self {
        self.text = text.into();
        self
    }

    pub fn with_stderr(mut self, stderr: impl Into<String>) -> Self {
        self.stderr = stderr.into();
        self
    }

    pub fn with_session_id(mut self, id: impl Into<String>) -> Self {
        self.session_id = Some(id.into());
        self
    }

    pub fn with_tools_used(mut self, tools: Vec<String>) -> Self {
        self.tool_calls_count = tools.len() as u32;
        self.tools_used = tools;
        self
    }

    pub fn with_final_state(mut self, state: impl Into<String>) -> Self {
        self.final_state = Some(state.into());
        self
    }

    pub fn with_interruption_kind(mut self, kind: impl Into<String>) -> Self {
        self.interruption_kind = Some(kind.into());
        self
    }

    pub fn with_error_kind(mut self, kind: impl Into<String>) -> Self {
        self.error_kind = Some(kind.into());
        self
    }
}

#[derive(Debug, Clone)]
pub struct RunnerConfig {
    /// Path to the astra release binary.
    pub astra_bin: PathBuf,
    /// Models to run each case against when the case's `models:`
    /// field is empty. CLI `--models` provides this.
    pub fallback_models: Vec<String>,
    /// Optional shared working directory — harness runs from here
    /// so relative paths in cases (if ever added) are stable.
    pub working_dir: Option<PathBuf>,
    /// Optional profile name passed as `--profile <name>` to astra
    /// subprocesses. Set by preflight auto-register to isolate
    /// harness credentials from the user's active profile.
    pub profile: Option<String>,
    /// Authorized namespaces containing artifacts for this run. A remote run
    /// normally has a profile-scoped CLI journal and account-scoped server
    /// step events.
    pub artifact_owner_scopes: Vec<astra_services::OwnerScope>,
    /// Explicit opt-in for private, bounded subprocess stream sidecars.
    pub artifacts_dir: Option<PathBuf>,
    /// Require every run to prove that typed asynchronous subsystem work
    /// remained healthy using its durable session journal.
    pub require_session_subsystem_health: bool,
    /// Require the same proof for cases that explicitly exercise Memoria.
    /// Unrelated cases keep running and report their own criteria when an
    /// optional memory backend is degraded.
    pub require_memoria_subsystem_health: bool,
    /// Maximum time to wait for the server's durable asynchronous settlement
    /// marker after the visible chat process exits.
    pub session_settle_timeout: std::time::Duration,
    /// Shared user-cancel signal for active CLI subprocesses. The suite uses
    /// the same flag to avoid launching queued cases after cancellation.
    pub cancel_flag: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
    /// Delete sessions created by this harness after their evidence has been
    /// captured. A resumed `--session-id` is never owned by the harness and
    /// is therefore left untouched.
    pub cleanup_created_sessions: bool,
    pub(crate) fresh_memory_profile: Option<String>,
}

impl RunnerConfig {
    pub fn new(astra_bin: impl Into<PathBuf>) -> Self {
        Self {
            astra_bin: astra_bin.into(),
            fallback_models: Vec::new(),
            working_dir: None,
            profile: None,
            artifact_owner_scopes: Vec::new(),
            artifacts_dir: None,
            require_session_subsystem_health: false,
            require_memoria_subsystem_health: false,
            session_settle_timeout: std::time::Duration::ZERO,
            cancel_flag: None,
            cleanup_created_sessions: false,
            fresh_memory_profile: None,
        }
    }

    /// Never fall back to an existing account for destructive memory cases.
    /// Registration and credential persistence belong to the ordinary CLI.
    pub async fn register_fresh_owner(&mut self) -> Result<(), crate::preflight::PreflightError> {
        use crate::preflight::PreflightError;
        let registration_failed = || PreflightError::AuthFailed {
            detail: "fresh owner registration failed; refusing to use an existing account".into(),
        };
        let profile = format!("harness-{}", uuid::Uuid::new_v4().simple());
        crate::preflight::run_preflight(&self.astra_bin, &[], Some(&profile), None, false).await?;
        let output = tokio::process::Command::new(&self.astra_bin)
            .args([
                "--profile",
                &profile,
                "register",
                "--username",
                &profile,
                "--email",
                &format!("{profile}@example.test"),
                "--password",
                &uuid::Uuid::new_v4().to_string(),
            ])
            .kill_on_drop(true)
            .output()
            .await
            .map_err(|_| registration_failed())?;
        if !output.status.success() {
            return Err(registration_failed());
        }
        let identity = resolve_runner_profile_owner(Some(&profile))
            .map_err(|detail| PreflightError::AuthFailed { detail })?;
        self.artifact_owner_scopes = identity.artifact_owner_scopes;
        self.profile = Some(profile.clone());
        self.fresh_memory_profile = Some(profile);
        Ok(())
    }

    pub fn with_fallback_models(mut self, models: Vec<String>) -> Self {
        self.fallback_models = models;
        self
    }

    pub fn with_required_session_subsystem_health(mut self) -> Self {
        self.require_session_subsystem_health = true;
        // Explicit subsystem settlement checks can wait for their evidence.
        self.session_settle_timeout = std::time::Duration::from_secs(75);
        self
    }

    pub fn with_required_memoria_subsystem_health(mut self) -> Self {
        self.require_memoria_subsystem_health = true;
        // Explicit subsystem settlement checks can wait for their evidence.
        self.session_settle_timeout = std::time::Duration::from_secs(75);
        self
    }
}

/// Parse astra's `--json` stdout into a RunOutcome skeleton.
/// The executor fills the real process status and stderr afterward. Empty
/// stdout is deliberately left marker-free so an early non-zero process exit
/// remains classifiable; non-empty malformed/invalid envelopes carry
/// [`PROTOCOL_ERROR_MARKER`] and fail closed regardless of process status.
pub(crate) fn parse_json_outcome(stdout: &str, model: &str) -> RunOutcome {
    let trimmed = stdout.trim();
    let v: serde_json::Value = match serde_json::from_str(trimmed) {
        Ok(v) => v,
        Err(parse_err) => {
            // `astra chat --json` printed something that isn't JSON.
            // Usual causes: the child printed a panic backtrace, a
            // deprecation notice, or hit an error before the JSON
            // envelope. Returning `exit_code: 0` on top of garbage
            // would let that garbage sail past every criterion, so
            // surface the anomaly on stderr where the reviewer can
            // see it — the caller subsequently overwrites exit_code
            // with the real process status.
            //
            // Skip the warning when stdout is empty: the usual cause
            // is a child that errored early and printed only to
            // stderr (credential failure, missing binary). Printing
            // "parse fallback" on every such run drowns the real
            // stderr error in harness noise.
            if !trimmed.is_empty() {
                let preview: String = trimmed.chars().take(160).collect();
                eprintln!(
                    "[astra-test] WARNING: stdout from astra chat --json was not valid JSON \
                     ({parse_err}); recording protocol failure. Preview: {preview:?}"
                );
                return invalid_json_envelope(
                    model,
                    trimmed,
                    &format!("stdout is not valid JSON: {parse_err}"),
                );
            }
            return RunOutcome {
                model: model.into(),
                exit_code: -1,
                text: trimmed.to_string(),
                stderr: String::new(),
                session_id: None,
                run_id: None,
                tool_calls_count: 0,
                tools_used: vec![],
                completion_tokens: 0,
                prompt_tokens: 0,
                cached_input_tokens: 0,
                cache_creation_tokens: 0,
                token_usage_coverage: None,
                duration_ms: 0,
                turn_rounds: 0,
                cache_hits: 0,
                total_tool_calls: 0,
                merged_tool_calls: None,
                ttft_ms: 0,
                final_state: None,
                interruption_kind: None,
                error_kind: None,
                error_code: None,
                server_admission_not_dispatched: false,
                explain_capture: None,
                stream_capture: None,
                tool_result_class_counts: Default::default(),
            };
        }
    };

    // A syntactically valid JSON object is not necessarily an Astra outcome.
    // Do not default missing protocol fields to zero: an executor that emits
    // `{}` must not satisfy an ExitCode(0) case merely because its process
    // happened to exit successfully. The CLI's headless contract always
    // carries these typed terminal fields.
    let Some(object) = v.as_object() else {
        return invalid_json_envelope(model, trimmed, "top-level value must be an object");
    };
    let has_text = object.get("text").is_some_and(serde_json::Value::is_string);
    let has_exit_code = object
        .get("exit_code")
        .is_some_and(serde_json::Value::is_i64);
    let has_tool_count = object
        .get("tool_calls_count")
        .is_some_and(serde_json::Value::is_u64);
    let has_tools = object
        .get("tools_used")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|tools| tools.iter().all(serde_json::Value::is_string));
    let has_completion_tokens = object
        .get("completion_tokens")
        .is_some_and(serde_json::Value::is_u64);
    let has_prompt_tokens = ["fresh_prompt_tokens", "prompt_tokens"]
        .iter()
        .any(|key| object.get(*key).is_some_and(serde_json::Value::is_u64));
    if !(has_text
        && has_exit_code
        && has_tool_count
        && has_tools
        && has_completion_tokens
        && has_prompt_tokens)
    {
        return invalid_json_envelope(
            model,
            trimmed,
            "missing or mistyped required fields: text:string, exit_code:integer, \
             tool_calls_count:integer, tools_used:array<string>, completion_tokens:integer, \
             fresh_prompt_tokens|prompt_tokens:integer",
        );
    }

    let text = v
        .get("text")
        .and_then(|x| x.as_str())
        .unwrap_or("")
        .to_string();
    RunOutcome {
        model: model.into(),
        exit_code: v.get("exit_code").and_then(|x| x.as_i64()).unwrap_or(0) as i32,
        text,
        stderr: v
            .get("error")
            .and_then(|value| value.as_str())
            .unwrap_or("")
            .to_owned(),
        session_id: v
            .get("session_id")
            .and_then(|x| x.as_str())
            .map(str::to_string),
        run_id: v.get("run_id").and_then(|x| x.as_str()).map(str::to_string),
        tool_calls_count: {
            // The JSON envelope reports tool_calls_count as u64 but
            // `ToolsCountBetween` compares against u32. A pathological
            // runaway agent exceeding u32::MAX would wrap silently;
            // saturate + warn so the anomaly is visible instead of
            // quietly causing a "tool_calls_count=0" FAIL message
            // that reads like a missing-tool bug.
            let raw = v
                .get("tool_calls_count")
                .and_then(|x| x.as_u64())
                .unwrap_or(0);
            if raw > u32::MAX as u64 {
                eprintln!(
                    "[astra-test] WARNING: tool_calls_count {raw} exceeds u32::MAX \
                     ({}); saturating. Almost certainly a runaway loop.",
                    u32::MAX
                );
                u32::MAX
            } else {
                raw as u32
            }
        },
        tools_used: v
            .get("tools_used")
            .and_then(|x| x.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default(),
        completion_tokens: v
            .get("completion_tokens")
            .and_then(|x| x.as_u64())
            .unwrap_or(0),
        prompt_tokens: v
            .get("fresh_prompt_tokens")
            .and_then(|x| x.as_u64())
            .or_else(|| v.get("prompt_tokens").and_then(|x| x.as_u64()))
            .unwrap_or(0),
        cached_input_tokens: v
            .get("cached_input_tokens")
            .or_else(|| v.get("cache").and_then(|cache| cache.get("read_tokens")))
            .and_then(|x| x.as_u64())
            .unwrap_or(0),
        cache_creation_tokens: v
            .get("cache_creation_tokens")
            .or_else(|| {
                v.get("cache")
                    .and_then(|cache| cache.get("creation_tokens"))
            })
            .and_then(|x| x.as_u64())
            .unwrap_or(0),
        token_usage_coverage: v
            .get("token_usage_coverage")
            .and_then(TokenUsageCoverage::from_terminal_json),
        duration_ms: 0,
        turn_rounds: v
            .get("llm_rounds")
            .and_then(|x| x.as_u64())
            .unwrap_or(0)
            .min(u64::from(u32::MAX)) as u32,
        explain_capture: None,
        stream_capture: None,
        cache_hits: 0,
        total_tool_calls: 0,
        merged_tool_calls: None,
        ttft_ms: v.get("ttft_ms").and_then(|x| x.as_u64()).unwrap_or(0),
        final_state: v
            .get("final_state")
            .and_then(|x| x.as_str())
            .map(str::to_string),
        interruption_kind: v
            .get("interruption_kind")
            .and_then(|x| x.as_str())
            .map(str::to_string),
        error_kind: v
            .get("error_kind")
            .and_then(|x| x.as_str())
            .map(str::to_string),
        error_code: v
            .get("error_code")
            .and_then(|value| value.as_str())
            .map(str::to_owned),
        server_admission_not_dispatched: v
            .get("server_admission_not_dispatched")
            .and_then(|value| value.as_bool())
            .unwrap_or(false),
        tool_result_class_counts: v
            .get("tool_result_class_counts")
            .and_then(|x| x.as_object())
            .map(|map| {
                map.iter()
                    .filter_map(|(key, value)| {
                        value
                            .as_u64()
                            .map(|count| (key.clone(), count.min(u32::MAX as u64) as u32))
                    })
                    .collect()
            })
            .unwrap_or_default(),
    }
}

/// Parse the current CLI terminal envelope at a trust boundary. The loose
/// field extraction above remains useful for rendering malformed evidence,
/// but no executor, preflight probe, or dashboard path may certify it.
pub(crate) fn parse_strict_cli_outcome(stdout: &str, model: &str) -> Result<RunOutcome, String> {
    let value: serde_json::Value = serde_json::from_str(stdout.trim())
        .map_err(|error| format!("stdout is not valid JSON: {error}"))?;
    let object = value
        .as_object()
        .ok_or("terminal outcome must be a JSON object")?;
    let is_string_or_null = |key: &str| {
        object
            .get(key)
            .is_some_and(|value| value.is_null() || value.is_string())
    };
    let has_string_or_null = [
        "trace_id",
        "request_id",
        "run_id",
        "session_id",
        "interruption_kind",
        "persistence_error",
        "error_kind",
    ]
    .into_iter()
    .all(is_string_or_null);
    if object
        .get("error")
        .is_some_and(|value| !value.is_null() && !value.is_string())
    {
        return Err("terminal outcome has invalid error diagnostic".into());
    }
    if object
        .get("server_admission_not_dispatched")
        .is_some_and(|value| !value.is_boolean())
        || object
            .get("error_code")
            .is_some_and(|value| !value.is_null() && !value.is_string())
    {
        return Err("terminal outcome has invalid local rejection fields".into());
    }
    let cache = object
        .get("cache")
        .and_then(serde_json::Value::as_object)
        .ok_or("terminal outcome missing object 'cache'")?;
    // The CLI preserves unknown reads as null after an unmetered attempt,
    // even if a retry completed the task. Keep the typed terminal and journal.
    let read = cache.get("read_tokens").and_then(serde_json::Value::as_u64);
    let hit = cache.get("hit");
    if !matches!(
        (hit, read),
        (Some(serde_json::Value::Null), Some(0))
            | (Some(serde_json::Value::Bool(false)), Some(0))
            | (Some(serde_json::Value::Bool(true)), Some(1..))
    ) || !cache
        .get("creation_tokens")
        .is_some_and(serde_json::Value::is_u64)
    {
        return Err("terminal outcome has invalid cache hit or token counts".into());
    }
    let class_counts_valid = object
        .get("tool_result_class_counts")
        .and_then(serde_json::Value::as_object)
        .is_some_and(|counts| counts.values().all(serde_json::Value::is_u64));
    let llm_rounds_valid = object
        .get("llm_rounds")
        .is_some_and(|value| value.is_null() || value.is_u64());
    let fields_valid = object.get("text").is_some_and(serde_json::Value::is_string)
        && object
            .get("final_state")
            .is_some_and(serde_json::Value::is_string)
        && object
            .get("interruption_kind")
            .is_some_and(|value| value.is_null() || value.is_string())
        && object
            .get("tool_calls_count")
            .is_some_and(serde_json::Value::is_u64)
        && object
            .get("tools_used")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|tools| tools.iter().all(serde_json::Value::is_string))
        && object
            .get("completion_tokens")
            .is_some_and(serde_json::Value::is_u64)
        && object
            .get("prompt_tokens")
            .is_some_and(serde_json::Value::is_u64)
        && object
            .get("fresh_prompt_tokens")
            .is_some_and(serde_json::Value::is_u64)
        && object
            .get("exit_code")
            .is_some_and(serde_json::Value::is_i64)
        && object
            .get("success")
            .is_some_and(serde_json::Value::is_boolean)
        && has_string_or_null
        && class_counts_valid
        && llm_rounds_valid;
    if !fields_valid {
        return Err(
            "terminal outcome missing or mistyping required typed fields: \
             trace_id/request_id/run_id/session_id, text, final_state, interruption_kind, \
             tool_result_class_counts, prompt_tokens/fresh_prompt_tokens, \
             completion_tokens, llm_rounds, tool_calls_count, tools_used, exit_code, \
             success, persistence_error, error_kind"
                .to_string(),
        );
    }

    let exit_code = object["exit_code"]
        .as_i64()
        .and_then(|value| i32::try_from(value).ok())
        .ok_or("terminal outcome exit_code is outside i32 range")?;
    if exit_code < 0 {
        return Err("terminal outcome exit_code must be non-negative".to_string());
    }
    let success = object["success"]
        .as_bool()
        .expect("validated success boolean");
    if success != (exit_code == 0) {
        return Err(format!(
            "terminal outcome success={} disagrees with exit_code={exit_code}",
            success
        ));
    }
    let final_state = object["final_state"]
        .as_str()
        .expect("validated final_state string");
    if !matches!(final_state, "" | "completed" | "interrupted" | "failed") {
        return Err(format!(
            "terminal outcome final_state has unknown value {final_state:?}"
        ));
    }
    if success && final_state != "completed" {
        return Err(format!(
            "successful terminal outcome must have final_state=completed, got {final_state:?}"
        ));
    }
    if success && !object["error_kind"].is_null() {
        return Err("successful terminal outcome must not carry error_kind".to_string());
    }
    if success && !object["persistence_error"].is_null() {
        return Err("successful terminal outcome must not carry persistence_error".to_string());
    }
    if !success
        && object["error_kind"]
            .as_str()
            .is_none_or(|kind| kind.trim().is_empty())
    {
        return Err("failed terminal outcome must carry a non-empty error_kind".to_string());
    }
    if object["interruption_kind"].is_string() && final_state != "interrupted" {
        return Err("interruption_kind requires final_state=interrupted".to_string());
    }
    if final_state == "interrupted" && object["interruption_kind"].is_null() {
        return Err("interrupted terminal outcome is missing interruption_kind".to_string());
    }
    if let Some(session_id) = object["session_id"].as_str()
        && !crate::session_identity::is_valid_server_session_id(session_id)
    {
        return Err("terminal outcome session_id is not a server UUID".to_string());
    }
    if success && object["session_id"].is_null() {
        return Err("successful terminal outcome is missing session_id".to_string());
    }
    if success
        && object["run_id"]
            .as_str()
            .is_none_or(|run_id| run_id.trim().is_empty())
    {
        return Err("successful terminal outcome is missing run_id".to_string());
    }
    if let Some(run_id) = object["run_id"].as_str()
        && run_id.trim().is_empty()
    {
        return Err("terminal outcome run_id must not be empty".to_string());
    }
    let outcome = parse_json_outcome(stdout, model);
    if outcome.stderr.starts_with(PROTOCOL_ERROR_MARKER) {
        return Err(outcome.text);
    }
    if outcome.server_admission_not_dispatched
        && (!outcome.is_pre_execution_failure()
            || object["prompt_tokens"].as_u64() != Some(0)
            || object["cache"]["read_tokens"].as_u64() != Some(0)
            || object["cache"]["creation_tokens"].as_u64() != Some(0)
            || object
                .get("token_usage_coverage")
                .is_some_and(|value| !value.is_null())
                && outcome.token_usage_coverage.is_none()
            || object
                .get("server_terminal_authoritative")
                .is_some_and(|value| value.as_bool() != Some(false)))
    {
        return Err("non-dispatch fact contradicts terminal execution evidence".into());
    }
    Ok(outcome)
}

/// Reconcile the producer-declared exit code with the OS process status. A
/// valid non-empty envelope must agree with the process; otherwise the
/// evidence is a protocol failure and can never satisfy an exit criterion.
pub(crate) fn reconcile_process_exit(
    mut outcome: RunOutcome,
    stdout: &str,
    process_exit: i32,
) -> RunOutcome {
    let protocol_error = outcome.stderr.starts_with(PROTOCOL_ERROR_MARKER);
    let empty_stdout_success = stdout.trim().is_empty() && process_exit == 0;
    if protocol_error || empty_stdout_success {
        outcome.exit_code = -1;
    } else if !stdout.trim().is_empty() && outcome.exit_code != process_exit {
        let declared = outcome.exit_code;
        outcome.exit_code = -1;
        outcome.stderr = PROTOCOL_ERROR_MARKER.into();
        outcome.text = format!(
            "invalid terminal outcome: envelope exit_code {declared} disagrees with process exit {process_exit}"
        );
    } else {
        outcome.exit_code = process_exit;
    }
    outcome
}

fn invalid_json_envelope(model: &str, payload: &str, reason: &str) -> RunOutcome {
    let preview: String = payload.chars().take(512).collect();
    eprintln!(
        "[astra-test] WARNING: stdout from astra chat --json violated the outcome envelope: {reason}"
    );
    RunOutcome {
        error_code: None,
        server_admission_not_dispatched: false,
        model: model.into(),
        exit_code: -1,
        text: format!("invalid JSON outcome envelope: {reason}; payload={preview}"),
        stderr: PROTOCOL_ERROR_MARKER.into(),
        session_id: None,
        run_id: None,
        tool_calls_count: 0,
        tools_used: vec![],
        completion_tokens: 0,
        prompt_tokens: 0,
        cached_input_tokens: 0,
        cache_creation_tokens: 0,
        token_usage_coverage: None,
        duration_ms: 0,
        turn_rounds: 0,
        cache_hits: 0,
        total_tool_calls: 0,
        merged_tool_calls: None,
        ttft_ms: 0,
        final_state: None,
        interruption_kind: None,
        error_kind: None,
        explain_capture: None,
        stream_capture: None,
        tool_result_class_counts: Default::default(),
    }
}

/// Which models to run a case on: case-level override if set,
/// else config fallback list. Errors when both are empty.
pub fn resolve_models(case: &Case, cfg: &RunnerConfig) -> Result<Vec<String>, anyhow::Error> {
    let selected = match &case.models {
        Some(m) => {
            if m.is_empty() {
                return Err(anyhow::anyhow!(
                    "case {:?} has an explicitly empty models list",
                    case.name
                ));
            }
            m
        }
        None => {
            if cfg.fallback_models.is_empty() {
                return Err(anyhow::anyhow!(
                    "case {:?} has no `models:` list and --models CLI flag was not set",
                    case.name
                ));
            } else {
                &cfg.fallback_models
            }
        }
    };
    crate::case::canonicalize_model_ids(selected).map_err(anyhow::Error::msg)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_json_outcome_happy_path() {
        let stdout = r#"{
            "session_id": "s1",
            "run_id": "r1",
            "text": "hi",
            "exit_code": 0,
            "tool_calls_count": 2,
            "tools_used": ["a", "b"],
            "completion_tokens": 10,
            "prompt_tokens": 30,
            "fresh_prompt_tokens": 20,
            "llm_rounds": 3,
            "cache": {"read_tokens": 7, "creation_tokens": 3}
        }"#;
        let out = parse_json_outcome(stdout, "m");
        assert_eq!(out.model, "m");
        assert_eq!(out.session_id.as_deref(), Some("s1"));
        assert_eq!(out.tool_calls_count, 2);
        assert_eq!(out.tools_used, vec!["a", "b"]);
        assert_eq!(out.prompt_tokens, 20);
        assert_eq!(out.turn_rounds, 3);
        assert_eq!(out.cached_input_tokens, 7);
        assert_eq!(out.cache_creation_tokens, 3);
    }

    #[test]
    fn parse_json_outcome_preserves_valid_root_usage_coverage() {
        let stdout = r#"{
            "text": "ok",
            "exit_code": 0,
            "tool_calls_count": 0,
            "tools_used": [],
            "completion_tokens": 5,
            "fresh_prompt_tokens": 10,
            "token_usage_coverage": {
                "scope": "logical_provider_calls",
                "attempts": 3,
                "provider_reported": 2,
                "unavailable": 1,
                "status": "partial"
            }
        }"#;
        let out = parse_json_outcome(stdout, "m");
        assert_eq!(
            out.token_usage_coverage,
            Some(TokenUsageCoverage {
                scope: "logical_provider_calls".into(),
                attempts: 3,
                provider_reported: 2,
                unavailable: 1,
                status: "partial".into(),
            })
        );
    }

    #[test]
    fn parse_json_outcome_does_not_trust_inconsistent_usage_coverage() {
        let stdout = r#"{
            "text": "ok",
            "exit_code": 0,
            "tool_calls_count": 0,
            "tools_used": [],
            "completion_tokens": 5,
            "fresh_prompt_tokens": 10,
            "token_usage_coverage": {
                "scope": "logical_provider_calls",
                "attempts": 3,
                "provider_reported": 2,
                "unavailable": 0,
                "status": "complete"
            }
        }"#;
        let out = parse_json_outcome(stdout, "m");
        assert!(out.token_usage_coverage.is_none());
        assert_eq!(
            out.exit_code, 0,
            "coverage is observational, not execution authority"
        );
    }

    #[test]
    fn usage_coverage_deserialization_validates_wire_and_preserves_legacy_reports() {
        let valid = TokenUsageCoverage {
            scope: "logical_provider_calls".into(),
            attempts: 2,
            provider_reported: 1,
            unavailable: 1,
            status: "partial".into(),
        };
        let encoded = serde_json::to_string(&valid).unwrap();
        assert_eq!(
            serde_json::from_str::<TokenUsageCoverage>(&encoded).unwrap(),
            valid
        );

        let mut old_outcome = serde_json::to_value(RunOutcome::new("m")).unwrap();
        old_outcome
            .as_object_mut()
            .unwrap()
            .remove("token_usage_coverage");
        let old_outcome: RunOutcome = serde_json::from_value(old_outcome).unwrap();
        assert!(old_outcome.token_usage_coverage.is_none());

        let invalid_scope = encoded.replace("logical_provider_calls", "session_tree");
        assert!(serde_json::from_str::<TokenUsageCoverage>(&invalid_scope).is_err());
        let invalid_status = encoded.replace("partial", "complete");
        assert!(serde_json::from_str::<TokenUsageCoverage>(&invalid_status).is_err());
    }

    #[test]
    fn parse_json_outcome_uses_prompt_tokens_when_fresh_bucket_missing() {
        let stdout = r#"{
            "text": "legacy",
            "exit_code": 0,
            "tool_calls_count": 0,
            "tools_used": [],
            "completion_tokens": 5,
            "prompt_tokens": 20,
            "cache": {"read_tokens": 7, "creation_tokens": 3}
        }"#;
        let out = parse_json_outcome(stdout, "m");
        assert_eq!(out.prompt_tokens, 20);
        assert_eq!(out.cached_input_tokens, 7);
        assert_eq!(out.cache_creation_tokens, 3);
    }

    #[test]
    fn parse_json_outcome_fallback_on_invalid_json() {
        let out = parse_json_outcome("not json", "m");
        assert!(out.text.contains("not json"));
        assert_eq!(out.tool_calls_count, 0);
        assert_eq!(
            out.exit_code, -1,
            "fallback must signal anomaly via exit_code=-1"
        );
    }

    #[test]
    fn parse_json_outcome_rejects_valid_json_with_missing_protocol_fields() {
        let out = parse_json_outcome("{}", "m");
        assert_eq!(out.exit_code, -1);
        assert!(out.text.contains("invalid JSON outcome envelope"));

        let out = parse_json_outcome(
            r#"{"text":"ok","exit_code":0,"tool_calls_count":0,"tools_used":[],"completion_tokens":0,"prompt_tokens":"zero"}"#,
            "m",
        );
        assert_eq!(out.exit_code, -1);
        assert!(out.text.contains("prompt_tokens:integer"));
    }

    #[test]
    fn parse_json_outcome_rejects_mistyped_tools_used_and_preserves_valid_prompt_alias() {
        let out = parse_json_outcome(
            r#"{"text":"ok","exit_code":0,"tool_calls_count":0,"tools_used":["Read",1],"completion_tokens":0,"prompt_tokens":0}"#,
            "m",
        );
        assert_eq!(out.exit_code, -1);
        assert!(out.text.contains("tools_used:array<string>"));

        let out = parse_json_outcome(
            r#"{"text":"ok","exit_code":0,"tool_calls_count":0,"tools_used":[],"completion_tokens":0,"fresh_prompt_tokens":"bad","prompt_tokens":9}"#,
            "m",
        );
        assert_eq!(out.exit_code, 0);
        assert_eq!(out.prompt_tokens, 9);
    }

    fn strict_outcome_fixture() -> serde_json::Value {
        serde_json::json!({
            "trace_id": null,
            "request_id": null,
            "run_id": "run-1",
            "session_id": "550e8400-e29b-41d4-a716-446655440000",
            "text": "ok",
            "final_state": "completed",
            "interruption_kind": null,
            "tool_result_class_counts": {},
            "prompt_tokens": 0,
            "fresh_prompt_tokens": 0,
            "cache": {"hit": false, "read_tokens": 0, "creation_tokens": 0},
            "completion_tokens": 0,
            "llm_rounds": 0,
            "tool_calls_count": 0,
            "tools_used": [],
            "persistence_error": null,
            "exit_code": 0,
            "success": true,
            "error_kind": null
        })
    }

    #[test]
    fn strict_terminal_keeps_session_after_unmetered_attempt_and_validates_cache_evidence() {
        use serde_json::json;

        let mut terminal = strict_outcome_fixture();
        terminal["llm_rounds"] = json!(2);
        terminal["cache"]["hit"] = json!(null);
        let outcome = parse_strict_cli_outcome(&terminal.to_string(), "m").unwrap();
        assert_eq!(
            outcome.session_id.as_deref(),
            terminal["session_id"].as_str()
        );
        assert_eq!(outcome.exit_code, 0);
        for (hit, read) in [
            (json!(null), 9),
            (json!(false), 9),
            (json!(true), 0),
            (json!("true"), 9),
        ] {
            terminal["cache"]["hit"] = hit;
            terminal["cache"]["read_tokens"] = json!(read);
            assert!(
                parse_strict_cli_outcome(&terminal.to_string(), "m")
                    .unwrap_err()
                    .contains("cache")
            );
        }
        terminal["cache"]["hit"] = json!(true);
        assert_eq!(
            parse_strict_cli_outcome(&terminal.to_string(), "m")
                .unwrap()
                .cached_input_tokens,
            9
        );
        terminal["cache"].as_object_mut().unwrap().remove("hit");
        assert!(parse_strict_cli_outcome(&terminal.to_string(), "m").is_err());

        let mut rejected = strict_outcome_fixture();
        rejected["cache"]["hit"] = json!(null);
        rejected["exit_code"] = json!(1);
        rejected["success"] = json!(false);
        rejected["run_id"] = json!(null);
        rejected["text"] = json!("");
        rejected["final_state"] = json!("failed");
        rejected["error_kind"] = json!("tool_unavailable");
        rejected["server_admission_not_dispatched"] = json!(true);
        assert!(
            parse_strict_cli_outcome(&rejected.to_string(), "m")
                .unwrap()
                .is_pre_execution_failure()
        );
        rejected["cache"] = json!({"hit":true,"read_tokens":1,"creation_tokens":0});
        assert!(parse_strict_cli_outcome(&rejected.to_string(), "m").is_err());
    }

    #[test]
    fn strict_terminal_validator_rejects_missing_and_contradictory_fields() {
        let valid = strict_outcome_fixture().to_string();
        assert!(parse_strict_cli_outcome(&valid, "m").is_ok());

        let mut missing = strict_outcome_fixture();
        missing.as_object_mut().unwrap().remove("success");
        assert!(parse_strict_cli_outcome(&missing.to_string(), "m").is_err());

        let mut contradictory = strict_outcome_fixture();
        contradictory["success"] = serde_json::json!(false);
        assert!(parse_strict_cli_outcome(&contradictory.to_string(), "m").is_err());

        let mut persistence_contradiction = strict_outcome_fixture();
        persistence_contradiction["persistence_error"] = serde_json::json!("write failed");
        assert!(parse_strict_cli_outcome(&persistence_contradiction.to_string(), "m").is_err());

        // The CLI's real fatal envelope uses failed, not interrupted. Retain
        // its identity and observed output so the failure can be investigated.
        let mut failed = strict_outcome_fixture();
        failed["final_state"] = serde_json::json!("failed");
        failed["success"] = serde_json::json!(false);
        failed["exit_code"] = serde_json::json!(1);
        failed["error_kind"] = serde_json::json!("unknown");
        failed["text"] = serde_json::json!("observed partial answer");
        let parsed = parse_strict_cli_outcome(&failed.to_string(), "m").unwrap();
        assert_eq!(parsed.exit_code, 1);
        assert_eq!(parsed.run_id.as_deref(), Some("run-1"));
        assert_eq!(
            parsed.session_id.as_deref(),
            strict_outcome_fixture()["session_id"].as_str()
        );
        assert_eq!(parsed.text, "observed partial answer");
        failed["exit_code"] = serde_json::json!(0);
        failed["success"] = serde_json::json!(true);
        assert!(parse_strict_cli_outcome(&failed.to_string(), "m").is_err());
    }

    #[test]
    fn process_exit_mismatch_is_protocol_failure_in_both_directions() {
        let outcome = RunOutcome {
            exit_code: 0,
            ..RunOutcome::new("m")
        };
        let forward = reconcile_process_exit(outcome.clone(), "{}", 42);
        assert_eq!(forward.exit_code, -1);
        assert!(forward.text.contains("disagrees"));

        let reverse = reconcile_process_exit(
            RunOutcome {
                exit_code: 42,
                ..RunOutcome::new("m")
            },
            "{}",
            0,
        );
        assert_eq!(reverse.exit_code, -1);
        assert!(reverse.text.contains("disagrees"));
    }

    #[test]
    fn resolve_models_uses_case_override() {
        let case = Case {
            name: "c".into(),
            description: None,
            prompt: "p".into(),
            prompt_variants: vec![],
            models: Some(vec!["opus".into()]),
            required_models: vec![],
            criteria: vec![],
            debug_log: false,
            extra_cli_args: vec![],
            timeout_seconds: 180,
            cli_wall_time_seconds: None,
            capability: None,
            required_cache_scope: None,
            difficulty: None,
            weight: 1.0,
            steps: vec![],
            cli_env: std::collections::HashMap::new(),
            setup_cmd: None,
            verify_cmd: None,
            teardown_cmd: None,
            cleanup_memory_records: false,
            requires_memoria: false,
        };
        let cfg = RunnerConfig::new("astra").with_fallback_models(vec!["sonnet".into()]);
        assert_eq!(resolve_models(&case, &cfg).unwrap(), vec!["opus"]);
    }

    #[test]
    fn resolve_models_falls_back_to_cli_list() {
        let case = Case {
            name: "c".into(),
            description: None,
            prompt: "p".into(),
            prompt_variants: vec![],
            models: None,
            required_models: vec![],
            criteria: vec![],
            debug_log: false,
            extra_cli_args: vec![],
            timeout_seconds: 180,
            cli_wall_time_seconds: None,
            capability: None,
            required_cache_scope: None,
            difficulty: None,
            weight: 1.0,
            steps: vec![],
            cli_env: std::collections::HashMap::new(),
            setup_cmd: None,
            verify_cmd: None,
            teardown_cmd: None,
            cleanup_memory_records: false,
            requires_memoria: false,
        };
        let cfg = RunnerConfig::new("astra")
            .with_fallback_models(vec!["sonnet".into(), "minimax".into()]);
        let m = resolve_models(&case, &cfg).unwrap();
        assert_eq!(m, vec!["sonnet", "minimax"]);
    }

    #[test]
    fn resolve_models_errors_when_no_source() {
        let case = Case {
            name: "c".into(),
            description: None,
            prompt: "p".into(),
            prompt_variants: vec![],
            models: None,
            required_models: vec![],
            criteria: vec![],
            debug_log: false,
            extra_cli_args: vec![],
            timeout_seconds: 180,
            cli_wall_time_seconds: None,
            capability: None,
            required_cache_scope: None,
            difficulty: None,
            weight: 1.0,
            steps: vec![],
            cli_env: std::collections::HashMap::new(),
            setup_cmd: None,
            verify_cmd: None,
            teardown_cmd: None,
            cleanup_memory_records: false,
            requires_memoria: false,
        };
        let cfg = RunnerConfig::new("astra");
        assert!(resolve_models(&case, &cfg).is_err());
    }

    #[test]
    fn resolve_models_rejects_blank_and_duplicate_matrix_ids() {
        let mut case = Case {
            name: "c".into(),
            description: None,
            prompt: "p".into(),
            prompt_variants: vec![],
            models: None,
            required_models: vec![],
            criteria: vec![],
            debug_log: false,
            extra_cli_args: vec![],
            timeout_seconds: 180,
            cli_wall_time_seconds: None,
            capability: None,
            required_cache_scope: None,
            difficulty: None,
            weight: 1.0,
            steps: vec![],
            cli_env: std::collections::HashMap::new(),
            setup_cmd: None,
            verify_cmd: None,
            teardown_cmd: None,
            cleanup_memory_records: false,
            requires_memoria: false,
        };
        case.models = Some(vec!["m".into(), "m".into()]);
        let cfg = RunnerConfig::new("astra");
        assert!(resolve_models(&case, &cfg).is_err());
        case.models = Some(vec!["  ".into()]);
        assert!(resolve_models(&case, &cfg).is_err());
        case.models = Some(vec![" m ".into()]);
        assert!(resolve_models(&case, &cfg).is_err());
    }
}
