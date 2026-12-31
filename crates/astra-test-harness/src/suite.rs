//! Suite orchestration with parallel execution, circuit breaker,
//! failure classification, and retry on rate-limit.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tokio::sync::Semaphore;

use crate::case::Case;
use crate::classify::{FailureClass, classify, outcome_is_rate_limited};
use crate::criteria::{
    Criterion, CriterionSeverity, accepts_negative_terminal, evaluate_deterministic_with_session,
    has_exit_code_expectation, requires_durable_run_binding, requires_session_capture,
};
use crate::digest::DigestCollector;
use crate::exec::CaseExecutor;
use crate::judger::{Judger, evaluate_judger};
use crate::model_profiles::{ModelReuseSupport, load_profiles};
use crate::report::{AttemptRecord, CaseRunReport, CaseRunStatus, StepResult, SuiteReport};
use crate::runner::{RunOutcome, RunnerConfig, resolve_models};
use crate::session_capture::{SessionCapture, load_session, load_session_for_owners};
use crate::session_identity::delete_server_session;
use crate::session_identity::is_valid_server_session_id;

/// Return only identities observed from root executions owned by this case.
/// Follow-up outcomes are resumptions of the root session, not new ownership
/// grants. A divergent follow-up identity is retained as a lifecycle error and
/// must never become an implicit deletion target.
fn created_session_ids_for_cleanup(attempts: &[AttemptRecord]) -> Vec<String> {
    let mut ids = BTreeSet::new();
    for id in attempts
        .iter()
        .filter(|attempt| !attempt.outcome.is_pre_execution_failure())
        .filter_map(|attempt| {
            attempt
                .outcome
                .session_id
                .as_deref()
                .filter(|id| is_valid_server_session_id(id))
        })
    {
        ids.insert(id.to_string());
    }
    ids.into_iter().collect()
}

/// Destructive cleanup requires a complete capture for each owned session.
/// Captures are loaded into the per-run archive map before this function is
/// called; missing or conflicting evidence leaves the session in place and
/// makes the harness surface an explicit cleanup failure.
fn cleanup_ready_session_ids(
    owned_ids: &[String],
    captures: &BTreeMap<String, SessionCapture>,
) -> (Vec<String>, Vec<String>) {
    let mut ready = Vec::new();
    let mut errors = Vec::new();
    for id in owned_ids {
        let Some(capture) = captures.get(id) else {
            errors.push(format!(
                "created session {id} was not deleted because its journal capture was unavailable"
            ));
            continue;
        };
        if capture.session_id != *id {
            errors.push(format!(
                "created session {id} was not deleted because the archived capture belongs to {}",
                capture.session_id
            ));
            continue;
        }
        if capture.skipped_lines != 0
            || capture.dropped_lines != 0
            || capture.has_integrity_errors()
        {
            errors.push(format!(
                "created session {id} was not deleted because its journal capture is incomplete"
            ));
            continue;
        }
        ready.push(id.clone());
    }
    (ready, errors)
}

/// Render each user request with its response in execution order.
///
/// `RunOutcome.text` is intentionally an aggregate used by deterministic
/// criteria and report consumers.  It is not a sufficient judging surface for
/// a multi-turn case: a plain concatenation makes the first answer
/// indistinguishable from a follow-up answer, so a judge can attribute a
/// later claim to the wrong user request.  Keep the aggregate untouched and
/// give only the semantic judge an explicitly labelled, paired transcript.
fn render_ordered_judger_transcript(
    root_prompt: &str,
    outcome: &RunOutcome,
    attempts: &[AttemptRecord],
    steps: &[StepResult],
) -> String {
    let mut exchanges = Vec::new();
    if attempts.is_empty() {
        exchanges.push((
            "Initial turn 0".to_string(),
            root_prompt,
            outcome.text.as_str(),
        ));
    } else if attempts.len() == 1 {
        exchanges.push((
            "Initial turn 0".to_string(),
            root_prompt,
            attempts[0].outcome.text.as_str(),
        ));
    } else {
        for attempt in attempts {
            exchanges.push((
                format!("Root attempt {}", attempt.attempt_index),
                root_prompt,
                attempt.outcome.text.as_str(),
            ));
        }
    }
    for step in steps {
        exchanges.push((
            format!("Follow-up step {}", step.step_index),
            step.prompt.as_str(),
            step.outcome.text.as_str(),
        ));
    }
    serde_json::json!({"ordered_exchanges":exchanges.into_iter().map(|(label,user,assistant)|
        serde_json::json!({"label":label,"user_prompt":user,"assistant_response":assistant})
    ).collect::<Vec<_>>()})
    .to_string()
}

/// What to do with session journals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionCaptureMode {
    Never,
    OnDebugLog,
    Always,
}

impl SessionCaptureMode {
    fn should_load(self, case: &Case) -> bool {
        match self {
            Self::Never => false,
            Self::OnDebugLog => case.debug_log,
            Self::Always => true,
        }
    }
}

/// Hook for loading session captures.
pub trait SessionLoader: Send + Sync {
    fn load(&self, session_id: &str) -> Option<SessionCapture>;
}

/// Production loader — reads `~/.astra/sessions/<id>.jsonl`.
pub struct DiskSessionLoader;

impl SessionLoader for DiskSessionLoader {
    fn load(&self, session_id: &str) -> Option<SessionCapture> {
        load_session(session_id)
    }
}

/// Disk loader for runs whose local CLI and server artifacts use distinct,
/// explicitly authorized owner namespaces.
pub struct ScopedDiskSessionLoader {
    owner_scopes: Vec<astra_services::OwnerScope>,
}

impl ScopedDiskSessionLoader {
    pub fn new(owner_scopes: Vec<astra_services::OwnerScope>) -> Self {
        Self { owner_scopes }
    }
}

impl SessionLoader for ScopedDiskSessionLoader {
    fn load(&self, session_id: &str) -> Option<SessionCapture> {
        load_session_for_owners(session_id, &self.owner_scopes)
    }
}

/// Configuration for suite-level behavior.
#[derive(Debug, Clone)]
pub struct SuiteConfig {
    /// Max concurrent case executions.
    pub parallel: usize,
    /// Abort after N consecutive infra failures.
    pub circuit_breaker_threshold: usize,
    /// Retry rate-limited cases once after backoff.
    pub retry_on_429: bool,
    /// Run each (case, model) pair N times for flaky detection.
    pub runs: u32,
}

impl Default for SuiteConfig {
    fn default() -> Self {
        Self {
            parallel: 1,
            circuit_breaker_threshold: 3,
            retry_on_429: false,
            runs: 1,
        }
    }
}

/// Orchestrates the full pipeline.
pub struct SuiteRunner<'a> {
    pub executor: &'a dyn CaseExecutor,
    pub judger: &'a dyn Judger,
    pub session_loader: &'a dyn SessionLoader,
    pub digest_collector: Option<&'a dyn DigestCollector>,
    pub runner_cfg: RunnerConfig,
    pub no_judger: bool,
    pub session_mode: SessionCaptureMode,
    pub suite_cfg: SuiteConfig,
    pub dashboard_tx: Option<tokio::sync::broadcast::Sender<crate::dashboard::DashboardEvent>>,
    pub run_id: String,
    pub cancel_flag: Option<Arc<std::sync::atomic::AtomicBool>>,
}

impl<'a> SuiteRunner<'a> {
    /// Run every (case × model) pair with concurrency control and circuit breaker.
    pub async fn run_all(&self, cases: &[Case]) -> SuiteReport {
        let wall_start = std::time::Instant::now();
        let started_at = chrono::Utc::now().to_rfc3339();
        let run_id = self.run_id.clone();

        // Build the work items: (case, model, run_index) triples.
        let mut work: Vec<(&Case, String, u32)> = Vec::new();
        let mut unavailable: Vec<CaseRunReport> = Vec::new();
        for case in cases {
            let invalid = case.validate_execution_scope().err();
            if let Some(error) = invalid {
                for run_index in 0..self.suite_cfg.runs.max(1) {
                    unavailable.push(self.unavailable_case_report(case, &error, run_index));
                }
                continue;
            }
            match resolve_models(case, &self.runner_cfg) {
                Ok(models) => {
                    for m in models {
                        for i in 0..self.suite_cfg.runs {
                            work.push((case, m.clone(), i));
                        }
                    }
                }
                Err(e) => {
                    eprintln!(
                        "[astra-test] [UNAVAILABLE] case {:?}: model resolution failed: {e}",
                        case.name
                    );
                    for run_index in 0..self.suite_cfg.runs.max(1) {
                        unavailable.push(self.unavailable_case_report(
                            case,
                            &format!("could not resolve a model: {e}"),
                            run_index,
                        ));
                    }
                }
            }
        }

        let unavailable_count = unavailable.len();
        let semaphore = Arc::new(Semaphore::new(self.suite_cfg.parallel));
        let aborted = Arc::new(AtomicBool::new(false));
        let consecutive_infra = Arc::new(AtomicUsize::new(0));
        let total_auth_failures = Arc::new(AtomicUsize::new(0));

        let mut suite = SuiteReport {
            runs: unavailable,
            started_at: Some(started_at.clone()),
            ..Default::default()
        };

        if let Some(ref tx) = self.dashboard_tx {
            use std::collections::BTreeSet;
            let models: Vec<String> = work
                .iter()
                .map(|(_, m, _)| m.clone())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            let _ = tx.send(crate::dashboard::DashboardEvent::SuiteStarted {
                run_id: run_id.clone(),
                total_cases: work.len() + unavailable_count,
                models,
                started_at,
                source: "suite".into(),
                sequence: crate::dashboard::next_dashboard_event_sequence(),
            });
            // Model-resolution failures have no executable work item, but
            // they are still authoritative unavailable rows. Publish them
            // through the same completion stream so live dashboards cannot
            // silently drop them from their counters.
            for report in &suite.runs {
                let _ = tx.send(crate::dashboard::DashboardEvent::CaseCompleted {
                    run_id: run_id.clone(),
                    report: Arc::new(report.clone()),
                    sequence: crate::dashboard::next_dashboard_event_sequence(),
                });
            }
        }

        // Publish the complete admission queue before the first permit is
        // acquired.  A user can now distinguish "waiting for a slot" from
        // "the model call is running" even when suite parallelism is 1.
        if let Some(ref tx) = self.dashboard_tx {
            for (queue_index, (case, model, run_index)) in work.iter().enumerate() {
                let _ = tx.send(crate::dashboard::DashboardEvent::CaseQueued {
                    run_id: run_id.clone(),
                    case_name: case.name.clone(),
                    model: model.clone(),
                    run_index: *run_index,
                    queue_position: queue_index + 1,
                    sequence: crate::dashboard::next_dashboard_event_sequence(),
                });
            }
        }

        if self.suite_cfg.parallel <= 1 {
            // Serial path: simpler, preserves ordering, supports circuit breaker inline.
            let mut stop_at = None;
            for (index, (case, model, run_index)) in work.iter().enumerate() {
                if self
                    .cancel_flag
                    .as_ref()
                    .is_some_and(|f| f.load(Ordering::Relaxed))
                {
                    eprintln!("[astra-test] run cancelled by user");
                    stop_at = Some((index, "cancelled by user"));
                    break;
                }
                if aborted.load(Ordering::Relaxed) {
                    eprintln!("[astra-test] circuit breaker tripped — aborting remaining cases");
                    stop_at = Some((index, "circuit breaker"));
                    break;
                }
                if let Some(ref tx) = self.dashboard_tx {
                    let _ = tx.send(crate::dashboard::DashboardEvent::CaseStarted {
                        run_id: run_id.clone(),
                        case_name: case.name.clone(),
                        model: model.clone(),
                        run_index: *run_index,
                        sequence: crate::dashboard::next_dashboard_event_sequence(),
                    });
                }
                let mut report = self
                    .run_one_with_progress(case, model, &run_id, *run_index)
                    .await;
                report.run_index = *run_index;
                self.update_circuit_breaker(
                    &report,
                    &consecutive_infra,
                    &aborted,
                    &total_auth_failures,
                );
                if let Some(ref tx) = self.dashboard_tx {
                    let _ = tx.send(crate::dashboard::DashboardEvent::CaseCompleted {
                        run_id: run_id.clone(),
                        report: Arc::new(report.clone()),
                        sequence: crate::dashboard::next_dashboard_event_sequence(),
                    });
                }
                suite.runs.push(report);
            }
            if let Some((start, reason)) = stop_at {
                for (case, model, run_index) in work.into_iter().skip(start) {
                    let report = self.cancelled_case_report(case, &model, run_index, reason);
                    if let Some(ref tx) = self.dashboard_tx {
                        let _ = tx.send(crate::dashboard::DashboardEvent::CaseCompleted {
                            run_id: run_id.clone(),
                            report: Arc::new(report.clone()),
                            sequence: crate::dashboard::next_dashboard_event_sequence(),
                        });
                    }
                    suite.runs.push(report);
                }
            }
        } else {
            // Parallel path: use FuturesUnordered with semaphore.
            use futures::stream::{FuturesUnordered, StreamExt};

            let futures: FuturesUnordered<_> = work
                .into_iter()
                .map(|(case, model, run_index)| {
                    let sem = semaphore.clone();
                    let aborted = aborted.clone();
                    let consecutive_infra = consecutive_infra.clone();
                    let total_auth_failures = total_auth_failures.clone();
                    let dashboard_tx = self.dashboard_tx.clone();
                    let run_id = self.run_id.clone();
                    let cancel_flag = self.cancel_flag.clone();
                    async move {
                        if cancel_flag
                            .as_ref()
                            .is_some_and(|f| f.load(Ordering::Relaxed))
                        {
                            let report = self.cancelled_case_report(
                                case,
                                &model,
                                run_index,
                                "cancelled before execution",
                            );
                            if let Some(ref tx) = dashboard_tx {
                                let _ = tx.send(crate::dashboard::DashboardEvent::CaseCompleted {
                                    run_id: run_id.clone(),
                                    report: Arc::new(report.clone()),
                                    sequence: crate::dashboard::next_dashboard_event_sequence(),
                                });
                            }
                            return report;
                        }
                        if aborted.load(Ordering::Relaxed) {
                            let report = self.cancelled_case_report(
                                case,
                                &model,
                                run_index,
                                "circuit breaker before execution",
                            );
                            if let Some(ref tx) = dashboard_tx {
                                let _ = tx.send(crate::dashboard::DashboardEvent::CaseCompleted {
                                    run_id: run_id.clone(),
                                    report: Arc::new(report.clone()),
                                    sequence: crate::dashboard::next_dashboard_event_sequence(),
                                });
                            }
                            return report;
                        }
                        let _permit = match sem.acquire().await {
                            Ok(permit) => permit,
                            Err(_) => {
                                return self.cancelled_case_report(
                                    case,
                                    &model,
                                    run_index,
                                    "execution semaphore closed",
                                );
                            }
                        };
                        // Cancellation can happen while a work item is
                        // queued. Never launch it merely because a permit
                        // became available after cancellation.
                        if cancel_flag
                            .as_ref()
                            .is_some_and(|f| f.load(Ordering::Relaxed))
                        {
                            let report = self.cancelled_case_report(
                                case,
                                &model,
                                run_index,
                                "cancelled while waiting for execution",
                            );
                            if let Some(ref tx) = dashboard_tx {
                                let _ = tx.send(crate::dashboard::DashboardEvent::CaseCompleted {
                                    run_id: run_id.clone(),
                                    report: Arc::new(report.clone()),
                                    sequence: crate::dashboard::next_dashboard_event_sequence(),
                                });
                            }
                            return report;
                        }
                        if aborted.load(Ordering::Relaxed) {
                            let report = self.cancelled_case_report(
                                case,
                                &model,
                                run_index,
                                "circuit breaker while waiting for execution",
                            );
                            if let Some(ref tx) = dashboard_tx {
                                let _ = tx.send(crate::dashboard::DashboardEvent::CaseCompleted {
                                    run_id: run_id.clone(),
                                    report: Arc::new(report.clone()),
                                    sequence: crate::dashboard::next_dashboard_event_sequence(),
                                });
                            }
                            return report;
                        }
                        if let Some(ref tx) = dashboard_tx {
                            let _ = tx.send(crate::dashboard::DashboardEvent::CaseStarted {
                                run_id: run_id.clone(),
                                case_name: case.name.clone(),
                                model: model.clone(),
                                run_index,
                                sequence: crate::dashboard::next_dashboard_event_sequence(),
                            });
                        }
                        let mut report = self
                            .run_one_with_progress(case, &model, &run_id, run_index)
                            .await;
                        report.run_index = run_index;
                        self.update_circuit_breaker(
                            &report,
                            &consecutive_infra,
                            &aborted,
                            &total_auth_failures,
                        );
                        if let Some(ref tx) = dashboard_tx {
                            let _ = tx.send(crate::dashboard::DashboardEvent::CaseCompleted {
                                run_id: run_id.clone(),
                                report: Arc::new(report.clone()),
                                sequence: crate::dashboard::next_dashboard_event_sequence(),
                            });
                        }
                        report
                    }
                })
                .collect();

            let results: Vec<_> = futures.collect().await;
            for r in results {
                suite.runs.push(r);
            }
            // Stabilize ordering: sort by (case_name, model, run_index)
            // so parallel execution doesn't produce non-deterministic diffs.
            suite.runs.sort_by(|a, b| {
                (&a.case_name, &a.model, a.run_index).cmp(&(&b.case_name, &b.model, b.run_index))
            });
        }

        suite.wall_time_ms = wall_start.elapsed().as_millis() as u64;
        suite.ended_at = Some(chrono::Utc::now().to_rfc3339());
        // The dashboard entry point publishes the terminal event after it
        // commits its authoritative snapshot. Emitting it here would let a
        // browser observe completion while REST/reconnect state still points
        // at the previous run.
        suite
    }

    fn update_circuit_breaker(
        &self,
        report: &CaseRunReport,
        consecutive_infra: &AtomicUsize,
        aborted: &AtomicBool,
        total_auth_failures: &AtomicUsize,
    ) {
        if report.is_passed() {
            consecutive_infra.store(0, Ordering::Relaxed);
            return;
        }
        if let Some(ref class) = report.failure_class {
            if matches!(class, FailureClass::InfraAuth) {
                let auth_count = total_auth_failures.fetch_add(1, Ordering::Relaxed) + 1;
                if auth_count == 2 {
                    eprintln!(
                        "[astra-test] WARNING: {auth_count} auth failures — credentials \
                         may have expired mid-run. Remaining cases against this provider \
                         will likely fail. Consider aborting (Ctrl-C) and re-running with \
                         fresh credentials."
                    );
                }
            }
            let is_infra = matches!(
                class,
                FailureClass::InfraAuth
                    | FailureClass::InfraRuntime
                    | FailureClass::InfraQuota
                    | FailureClass::InfraTimeout
                    | FailureClass::InfraModelInactive
                    | FailureClass::InfraProviderError { .. }
                    | FailureClass::InfraRateLimit
            );
            if is_infra {
                let count = consecutive_infra.fetch_add(1, Ordering::Relaxed) + 1;
                if count >= self.suite_cfg.circuit_breaker_threshold {
                    eprintln!(
                        "[astra-test] circuit breaker: {} consecutive infra failures (class: {class})",
                        count
                    );
                    aborted.store(true, Ordering::Relaxed);
                }
            } else {
                consecutive_infra.store(0, Ordering::Relaxed);
            }
        }
    }

    async fn load_session_until_settled(
        &self,
        session_id: &str,
        settled_subsystem: Option<&str>,
    ) -> Option<SessionCapture> {
        let deadline = tokio::time::Instant::now() + self.runner_cfg.session_settle_timeout;
        let mut latest = None;
        loop {
            if let Some(capture) = self.session_loader.load(session_id) {
                let settled = settled_subsystem
                    .is_none_or(|expected| capture.subsystem_settled_for_latest_turn(expected));
                if settled {
                    return Some(capture);
                }
                latest = Some(capture);
            }
            if settled_subsystem.is_none()
                || self.runner_cfg.session_settle_timeout.is_zero()
                || tokio::time::Instant::now() >= deadline
            {
                return latest;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn run_one(&self, case: &Case, model: &str, run_index: u32) -> CaseRunReport {
        if case.cleanup_memory_records
            && (self.runner_cfg.fresh_memory_profile.is_none()
                || self.runner_cfg.fresh_memory_profile != self.runner_cfg.profile)
        {
            return self.unavailable_case_report(
                case,
                "memory writes require a fresh owner; use --fresh-owner on a disposable server",
                run_index,
            );
        }
        let bound = match case.bind_model(model) {
            Ok(bound) => bound,
            Err(error) => {
                let mut report = self.unavailable_case_report(case, &error.to_string(), run_index);
                report.model = model.to_owned();
                report.outcome.model = model.to_owned();
                return report;
            }
        };
        let case = &bound;
        if let Some(report) = self.skip_for_unsupported_cache_scope(case, model) {
            eprintln!(
                "[astra-test] [UNAVAILABLE] {} × {} (unsupported cache scope)",
                case.name, model
            );
            return report;
        }

        // Setup is part of the case lifecycle, not a branch that may skip
        // teardown. Preserve the setup failure, then flow through the same
        // finalization path so shared state is always cleaned up.
        let setup_error = if let Some(ref cmd) = case.setup_cmd {
            match self.run_shell_hook("setup_cmd", case, cmd).await {
                Ok(()) => None,
                Err((_, error)) => {
                    eprintln!("[astra-test] {error}");
                    Some(error)
                }
            }
        } else {
            None
        };
        let setup_failed = setup_error.is_some();
        let invocation_started_at = chrono::Utc::now();
        let mut outcome = if let Some(error) = &setup_error {
            RunOutcome::new(model)
                .with_text("setup_cmd failed")
                .with_stderr(format!("[astra-test] {error}"))
        } else {
            self.executor.execute(case, model).await
        };
        let mut attempts = vec![AttemptRecord {
            attempt_index: 0,
            outcome: outcome.clone(),
        }];
        let mut step_results: Vec<StepResult> = Vec::new();
        let mut step_captures = Vec::new();
        let mut lifecycle_errors = Vec::new();
        if let Some(error) = &setup_error {
            lifecycle_errors.push(format!("setup command failed: {error}"));
        }

        // Multi-turn: execute follow-up steps using the same server-issued
        // session. Identity validity is a lifecycle invariant, not a case
        // criterion: comparing two attacker-controlled strings is insufficient.
        let root_session_is_valid = outcome
            .session_id
            .as_deref()
            .is_some_and(is_valid_server_session_id);
        // A bound session can outlive a failed or timed-out invocation. Admit
        // another turn only from success or an already-proven negative test.
        let mut root_terminal_allows_follow_up =
            outcome.exit_code == 0 || accepts_negative_terminal(&case.criteria, &outcome, None);
        if !root_terminal_allows_follow_up
            && !setup_failed
            && !case.steps.is_empty()
            && root_session_is_valid
            && has_exit_code_expectation(&case.criteria, outcome.exit_code)
            && requires_session_capture(&case.criteria)
            && let (Some(session_id), Some(run_id)) =
                (outcome.session_id.as_deref(), outcome.run_id.as_deref())
            && let Some(capture) = self
                .load_session_until_settled(
                    session_id,
                    crate::criteria::unconditional_settled_subsystem(&case.criteria).as_deref(),
                )
                .await
            && capture.session_id == session_id
            && capture.skipped_lines == 0
            && capture.dropped_lines == 0
            && !capture.has_integrity_errors()
            && capture.has_canonical_run_evidence_since(run_id, invocation_started_at)
        {
            let root_capture =
                capture.scoped_to_invocation(&[run_id.to_string()], invocation_started_at);
            root_terminal_allows_follow_up =
                accepts_negative_terminal(&case.criteria, &outcome, Some(&root_capture));
        }
        if !setup_failed && !case.steps.is_empty() && outcome.session_id.is_none() {
            eprintln!(
                "[astra-test] WARNING: case {} has {} steps but turn 1 returned no session_id — \
                 steps will be skipped. This usually means the first turn failed.",
                case.name,
                case.steps.len()
            );
            lifecycle_errors
                .push("follow-up turns require the root turn's server-issued session_id".into());
        } else if !setup_failed && !case.steps.is_empty() && !root_session_is_valid {
            let invalid_id = outcome.session_id.as_deref().unwrap_or("<missing>");
            lifecycle_errors.push(format!(
                "follow-up turns require a valid server-issued UUID session_id (got {invalid_id:?})"
            ));
        } else if !setup_failed && !case.steps.is_empty() && !root_terminal_allows_follow_up {
            lifecycle_errors.push(
                "follow-up turns require a successful root or an already-proven negative terminal"
                    .into(),
            );
        }
        if !setup_failed
            && !case.steps.is_empty()
            && root_session_is_valid
            && root_terminal_allows_follow_up
            && let Some(session_id) = attempts
                .first()
                .and_then(|root| root.outcome.session_id.as_ref())
        {
            for (idx, step) in case.steps.iter().enumerate() {
                let step_case = Case {
                    name: format!("{}__step{}", case.name, idx),
                    description: None,
                    prompt: step.prompt.clone(),
                    prompt_variants: vec![],
                    models: Some(vec![model.to_string()]),
                    required_models: case.required_models.clone(),
                    criteria: step.criteria.clone(),
                    debug_log: case.debug_log,
                    extra_cli_args: {
                        let mut args = case.extra_cli_args.clone();
                        args.push("--session-id".into());
                        args.push(session_id.clone());
                        args
                    },
                    timeout_seconds: step.timeout_seconds.unwrap_or(case.timeout_seconds),
                    cli_wall_time_seconds: case.cli_wall_time_override_for(
                        step.timeout_seconds.unwrap_or(case.timeout_seconds),
                    ),
                    capability: None,
                    required_cache_scope: None,
                    difficulty: None,
                    weight: 1.0,
                    steps: vec![],
                    cli_env: case.cli_env.clone(),
                    setup_cmd: None,
                    verify_cmd: None,
                    teardown_cmd: None,
                    cleanup_memory_records: false,
                    requires_memoria: false,
                };
                let step_started_at = chrono::Utc::now();
                let step_outcome = self.executor.execute(&step_case, model).await;
                let judge_step = !self.no_judger
                    && !step_outcome.is_pre_execution_failure()
                    && crate::criteria::requires_judger_evidence(&step.criteria);
                let step_session = if step_outcome.session_id == outcome.session_id
                    && (requires_session_capture(&step.criteria)
                        || (judge_step && crate::judger::needs_action_evidence(&step_outcome)))
                    && let Some(run_id) = step_outcome.run_id.as_ref()
                {
                    let subsystem =
                        crate::criteria::unconditional_settled_subsystem(&step.criteria);
                    self.load_session_until_settled(session_id, subsystem.as_deref())
                        .await
                        .filter(|capture| {
                            capture.session_id == *session_id
                                && capture.has_canonical_run_evidence_since(run_id, step_started_at)
                        })
                        .map(|capture| {
                            capture
                                .scoped_to_invocation(std::slice::from_ref(run_id), step_started_at)
                        })
                } else {
                    None
                };
                let mut step_criteria_results = evaluate_deterministic_with_session(
                    &step.criteria,
                    &step_outcome,
                    step_session.as_ref(),
                );
                let step_adoption = crate::criteria::semantic_child_adoption(&step.criteria);
                let step_evidence = judge_step.then(|| {
                    crate::judger::semantic_judger_evidence(
                        &step.prompt,
                        &step_outcome,
                        &[&step_outcome],
                        step_adoption,
                        step_session.as_ref(),
                    )
                });
                if !step_outcome.is_pre_execution_failure() && !self.no_judger {
                    for (criterion_index, criterion) in step.criteria.iter().enumerate() {
                        if matches!(
                            criterion,
                            Criterion::Judger { .. } | Criterion::HardJudger { .. }
                        ) {
                            let evidence = match step_evidence.as_ref() {
                                Some(Ok(Some(evidence))) => Some(evidence),
                                Some(Ok(None)) if step_adoption.is_some() => {
                                    step_criteria_results[criterion_index].passed = false;
                                    step_criteria_results[criterion_index].detail =
                                        "judger not run: child execution or custody contradicted"
                                            .into();
                                    continue;
                                }
                                Some(Err(reason)) => {
                                    step_criteria_results[criterion_index].passed = false;
                                    step_criteria_results[criterion_index].detail =
                                        format!("required judger unavailable: {reason}");
                                    continue;
                                }
                                Some(Ok(None)) | None => None,
                            };
                            if let Some(result) =
                                evaluate_judger(self.judger, criterion, &step_outcome, evidence)
                                    .await
                            {
                                step_criteria_results[criterion_index] = result;
                            }
                        }
                    }
                } else if !step_outcome.is_pre_execution_failure() {
                    for (criterion_index, criterion) in step.criteria.iter().enumerate() {
                        match criterion {
                            Criterion::Judger { .. } => {
                                step_criteria_results[criterion_index].passed = true;
                                step_criteria_results[criterion_index].detail =
                                    "judger skipped (--no-judger)".into();
                            }
                            Criterion::HardJudger { .. } => {
                                step_criteria_results[criterion_index].passed = false;
                                step_criteria_results[criterion_index].detail =
                                    "required judger unavailable (--no-judger)".into();
                            }
                            _ => {}
                        }
                    }
                }
                let mut step_lifecycle_ok = true;
                if step_outcome.is_pre_execution_failure()
                    || (step_outcome.exit_code != 0
                        && !accepts_negative_terminal(
                            &step.criteria,
                            &step_outcome,
                            step_session.as_ref(),
                        ))
                {
                    step_lifecycle_ok = false;
                    lifecycle_errors.push(format!(
                        "step {idx} did not reach a successful terminal outcome (exit_code={})",
                        step_outcome.exit_code
                    ));
                }
                match step_outcome.session_id.as_deref() {
                    Some(actual) if !is_valid_server_session_id(actual) => {
                        step_lifecycle_ok = false;
                        lifecycle_errors.push(format!(
                            "step {idx} returned an invalid server-issued UUID session_id (got {actual:?})"
                        ));
                    }
                    Some(actual) if actual != session_id => {
                        step_lifecycle_ok = false;
                        lifecycle_errors.push(format!(
                            "step {idx} session identity diverged (expected {}, got {:?})",
                            session_id, step_outcome.session_id
                        ));
                    }
                    None => {
                        step_lifecycle_ok = false;
                        lifecycle_errors.push(format!(
                            "step {idx} session identity diverged (expected {}, got None)",
                            session_id
                        ));
                    }
                    _ => {}
                }
                let step_passed = step_lifecycle_ok
                    && step_criteria_results
                        .iter()
                        .filter(|r| r.severity == CriterionSeverity::Hard)
                        .all(|r| r.passed);

                // Keep the already scoped evidence for progress when no complete
                // session is requested. Never reload a journal just for reporting.
                if let Some(capture) = step_session {
                    step_captures.push(capture);
                }
                step_results.push(StepResult {
                    step_index: idx as u32,
                    prompt: step.prompt.clone(),
                    outcome: step_outcome.clone(),
                    duration_ms: step_outcome.duration_ms,
                    criteria: step_criteria_results,
                    passed: step_passed,
                });

                // Merge step outcome into main outcome.
                // Evidence remains on attempts/steps. The aggregate is not a
                // physical execution scope and must not inherit one capture.
                outcome.explain_capture = None;
                outcome.stream_capture = None;
                outcome.completion_tokens += step_outcome.completion_tokens;
                outcome.prompt_tokens += step_outcome.prompt_tokens;
                outcome.cached_input_tokens += step_outcome.cached_input_tokens;
                outcome.cache_creation_tokens += step_outcome.cache_creation_tokens;
                outcome.duration_ms += step_outcome.duration_ms;
                outcome.merge_tool_counts(&step_outcome);
                outcome.tools_used.extend(step_outcome.tools_used);
                outcome.turn_rounds += step_outcome.turn_rounds;
                // Accumulate text across turns so global criteria
                // (text_contains, judger) see ALL steps, not just the
                // last one. Previous behavior silently dropped earlier
                // turns' output, causing text_contains to miss content
                // from turn 0 or intermediate steps.
                if !step_outcome.text.is_empty() {
                    if !outcome.text.is_empty() {
                        outcome.text.push_str("\n\n");
                    }
                    outcome.text.push_str(&step_outcome.text);
                }
                // First non-zero exit_code wins. A step that fails
                // should not be masked by a later step that succeeds.
                if outcome.exit_code == 0 {
                    outcome.exit_code = step_outcome.exit_code;
                }
                if !step_outcome.stderr.is_empty() {
                    outcome.stderr.push('\n');
                    outcome.stderr.push_str(&step_outcome.stderr);
                }
                if !step_lifecycle_ok {
                    // A timeout or broken identity cannot admit a dependent
                    // turn. Retain this outcome, then use the shared cleanup.
                    break;
                }
            }
        }

        // Retry on a typed rate-limit terminal only when the first attempt
        // produced no session, turn, or tool evidence. Once a server-owned
        // session exists, retrying would abandon its durable side effects and
        // health/cleanup obligations; fail closed and retain that attempt.
        if self.suite_cfg.retry_on_429
            && case.steps.is_empty()
            && outcome_is_rate_limited(&outcome)
            && !has_exit_code_expectation(&case.criteria, outcome.exit_code)
        {
            let has_first_attempt_evidence = outcome.session_id.is_some()
                || outcome.run_id.is_some()
                || outcome.observed_tool_calls() > 0
                || outcome.turn_rounds > 0;
            if has_first_attempt_evidence {
                lifecycle_errors.push(
                    "rate-limit retry refused after first attempt produced session or durable evidence"
                        .into(),
                );
            } else {
                eprintln!(
                    "[astra-test] typed rate-limit on case={} model={}, retrying after 5s",
                    case.name, model
                );
                let first_attempt = outcome.clone();
                tokio::time::sleep(Duration::from_secs(5)).await;
                outcome = self.executor.execute(case, model).await;
                attempts.push(AttemptRecord {
                    attempt_index: 1,
                    outcome: outcome.clone(),
                });
                // Preserve total cost/latency across attempts. The first
                // attempt had no server identity, so no durable cleanup is
                // being dropped; its complete terminal receipt remains in
                // `attempts` for audit.
                outcome.prompt_tokens = outcome
                    .prompt_tokens
                    .saturating_add(first_attempt.prompt_tokens);
                outcome.completion_tokens = outcome
                    .completion_tokens
                    .saturating_add(first_attempt.completion_tokens);
                outcome.cached_input_tokens = outcome
                    .cached_input_tokens
                    .saturating_add(first_attempt.cached_input_tokens);
                outcome.cache_creation_tokens = outcome
                    .cache_creation_tokens
                    .saturating_add(first_attempt.cache_creation_tokens);
                outcome.duration_ms = outcome
                    .duration_ms
                    .saturating_add(first_attempt.duration_ms);
                outcome.explain_capture = None;
                // Only the retry has execution identity. Its stream still
                // belongs to this run; aggregate usage is kept separately.
                if !first_attempt.stderr.is_empty() {
                    outcome.stderr = format!(
                        "[attempt 0 stderr]\n{}\n[attempt 1 stderr]\n{}",
                        first_attempt.stderr, outcome.stderr
                    );
                }
            }
        }

        let local_rejection = outcome.is_pre_execution_failure();
        if case.steps.is_empty() && !local_rejection {
            match outcome.session_id.as_deref() {
                Some(session_id) if !is_valid_server_session_id(session_id) => {
                    lifecycle_errors.push(format!(
                        "root turn returned an invalid server-issued UUID session_id (got {session_id:?})"
                    ));
                }
                None => lifecycle_errors
                    .push("root turn did not return the server-issued UUID session_id".into()),
                _ => {}
            }
        }
        for error in &lifecycle_errors {
            if !outcome.stderr.is_empty() {
                outcome.stderr.push('\n');
            }
            outcome.stderr.push_str("[astra-test] lifecycle: ");
            outcome.stderr.push_str(error);
        }

        // A visible answer cannot certify product health while asynchronous
        // work is failing out of band. This invariant belongs to the runner,
        // not individual YAML authors or one particular CLI/dashboard entry.
        let mut criteria = case.criteria.clone();
        if let Some(scope) = case.required_cache_scope {
            criteria.push(Criterion::PromptCacheReuseScope { scope });
        }
        let health_gate_required = self.runner_cfg.require_session_subsystem_health
            || (self.runner_cfg.require_memoria_subsystem_health && case.requires_memoria());
        let health_gate_already_present =
            crate::criteria::has_unconditional_session_subsystem_health(&criteria);
        if health_gate_required && !health_gate_already_present {
            criteria.push(Criterion::SessionSubsystemHealthy {
                settled_subsystem: None,
            });
        }
        // Wait only for a subsystem the case explicitly exercised. Ordinary
        // turns no longer schedule background memory extraction.
        let settled_subsystem = crate::criteria::unconditional_settled_subsystem(&criteria);

        let cleanup_enabled = !local_rejection
            && self.runner_cfg.cleanup_created_sessions
            && case
                .extra_cli_args
                .iter()
                .all(|arg| arg != "--session-id" && !arg.starts_with("--session-id="));
        let owned_session_ids = if cleanup_enabled {
            created_session_ids_for_cleanup(&attempts)
        } else {
            Vec::new()
        };
        // Every root attempt owns an independent server session. Load each
        // journal before deletion so retries are archived independently and a
        // missing/corrupt capture leaves that exact session in place.
        let mut cleanup_captures = BTreeMap::new();
        if cleanup_enabled {
            for session_id in &owned_session_ids {
                if let Some(capture) = self
                    .load_session_until_settled(session_id, settled_subsystem.as_deref())
                    .await
                {
                    cleanup_captures.insert(session_id.clone(), capture);
                }
            }
        }

        // Load session whenever a criterion needs durable evidence. Keeping
        // this decision beside the effective criteria prevents entry points
        // from accidentally running the health gate without its evidence.
        let mut session = if cleanup_enabled {
            outcome
                .session_id
                .as_deref()
                .and_then(|session_id| cleanup_captures.get(session_id).cloned())
        } else {
            None
        };
        if !local_rejection
            && session.is_none()
            && (self.session_mode.should_load(case)
                || case.cleanup_memory_records
                || requires_session_capture(&criteria)
                || (outcome.observed_tool_calls() > 0
                    && crate::criteria::requires_judger_evidence(&criteria)))
        {
            session = if let Some(session_id) = outcome.session_id.as_deref() {
                self.load_session_until_settled(session_id, settled_subsystem.as_deref())
                    .await
            } else {
                None
            };
        }
        // Every executed invocation must identify itself. Never use
        // filter_map here: a missing root/step identity must not disappear
        // merely because another step returned a valid run_id.
        let mut invocation_run_ids = Vec::with_capacity(step_results.len() + 1);
        let mut missing_invocation_id = None;
        match outcome.run_id.as_deref() {
            Some(run_id) if !run_id.trim().is_empty() => {
                invocation_run_ids.push(run_id.to_string())
            }
            _ => missing_invocation_id = Some("root terminal outcome has no run_id".to_string()),
        }
        for (idx, step) in step_results.iter().enumerate() {
            if step.outcome.is_pre_execution_failure() {
                continue;
            }
            match step.outcome.run_id.as_deref() {
                Some(run_id) if !run_id.trim().is_empty() => {
                    invocation_run_ids.push(run_id.to_string())
                }
                _ => {
                    missing_invocation_id =
                        Some(format!("step {idx} terminal outcome has no run_id"));
                }
            }
        }
        invocation_run_ids.sort_unstable();
        let binding_error = if local_rejection
            || !(case.cleanup_memory_records || requires_durable_run_binding(&criteria))
        {
            None
        } else if let Some(error) = missing_invocation_id {
            Some(format!(
                "hard durable evidence requires every invocation identity: {error}"
            ))
        } else if case.cleanup_memory_records
            && invocation_run_ids.windows(2).any(|pair| pair[0] == pair[1])
        {
            Some("memory cleanup requires distinct terminal run_ids".to_owned())
        } else if let Some(capture) = &session {
            invocation_run_ids.iter()
                .find(|run_id| !capture.has_canonical_run_evidence_since(run_id, invocation_started_at))
                .map(|run_id| format!("captured session has no canonical turn for terminal run_id {run_id:?} created during this invocation"))
        } else {
            Some("hard durable evidence unavailable: no session capture".to_string())
        };
        if let Some(error) = &binding_error {
            if !outcome.stderr.is_empty() {
                outcome.stderr.push('\n');
            }
            outcome.stderr.push_str("[astra-test] lifecycle: ");
            outcome.stderr.push_str(error);
            lifecycle_errors.push(error.clone());
        }

        // Durable criteria must never inspect the whole resumable journal.
        // Bind the evidence surface to every current run id and timestamp;
        // stale turns remain available only through diagnostics outside the
        // certification path.
        if let Some(capture) = session.take() {
            session =
                Some(capture.scoped_to_invocation(&invocation_run_ids, invocation_started_at));
        }
        // Judge the root invocation, not the merged first-nonzero code. A
        // root expectation cannot authorize a failed step, or vice versa.
        let root = &attempts.last().expect("root attempt recorded").outcome;
        if root.exit_code != 0 {
            let root_session = session.as_ref().map(|capture| {
                capture.clone().scoped_to_invocation(
                    &root.run_id.iter().cloned().collect::<Vec<_>>(),
                    invocation_started_at,
                )
            });
            if !accepts_negative_terminal(&case.criteria, root, root_session.as_ref()) {
                let error = format!(
                    "root turn did not reach a successful terminal outcome or an explicitly expected negative terminal (exit_code={})",
                    root.exit_code
                );
                outcome
                    .stderr
                    .push_str(&format!("\n[astra-test] lifecycle: {error}"));
                lifecycle_errors.push(error);
            }
        }
        let mut judger_outcome = outcome.clone();
        // Keep the report/deterministic surface as the aggregate text, but
        // make multi-turn semantic judging position-aware.  Without this,
        // the initial response and later follow-ups become one unlabeled
        // paragraph and a judge may score the wrong turn.
        judger_outcome.text =
            render_ordered_judger_transcript(&case.prompt, &outcome, &attempts, &step_results);

        let primary_executions = attempts
            .iter()
            .map(|attempt| &attempt.outcome)
            .chain(step_results.iter().map(|step| &step.outcome))
            .collect::<Vec<_>>();
        let mut det = crate::criteria::evaluate_with_primary_executions(
            &criteria,
            &outcome,
            session.as_ref(),
            &primary_executions,
        );

        let adoption = crate::criteria::semantic_child_adoption(&criteria);
        let semantic_evidence = crate::criteria::requires_judger_evidence(&criteria).then(|| {
            crate::judger::semantic_judger_evidence(
                &case.prompt,
                &judger_outcome,
                &primary_executions,
                adoption,
                session.as_ref(),
            )
        });

        let local_failure = attempts
            .iter()
            .map(|attempt| &attempt.outcome)
            .chain(step_results.iter().map(|step| &step.outcome))
            .find(|invocation| invocation.is_pre_execution_failure());

        // Always run the judger (unless --no-judger) — the quality
        // score is useful for diagnostics even when Hard criteria fail.
        if local_failure.is_some() {
            for (i, criterion) in criteria.iter().enumerate() {
                if matches!(
                    criterion,
                    Criterion::Judger { .. } | Criterion::HardJudger { .. }
                ) {
                    det[i].passed = false;
                    det[i].detail =
                        "judger not run: local execution prerequisites unavailable".into();
                }
            }
        } else if !self.no_judger {
            for (i, c) in criteria.iter().enumerate() {
                if !matches!(c, Criterion::Judger { .. } | Criterion::HardJudger { .. }) {
                    continue;
                }
                let evidence = if matches!(c, Criterion::HardJudger { .. }) {
                    match semantic_evidence.as_ref() {
                        Some(Ok(Some(evidence))) => Some(evidence),
                        Some(Ok(None)) if adoption.is_some() => {
                            det[i].passed = false;
                            det[i].detail =
                                "judger not run: child execution or custody contradicted".into();
                            continue;
                        }
                        Some(Err(reason)) => {
                            det[i].passed = false;
                            det[i].detail = format!("required judger unavailable: {reason}");
                            continue;
                        }
                        Some(Ok(None)) | None => None,
                    }
                } else {
                    match semantic_evidence.as_ref() {
                        Some(Ok(evidence)) => evidence.as_ref(),
                        Some(Err(reason)) => {
                            det[i].passed = false;
                            det[i].detail = format!("judger unavailable: {reason}");
                            continue;
                        }
                        None => None,
                    }
                };
                if let Some(res) = evaluate_judger(self.judger, c, &judger_outcome, evidence).await
                {
                    det[i] = res;
                }
            }
        } else {
            for (i, c) in criteria.iter().enumerate() {
                match c {
                    Criterion::Judger { .. } => {
                        det[i].passed = true;
                        det[i].detail = "judger skipped (--no-judger)".into();
                    }
                    Criterion::HardJudger { .. } => {
                        det[i].passed = false;
                        det[i].detail = "required judger unavailable (--no-judger)".into();
                    }
                    _ => {}
                }
            }
        }

        let steps_passed = step_results.iter().all(|s| s.passed);
        // A case passes if all Hard criteria pass. Soft and Quality
        // failures are warnings, not hard fails — they still contribute
        // to the overall quality score but don't mark the case as FAIL.
        let hard_passed = det
            .iter()
            .filter(|c| c.severity == crate::criteria::CriterionSeverity::Hard)
            .all(|c| c.passed);
        let all_passed = det
            .iter()
            .chain(step_results.iter().flat_map(|step| &step.criteria))
            .all(|c| c.passed);
        let criteria_passed =
            local_failure.is_none() && lifecycle_errors.is_empty() && hard_passed && steps_passed;

        // Classify failure.
        let mut classification_criteria = det.clone();
        for step in &step_results {
            classification_criteria.extend(step.criteria.iter().cloned().map(|mut result| {
                result.detail = format!("step {}: {}", step.step_index, result.detail);
                result
            }));
        }
        let mut product_failure_class = if setup_failed {
            Some(crate::classify::FailureClass::PlatformSetupFailed)
        } else if !criteria_passed {
            // The aggregate keeps the root's terminal fields even when a
            // follow-up fails. Use the failing execution for attribution.
            let failed_step = step_results
                .iter()
                .find(|step| !step.passed && step.outcome.exit_code != 0);
            let terminal = local_failure
                .or_else(|| failed_step.map(|step| &step.outcome))
                .unwrap_or(if attempts.len() > 1 { root } else { &outcome });
            Some(classify(terminal, &classification_criteria))
        } else {
            None
        };

        // Workspace checks observe the case's effects, even when another
        // criterion failed. Preserve the primary failure and always clean up.
        let verification_error = if !setup_failed
            && let Some(cmd) = &case.verify_cmd
            && let Err((code, detail)) = self.run_shell_hook("verify_cmd", case, cmd).await
        {
            product_failure_class.get_or_insert(match code {
                Some(1) => FailureClass::BehaviorContractViolation,
                _ => FailureClass::InfraVerificationUnavailable,
            });
            Some(detail)
        } else {
            None
        };
        let product_passed = product_failure_class.is_none();

        let reproducer = {
            let r = self.executor.reproducer(case, model);
            if r.is_empty() { None } else { Some(r) }
        };

        // Digest on FAIL.
        let (digest, digest_error) = if !local_rejection
            && !product_passed
            && let Some(collector) = self.digest_collector
            && let Some(sid) = outcome.session_id.as_deref()
        {
            match collector.collect(sid).await {
                Ok(a) => (Some(a), None),
                Err(e) => (None, Some(e)),
            }
        } else {
            (None, None)
        };

        // Run teardown AFTER criteria evaluation so the judger can
        // still verify artifacts (files, DB state) created during the
        // case. Previously teardown ran before the judger, destroying
        // evidence that the judger tried to independently verify.
        let teardown_error = if let Some(ref cmd) = case.teardown_cmd {
            self.run_shell_hook("teardown_cmd", case, cmd)
                .await
                .err()
                .map(|(_, detail)| detail)
        } else {
            None
        };
        let mut cleanup_errors: Vec<String> = teardown_error.into_iter().collect();
        let stream_archive_ready = match self.runner_cfg.artifacts_dir.as_deref() {
            Some(dir) => match crate::artifacts::persist_stream_capture(
                dir,
                &case.name,
                model,
                run_index,
                &attempts,
                &step_results,
            ) {
                Ok(()) => true,
                Err(error) => {
                    cleanup_errors.push(format!(
                        "stream evidence persistence failed; owned sessions retained: {error}"
                    ));
                    false
                }
            },
            None => true,
        };
        let memory_errors = if case.cleanup_memory_records
            && let Some(error) = binding_error
        {
            vec![format!("memory cleanup refused; session retained: {error}")]
        } else {
            self.cleanup_session_owned_memories(case, session.as_ref())
                .await
        };
        let memory_cleanup_complete = memory_errors.is_empty();
        cleanup_errors.extend(memory_errors);
        // Retain the evidence for manual reconciliation on an uncertain write.
        if cleanup_enabled && memory_cleanup_complete {
            // Archive/capture evaluation has completed and `CaseRunReport`
            // owns the parsed evidence before any exact root session is
            // deleted. Follow-up identities are validated above but are never
            // treated as independent ownership grants.
            let (ready_ids, capture_errors) =
                cleanup_ready_session_ids(&owned_session_ids, &cleanup_captures);
            cleanup_errors.extend(capture_errors);
            for session_id in ready_ids.into_iter().filter(|_| stream_archive_ready) {
                if let Err(error) = delete_server_session(
                    &self.runner_cfg.astra_bin,
                    self.runner_cfg.profile.as_deref(),
                    &session_id,
                )
                .await
                {
                    cleanup_errors.push(format!(
                        "[astra-test] created session cleanup failed for {session_id}: {error}"
                    ));
                }
            }
        }
        for error in verification_error.iter().chain(&cleanup_errors) {
            if !outcome.stderr.is_empty() {
                outcome.stderr.push('\n');
            }
            outcome.stderr.push_str("[astra-test] ");
            outcome.stderr.push_str(error);
        }

        // A run whose cleanup did not complete cannot certify its result: it
        // may contaminate every later case. Keep the product criteria intact
        // in the report, but make the harness failure explicit rather than
        // presenting a green result with an easily missed warning.
        let passed = product_passed && cleanup_errors.is_empty();
        let failure_class = product_failure_class
            .or_else(|| (!cleanup_errors.is_empty()).then_some(FailureClass::HarnessCleanupFailed));

        // Progress: emit per-case result to stderr so long runs show
        // streaming progress even when stdout is buffered.
        let marker = if passed { "PASS" } else { "FAIL" };
        eprintln!(
            "[astra-test] [{marker}] {case} × {model} ({dur}ms)",
            case = case.name,
            model = model,
            dur = outcome.duration_ms,
        );

        let retry_attempted = attempts.len() > 1;
        let execution = if cleanup_enabled && !owned_session_ids.is_empty() {
            Some(crate::pipeline_analysis::analyze_execution_traces(
                cleanup_captures.values(),
                owned_session_ids.len(),
            ))
        } else {
            session
                .as_ref()
                .map(crate::pipeline_analysis::analyze_execution_trace)
        };
        CaseRunReport {
            case_name: case.name.clone(),
            model: model.to_string(),
            status: if passed {
                CaseRunStatus::Passed
            } else {
                CaseRunStatus::Failed
            },
            run_index,
            capability: case.capability.clone(),
            weight: case.weight,
            difficulty: case.difficulty,
            outcome,
            criteria: det,
            steps: step_results,
            attempts,
            execution,
            session_captures: if session.is_none() && cleanup_captures.is_empty() {
                step_captures
            } else {
                cleanup_captures.into_values().collect()
            },
            session,
            reproducer,
            digest,
            digest_error,
            failure_class,
            cleanup_errors,
            has_warnings: passed && (!all_passed || retry_attempted),
        }
    }

    /// Execute one case while preserving a user-visible liveness boundary.
    /// The heartbeat is deliberately weaker than product progress: it only
    /// proves that the harness task is still awaiting the case.  Tool/turn
    /// counts and terminal criteria remain sourced from the final outcome.
    async fn run_one_with_progress(
        &self,
        case: &Case,
        model: &str,
        run_id: &str,
        run_index: u32,
    ) -> CaseRunReport {
        let started = Instant::now();
        let mut execution = Box::pin(self.run_one(case, model, run_index));
        let mut heartbeat = tokio::time::interval(Duration::from_secs(5));
        // Consume interval's immediate first tick so the first heartbeat is
        // a real five-second observation rather than a duplicate start event.
        heartbeat.tick().await;

        loop {
            tokio::select! {
                report = &mut execution => {
                    if let Some(ref tx) = self.dashboard_tx {
                        let _ = tx.send(crate::dashboard::DashboardEvent::CaseProgress {
                            run_id: run_id.to_string(), case_name: case.name.clone(),
                            model: model.to_string(), run_index, phase: "settled".into(),
                            elapsed_ms: started.elapsed().as_millis() as u64,
                            sequence: crate::dashboard::next_dashboard_event_sequence(),
                        });
                    }
                    return report;
                },
                _ = heartbeat.tick() => {
                    let elapsed_ms = started.elapsed().as_millis() as u64;
                    eprintln!(
                        "[astra-test] [RUNNING] {} × {} elapsed={}ms",
                        case.name, model, elapsed_ms
                    );
                    if let Some(ref tx) = self.dashboard_tx {
                        let _ = tx.send(crate::dashboard::DashboardEvent::CaseProgress {
                            run_id: run_id.to_string(),
                            case_name: case.name.clone(),
                            model: model.to_string(),
                            run_index,
                            phase: "executing".into(),
                            elapsed_ms,
                            sequence: crate::dashboard::next_dashboard_event_sequence(),
                        });
                    }
                }
            }
        }
    }

    /// Remove records that a case created, using only structured session
    /// evidence and the normal user-authorized CLI path. Never use a topic
    /// purge here: a topic can overlap concurrent cases or user data.
    async fn cleanup_session_owned_memories(
        &self,
        case: &Case,
        session: Option<&SessionCapture>,
    ) -> Vec<String> {
        if !case.cleanup_memory_records {
            return Vec::new();
        }
        let Some(session) = session else {
            return vec![format!(
                "memory cleanup unavailable for case={}: no session capture",
                case.name
            )];
        };
        let ids = match session.memory_cleanup_candidates() {
            Ok(ids) => ids,
            Err(error) => {
                return vec![format!(
                    "memory cleanup unavailable for case={}: {error}",
                    case.name
                )];
            }
        };
        let mut errors = Vec::new();
        for memory_id in ids {
            let mut command = tokio::process::Command::new(&self.runner_cfg.astra_bin);
            if let Some(profile) = &self.runner_cfg.profile {
                command.arg("--profile").arg(profile);
            }
            if let Some(working_dir) = &self.runner_cfg.working_dir {
                command.current_dir(working_dir);
            }
            command
                .arg("memory")
                .arg("forget")
                .arg(&memory_id)
                .arg("--if-session-id")
                .arg(&session.session_id)
                .arg("--reason")
                .arg(format!("Astra harness cleanup for case {}", case.name))
                .kill_on_drop(true);
            match tokio::time::timeout(Duration::from_secs(30), command.output()).await {
                Ok(Ok(output)) if output.status.success() => {}
                Ok(Ok(output)) => {
                    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
                    errors.push(format!(
                        "memory cleanup failed for case={} memory_id={} status={}: {}",
                        case.name,
                        memory_id,
                        output.status,
                        if stderr.is_empty() {
                            "no stderr"
                        } else {
                            &stderr
                        }
                    ));
                }
                Ok(Err(error)) => errors.push(format!(
                    "memory cleanup error for case={} memory_id={}: {error}",
                    case.name, memory_id
                )),
                Err(_) => errors.push(format!(
                    "memory cleanup timed out after 30s for case={} memory_id={}",
                    case.name, memory_id
                )),
            }
        }
        errors
    }

    /// Execute a case setup/teardown hook without losing the command's first
    /// failure or its diagnostic output. Hooks are part of test validity, not
    /// best-effort convenience: `sh -e` prevents a later successful command
    /// from masking an earlier failed cleanup/setup operation.
    async fn run_shell_hook(
        &self,
        hook: &str,
        case: &Case,
        script: &str,
    ) -> Result<(), (Option<i32>, String)> {
        let mut command = tokio::process::Command::new("sh");
        if let Some(working_dir) = &self.runner_cfg.working_dir {
            command.current_dir(working_dir);
        }
        command.arg("-e").arg("-c").arg(script).kill_on_drop(true);
        match tokio::time::timeout(Duration::from_secs(30), command.output()).await {
            Ok(Ok(output)) if output.status.success() => Ok(()),
            Ok(Ok(output)) => {
                let stderr = String::from_utf8_lossy(&output.stderr);
                let stdout = String::from_utf8_lossy(&output.stdout);
                let detail = hook_output_detail(&stderr, &stdout);
                Err((
                    output.status.code(),
                    format!(
                        "{hook} failed for case={} with status={}: {detail}",
                        case.name, output.status
                    ),
                ))
            }
            Ok(Err(error)) => Err((
                None,
                format!("{hook} error for case={}: {error}", case.name),
            )),
            Err(_) => Err((
                None,
                format!("{hook} timed out after 30s for case={}", case.name),
            )),
        }
    }

    fn unavailable_case_report(&self, case: &Case, detail: &str, run_index: u32) -> CaseRunReport {
        let reason = format!("unavailable: {detail}");
        let criteria = case
            .criteria
            .iter()
            .cloned()
            .map(|criterion| crate::criteria::CriterionResult {
                severity: crate::criteria::criterion_severity(&criterion),
                criterion,
                passed: false,
                detail: reason.clone(),
                full_detail: None,
                score: None,
            })
            .collect();
        CaseRunReport {
            case_name: case.name.clone(),
            model: "<unresolved>".into(),
            status: CaseRunStatus::Unavailable,
            run_index,
            capability: case.capability.clone(),
            weight: case.weight,
            difficulty: case.difficulty,
            outcome: RunOutcome::new("<unresolved>")
                .with_text(reason.clone())
                .with_stderr(reason),
            criteria,
            steps: Vec::new(),
            attempts: Vec::new(),
            session: None,
            session_captures: Vec::new(),
            execution: None,
            reproducer: None,
            digest: None,
            digest_error: None,
            failure_class: Some(crate::classify::FailureClass::InfraVerificationUnavailable),
            cleanup_errors: Vec::new(),
            has_warnings: false,
        }
    }

    fn cancelled_case_report(
        &self,
        case: &Case,
        model: &str,
        run_index: u32,
        reason: &str,
    ) -> CaseRunReport {
        let detail = format!("cancelled before execution: {reason}");
        let criteria = case
            .criteria
            .iter()
            .cloned()
            .map(|criterion| crate::criteria::CriterionResult {
                severity: crate::criteria::criterion_severity(&criterion),
                criterion,
                passed: false,
                detail: detail.clone(),
                full_detail: None,
                score: None,
            })
            .collect();
        CaseRunReport {
            case_name: case.name.clone(),
            model: model.to_string(),
            status: CaseRunStatus::Cancelled,
            run_index,
            capability: case.capability.clone(),
            weight: case.weight,
            difficulty: case.difficulty,
            outcome: RunOutcome::new(model)
                .with_text(detail.clone())
                .with_stderr(detail),
            criteria,
            steps: Vec::new(),
            attempts: Vec::new(),
            session: None,
            session_captures: Vec::new(),
            execution: None,
            reproducer: None,
            digest: None,
            digest_error: None,
            failure_class: Some(FailureClass::InfraVerificationUnavailable),
            cleanup_errors: Vec::new(),
            has_warnings: false,
        }
    }

    fn skip_for_unsupported_cache_scope(&self, case: &Case, model: &str) -> Option<CaseRunReport> {
        let required = case.required_cache_scope?;
        let profiles = load_profiles(self.runner_cfg.working_dir.as_deref());
        let reuse_support = profiles
            .get(model)
            .map(|profile| profile.reuse_support)
            .unwrap_or(ModelReuseSupport::Unknown);
        // Unknown metadata is not an exclusion: run the case and let its
        // criteria provide actual evidence. Only an explicit profile claim
        // that cannot satisfy the requested scope is unavailable.
        if !reuse_support.explicitly_unsupported(required) {
            return None;
        }

        let detail = format!(
            "unavailable: model metadata reports prompt-cache reuse_scope={reuse_support:?}, \
             but case requires {required:?}"
        );
        let criteria = case
            .criteria
            .iter()
            .cloned()
            .map(|criterion| crate::criteria::CriterionResult {
                severity: crate::criteria::criterion_severity(&criterion),
                criterion,
                passed: false,
                detail: detail.clone(),
                full_detail: None,
                score: None,
            })
            .collect();
        Some(CaseRunReport {
            case_name: case.name.clone(),
            model: model.to_string(),
            status: CaseRunStatus::Unavailable,
            run_index: 0,
            capability: case.capability.clone(),
            weight: case.weight,
            difficulty: case.difficulty,
            outcome: RunOutcome::new(model)
                .with_text(detail.clone())
                .with_stderr(detail.clone()),
            criteria,
            steps: Vec::new(),
            attempts: Vec::new(),
            session: None,
            session_captures: Vec::new(),
            execution: None,
            reproducer: None,
            digest: None,
            digest_error: None,
            failure_class: Some(crate::classify::FailureClass::InfraVerificationUnavailable),
            cleanup_errors: Vec::new(),
            has_warnings: false,
        })
    }
}

fn hook_output_detail(stderr: &str, stdout: &str) -> String {
    let text = if stderr.trim().is_empty() {
        stdout
    } else {
        stderr
    }
    .trim();
    if text.is_empty() {
        return "no command output".into();
    }
    const MAX_CHARS: usize = 4_000;
    let mut clipped: String = text.chars().take(MAX_CHARS).collect();
    if text.chars().count() > MAX_CHARS {
        clipped.push_str("… [truncated]");
    }
    clipped
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::case::PromptCacheReuseScope;
    use crate::criteria::Criterion;
    use crate::exec::test_support::FakeExecutor;
    use crate::judger::{JudgerAssessment, JudgerResult};
    use crate::runner::RunOutcome;
    use crate::session_capture::SessionCapture;
    use async_trait::async_trait;
    use std::path::PathBuf;

    fn case_with(name: &str, criteria: Vec<Criterion>) -> Case {
        Case {
            name: name.into(),
            description: None,
            prompt: format!("prompt-for-{name}"),
            prompt_variants: vec![],
            models: None,
            required_models: vec![],
            criteria,
            debug_log: false,
            extra_cli_args: vec![],
            timeout_seconds: 60,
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
        }
    }

    struct NoExternalWork;
    impl SessionLoader for NoExternalWork {
        fn load(&self, _: &str) -> Option<SessionCapture> {
            panic!("local rejection must not load a journal");
        }
    }
    #[async_trait]
    impl Judger for NoExternalWork {
        async fn judge(
            &self,
            _: &Criterion,
            _: &RunOutcome,
            _: Option<&crate::judger::SemanticJudgerEvidence>,
        ) -> Result<JudgerResult, astra_core::ClassifiedError> {
            panic!("local rejection must not invoke a provider");
        }
    }

    #[tokio::test]
    async fn local_rejection_never_loads_selected_session_or_calls_judger() {
        let case = case_with(
            "local-host",
            vec![
                Criterion::SessionSubsystemHealthy {
                    settled_subsystem: None,
                },
                Criterion::Judger {
                    question: "Was the task completed?".into(),
                    threshold: 0.7,
                    model: None,
                },
            ],
        );
        let executor = FakeExecutor::new();
        executor.seed(
            &case.name,
            "m",
            RunOutcome {
                model: "m".into(),
                exit_code: 1,
                session_id: Some("550e8400-e29b-41d4-a716-446655440000".into()),
                final_state: Some("failed".into()),
                error_kind: Some("tool_unavailable".into()),
                error_code: Some("workspace_host_unsupported".into()),
                server_admission_not_dispatched: true,
                ..Default::default()
            },
        );
        let external = NoExternalWork;
        let mut runner = semantic_runner(&executor, &external, &external);
        runner.runner_cfg.cleanup_created_sessions = true;
        let report = runner.run_one(&case, "m", 0).await;
        assert!(!report.is_passed());
        assert_eq!(report.failure_class, Some(FailureClass::ToolUnavailable));
        assert!(!report.outcome.stderr.contains("no run_id"));
        assert_eq!(executor.calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn follow_up_local_rejection_skips_judging_and_preserves_admitted_root() {
        let judger = Criterion::Judger {
            question: "Was the task completed?".into(),
            threshold: 0.7,
            model: None,
        };
        let mut case = case_with("follow-up-host", vec![judger.clone()]);
        case.steps = vec![
            crate::case::CaseStep {
                prompt: "write a file".into(),
                criteria: vec![judger],
                timeout_seconds: None,
            },
            crate::case::CaseStep {
                prompt: "must not continue".into(),
                criteria: vec![],
                timeout_seconds: None,
            },
        ];
        let executor = FakeExecutor::new();
        let root = outcome_ok("m", "root answer", &[]);
        let rejected = RunOutcome {
            model: "m".into(),
            exit_code: 1,
            session_id: root.session_id.clone(),
            final_state: Some("failed".into()),
            error_kind: Some("tool_unavailable".into()),
            error_code: Some("workspace_host_unsupported".into()),
            server_admission_not_dispatched: true,
            ..Default::default()
        };
        executor.seed(&case.name, "m", root.clone());
        executor.seed(&format!("{}__step0", case.name), "m", rejected);
        let runner = semantic_runner(&executor, &NoExternalWork, &NoopSessionLoader);
        let report = runner.run_one(&case, "m", 0).await;
        assert!(!report.is_passed());
        assert_eq!(report.failure_class, Some(FailureClass::ToolUnavailable));
        assert_eq!(report.outcome.run_id, root.run_id);
        assert_eq!(report.outcome.text, root.text);
        assert_eq!(report.steps.len(), 1);
        assert!(report.steps[0].outcome.run_id.is_none());
        assert_eq!(executor.calls.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn matrix_binding_reaches_execution_steps_grading_and_reproducer() {
        struct Echo;
        #[async_trait]
        impl CaseExecutor for Echo {
            async fn execute(&self, case: &Case, model: &str) -> RunOutcome {
                assert!(!case.prompt.contains("{{model}}"));
                outcome_ok(model, &case.prompt, &[])
            }
            fn reproducer(&self, case: &Case, _: &str) -> String {
                case.prompt.clone()
            }
        }
        let mut case = case_with(
            "binding",
            vec![Criterion::TextContains {
                needle: "root {{model}}".into(),
            }],
        );
        case.prompt = "root {{model}}".into();
        case.steps = vec![crate::case::CaseStep {
            prompt: "follow-up {{model}}".into(),
            criteria: vec![Criterion::TextContains {
                needle: "follow-up {{model}}".into(),
            }],
            timeout_seconds: None,
        }];
        let exec = Echo;
        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        for parallel in [1, 2] {
            let runner = SuiteRunner {
                executor: &exec,
                judger: &judger,
                session_loader: &loader,
                digest_collector: None,
                runner_cfg: RunnerConfig::new(PathBuf::from("astra"))
                    .with_fallback_models(vec!["model-a".into(), "model-b".into()]),
                no_judger: true,
                session_mode: SessionCaptureMode::Never,
                suite_cfg: SuiteConfig {
                    parallel,
                    runs: 2,
                    ..SuiteConfig::default()
                },
                dashboard_tx: None,
                run_id: String::new(),
                cancel_flag: None,
            };
            let report = runner.run_all(std::slice::from_ref(&case)).await;
            assert_eq!(report.runs.len(), 4);
            for run in report.runs {
                assert_eq!(run.status, CaseRunStatus::Passed, "{run:?}");
                assert_eq!(run.reproducer.unwrap(), format!("root {}", run.model));
                assert_eq!(run.steps[0].prompt, format!("follow-up {}", run.model));
            }
            let mut invalid = case.clone();
            invalid.prompt = "{{unknown}}".into();
            invalid.setup_cmd = Some("exit 99".into());
            let report = runner.run_all(&[invalid]).await;
            assert!(
                report
                    .runs
                    .iter()
                    .all(|run| run.status == CaseRunStatus::Unavailable)
            );
        }
        assert_eq!(case.prompt, "root {{model}}");
    }

    #[tokio::test]
    async fn public_runner_progress_is_incremental_before_suite_publication() {
        let exec = FakeExecutor::new();
        let reuse = Case::from_path(
            &PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("cases/multi_turn_read_reuse.yaml"),
        )
        .unwrap();
        exec.seed(&reuse.name, "m", outcome_ok("m", "initial", &["read_file"]));
        exec.seed(
            "multi_turn_read_reuse__step0",
            "m",
            outcome_ok("m", "reads-done", &["read_file"]),
        );
        exec.seed("failing", "m", outcome_ok("m", "answer", &[]));
        let judger = FixedJudger { score: 0.0 };
        let mut step = outcome_ok("m", "answer", &["read_file"]);
        step.run_id = Some("step-only".into());
        let mut judged = step.clone();
        judged.run_id = Some("judged".into());
        let mut stream = crate::runner::StreamCapture::default();
        stream.session_id = judged.session_id.clone();
        stream.root_run_id = judged.run_id.clone();
        stream.identity_verified = true;
        stream.owner = Some(bound_semantic_capture().owner);
        judged.stream_capture = Some(stream);
        exec.seed("multi_turn_read_reuse__step1", "m", judged);
        let loader = FixedSessionLoader {
            capture: SessionCapture {
                session_id: step.session_id.clone().unwrap(),
                events: vec![
                    crate::session_capture::JournalEvent {
                        event_type: "turn".into(),
                        raw: serde_json::json!({
                            "ts":"2099-01-01T00:00:00Z", "metadata":{"run_id":"step-only"},
                            "tool_calls":[{"name":"read_file","tool_call_id":"r","ok":true,
                                "disposition":"executed","args_full":{"path":"private-sentinel"}}]
                        }),
                    },
                    crate::session_capture::JournalEvent {
                        event_type: "turn".into(),
                        raw: serde_json::json!({"ts":"2099-01-01T00:00:00Z","metadata":{"run_id":"judged"},"turn":3}),
                    },
                    crate::session_capture::JournalEvent {
                        event_type: "llm_round".into(),
                        raw: serde_json::json!({
                            "ts":"2099-01-01T00:00:00Z","metadata":{"run_id":"judged"},"turn":3,"round":1,
                            "tool_calls":[{"name":"read_file","tool_call_id":"again","ok":true,
                                "disposition":"executed","args_full":"{}","result_full":"private-sentinel"}]
                        }),
                    },
                ],
                ..Default::default()
            },
        };
        exec.seed("failing__step0", "m", step);
        let mut failing = case_with("failing", vec![Criterion::ExitCode { code: 0 }]);
        failing.steps.push(crate::case::CaseStep {
            prompt: "private-sentinel".into(),
            criteria: vec![Criterion::JournalToolOutcomeCount {
                name: "read_file".into(),
                ok: true,
                min: 2,
                max: 2,
            }],
            timeout_seconds: None,
        });
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("progress.jsonl");
        let (tx, rx) = tokio::sync::broadcast::channel(64);
        let cancel = Arc::new(AtomicBool::new(false));
        let observer = tokio::spawn(crate::progress::observe(
            std::fs::File::create(&path).unwrap(),
            rx,
            cancel.clone(),
        ));
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: RunnerConfig::new("astra").with_fallback_models(vec!["m".into()]),
            no_judger: false,
            session_mode: SessionCaptureMode::OnDebugLog,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: Some(tx.clone()),
            run_id: "cli".into(),
            cancel_flag: Some(cancel.clone()),
        };
        let report = runner.run_all(&[reuse, failing]).await;
        tokio::task::yield_now().await;
        let prefix = std::fs::read_to_string(&path).unwrap();
        assert_eq!(prefix.matches("case_completed").count(), 2);
        assert!(!prefix.contains("private-sentinel"));
        let event_for = |name: &str| {
            prefix
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .find(|event| event["row"]["case"] == name)
                .unwrap()
        };
        let judged = event_for("multi_turn_read_reuse");
        let steps = &judged["row"]["steps"];
        assert_eq!(steps[1]["criteria"][1]["score"], 0.0, "{judged}");
        assert!(steps[0]["execution_diagnostic"]["journal"].is_null());
        assert_eq!(
            steps[1]["execution_diagnostic"]["journal"]["event_counts"]["llm_round"],
            1
        );
        let text = crate::report::render(&report, crate::report::Format::Text, false);
        assert!(
            text.contains("journal: scope=step events=2 tools=1 executed=1"),
            "{text}"
        );
        assert!(
            text.contains("capture: partial (step journals only)"),
            "{text}"
        );
        assert!(
            report
                .runs
                .iter()
                .all(|r| r.execution.is_none() && r.session.is_none())
        );
        assert!(!text.contains("capture: unavailable"), "{text}");
        let failed = event_for("failing");
        let check = &failed["row"]["steps"][0]["criteria"][0];
        assert_eq!(check["passed"], false);
        assert_eq!(
            check["diagnostic"],
            serde_json::json!({"kind":"count","min":2,"max":2,"actual":1})
        );
        assert!(!prefix.contains("suite_completed"));
        tx.send(crate::dashboard::DashboardEvent::SuiteCompleted {
            run_id: "cli".into(),
            report: Arc::new(report),
            sequence: crate::dashboard::next_dashboard_event_sequence(),
        })
        .unwrap();
        observer.await.unwrap().unwrap();
        assert!(
            std::fs::read_to_string(&path)
                .unwrap()
                .contains("suite_completed")
        );
        assert!(!cancel.load(Ordering::SeqCst));
    }

    #[test]
    fn judger_transcript_labels_multi_turn_responses_without_changing_aggregate() {
        let root = outcome_ok("m", "initial acknowledgement", &[]);
        let single: serde_json::Value = serde_json::from_str(&render_ordered_judger_transcript(
            "initial request",
            &root,
            &[],
            &[],
        ))
        .unwrap();
        assert_eq!(
            single,
            serde_json::json!({"ordered_exchanges":[
                {"label":"Initial turn 0", "user_prompt":"initial request",
                    "assistant_response":"initial acknowledgement"}
            ]})
        );
        let step = StepResult {
            step_index: 0,
            prompt: "follow up".into(),
            outcome: outcome_ok("m", "follow-up answer", &[]),
            duration_ms: 12,
            criteria: vec![],
            passed: true,
        };
        let mut aggregate = root.clone();
        aggregate.text.push_str("\n\nfollow-up answer");

        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&render_ordered_judger_transcript(
                "initial request",
                &aggregate,
                &[AttemptRecord {
                    attempt_index: 0,
                    outcome: root,
                }],
                &[step],
            ))
            .unwrap(),
            serde_json::json!({"ordered_exchanges":[
                {"label":"Initial turn 0", "user_prompt":"initial request",
                    "assistant_response":"initial acknowledgement"},
                {"label":"Follow-up step 0", "user_prompt":"follow up",
                    "assistant_response":"follow-up answer"}
            ]})
        );
        assert_eq!(
            aggregate.text,
            "initial acknowledgement\n\nfollow-up answer"
        );
    }

    #[test]
    fn judger_transcript_keeps_retry_attempts_distinct() {
        let first = AttemptRecord {
            attempt_index: 0,
            outcome: outcome_ok("m", "abandoned attempt", &[]),
        };
        let second = AttemptRecord {
            attempt_index: 1,
            outcome: outcome_ok("m", "final attempt", &[]),
        };
        let outcome = second.outcome.clone();

        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&render_ordered_judger_transcript(
                "root request",
                &outcome,
                &[first, second],
                &[],
            ))
            .unwrap(),
            serde_json::json!({"ordered_exchanges":[
                {"label":"Root attempt 0", "user_prompt":"root request",
                    "assistant_response":"abandoned attempt"},
                {"label":"Root attempt 1", "user_prompt":"root request",
                    "assistant_response":"final attempt"}
            ]})
        );
    }

    #[test]
    fn judger_transcript_preserves_complete_fields_and_later_turns() {
        let root = outcome_ok("m", &"old\\\"事实".repeat(2000), &[]);
        let step = StepResult {
            step_index: 0,
            prompt: "new\\\"request".repeat(2000),
            outcome: outcome_ok("m", &"new\\\"answer".repeat(2000), &[]),
            duration_ms: 1,
            criteria: vec![],
            passed: true,
        };
        let text = render_ordered_judger_transcript(
            &"old\\\"request".repeat(2000),
            &root,
            &[AttemptRecord {
                attempt_index: 0,
                outcome: root.clone(),
            }],
            &[step],
        );
        let projection: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert!(projection.get("content_omitted").is_none());
        assert_eq!(
            projection["ordered_exchanges"][0]["user_prompt"],
            "old\\\"request".repeat(2000)
        );
        assert_eq!(
            projection["ordered_exchanges"][0]["assistant_response"],
            root.text
        );
        assert_eq!(projection["ordered_exchanges"].as_array().unwrap().len(), 2);
        assert_eq!(
            projection["ordered_exchanges"][1]["label"],
            "Follow-up step 0"
        );
        for exchange in projection["ordered_exchanges"].as_array().unwrap() {
            for field in ["user_prompt", "assistant_response"] {
                assert!(!exchange[field].as_str().unwrap().contains("chars elided"));
            }
        }
        let mut outcome = root;
        outcome.text = text.clone();
        let request = crate::judger::build_judger_request(
            &Criterion::HardJudger {
                question: "Judge each turn".into(),
                threshold: 1.0,
                model: None,
            },
            &outcome,
            None,
        )
        .unwrap();
        assert_eq!(request.state["text"], text);
    }

    #[test]
    fn cleanup_collects_every_harness_created_session_once() {
        let first_id = "550e8400-e29b-41d4-a716-446655440000";
        let second_id = "550e8400-e29b-41d4-a716-446655440001";
        let third_id = "550e8400-e29b-41d4-a716-446655440002";
        let attempts = vec![
            AttemptRecord {
                attempt_index: 0,
                outcome: RunOutcome::new("m").with_session_id(second_id),
            },
            AttemptRecord {
                attempt_index: 1,
                outcome: RunOutcome::new("m").with_session_id(first_id),
            },
        ];
        let steps = [StepResult {
            step_index: 0,
            prompt: "follow up".into(),
            outcome: RunOutcome::new("m").with_session_id(third_id),
            duration_ms: 0,
            criteria: vec![],
            passed: true,
        }];

        assert_eq!(
            created_session_ids_for_cleanup(&attempts),
            vec![first_id, second_id]
        );
        assert_eq!(steps[0].outcome.session_id.as_deref(), Some(third_id));

        let captures = BTreeMap::from([
            (
                first_id.to_string(),
                SessionCapture {
                    session_id: first_id.into(),
                    ..Default::default()
                },
            ),
            (
                second_id.to_string(),
                SessionCapture {
                    session_id: second_id.into(),
                    ..Default::default()
                },
            ),
        ]);
        let (ready, errors) =
            cleanup_ready_session_ids(&[first_id.into(), second_id.into()], &captures);
        assert_eq!(ready, vec![first_id, second_id]);
        assert!(errors.is_empty());
    }

    #[test]
    fn cleanup_requires_complete_capture_before_deletion() {
        let session_id = "550e8400-e29b-41d4-a716-446655440000".to_string();
        let owned = vec![session_id.clone()];
        let captures = BTreeMap::new();
        let (ready, errors) = cleanup_ready_session_ids(&owned, &captures);
        assert!(ready.is_empty());
        assert_eq!(errors.len(), 1);

        let mut incomplete = SessionCapture {
            session_id: session_id.clone(),
            ..Default::default()
        };
        incomplete.skipped_lines = 1;
        let captures = BTreeMap::from([(session_id.clone(), incomplete)]);
        let (ready, errors) = cleanup_ready_session_ids(&owned, &captures);
        assert!(ready.is_empty());
        assert_eq!(errors.len(), 1);

        let complete = SessionCapture {
            session_id: session_id.clone(),
            ..Default::default()
        };
        let captures = BTreeMap::from([(session_id.clone(), complete)]);
        let (ready, errors) = cleanup_ready_session_ids(&owned, &captures);
        assert_eq!(ready, owned);
        assert!(errors.is_empty());
    }

    #[test]
    fn rate_limit_retry_requires_typed_failed_terminal() {
        let successful_text = RunOutcome::new("m")
            .with_text("the provider mentioned a rate limit")
            .with_stderr("rate limit");
        assert!(!outcome_is_rate_limited(&successful_text));

        let untyped_failure = RunOutcome::new("m")
            .with_exit_code(1)
            .with_stderr("rate limit");
        assert!(!outcome_is_rate_limited(&untyped_failure));

        let failed = RunOutcome::new("m")
            .with_exit_code(3)
            .with_final_state("failed")
            .with_error_kind("rate_limit");
        assert!(outcome_is_rate_limited(&failed));
        assert!(!outcome_is_rate_limited(&failed.with_exit_code(124)));

        let unrelated = RunOutcome::new("m")
            .with_exit_code(5)
            .with_final_state("interrupted")
            .with_interruption_kind("provider_quota_exhausted")
            .with_stderr("HTTP 429: Too many requests");
        assert!(!outcome_is_rate_limited(&unrelated));
        let cancelled = unrelated
            .with_error_kind("rate_limit")
            .with_interruption_kind("user_cancelled");
        assert!(!outcome_is_rate_limited(&cancelled));
    }

    #[tokio::test]
    async fn follow_up_rate_limit_is_classified_from_the_failed_step_without_replay() {
        let mut case = case_with("follow-up", vec![Criterion::ExitCode { code: 0 }]);
        case.steps.push(crate::case::CaseStep {
            prompt: "follow up".into(),
            criteria: vec![],
            timeout_seconds: None,
        });
        let executor = FakeExecutor::new();
        executor.seed(&case.name, "m", outcome_ok("m", "done", &[]));
        let mut failed = outcome_ok("m", "", &[])
            .with_exit_code(3)
            .with_final_state("failed")
            .with_error_kind("rate_limit");
        failed.run_id = Some("run-step".into());
        executor.seed(&format!("{}__step0", case.name), "m", failed);
        let mut runner = semantic_runner(&executor, &NoExternalWork, &NoopSessionLoader);
        runner.suite_cfg.retry_on_429 = true;
        let report = runner.run_one(&case, "m", 0).await;
        assert!(!report.is_passed());
        assert_eq!(report.failure_class, Some(FailureClass::InfraRateLimit));
        assert_eq!(report.attempts[0].outcome.exit_code, 0);
        assert_eq!(report.steps[0].outcome.exit_code, 3);
        assert_eq!(executor.calls.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn rate_limit_retry_refuses_to_abandon_a_session_attempt() {
        let mut first = RunOutcome::new("m")
            .with_exit_code(1)
            .with_session_id("550e8400-e29b-41d4-a716-446655440000")
            .with_final_state("interrupted")
            .with_interruption_kind("rate_limited")
            .with_stderr("HTTP 429: Too many requests");
        first.run_id = Some("run-first".into());
        let mut second = RunOutcome::new("m")
            .with_exit_code(0)
            .with_text("second attempt must not execute")
            .with_session_id("550e8400-e29b-41d4-a716-446655440000");
        second.run_id = Some("run-second".into());
        let exec = SequenceExecutor {
            outcomes: std::sync::Mutex::new(vec![first, second]),
            calls: std::sync::atomic::AtomicUsize::new(0),
        };
        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let suite_cfg = SuiteConfig {
            retry_on_429: true,
            ..SuiteConfig::default()
        };
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: RunnerConfig::new(PathBuf::from("astra"))
                .with_fallback_models(vec!["m".into()]),
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg,
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let report = runner.run_all(&[case_with("retry-session", vec![])]).await;
        assert_eq!(exec.calls.load(Ordering::Relaxed), 1);
        assert_eq!(report.runs[0].attempts.len(), 1);
        assert!(
            report.runs[0]
                .outcome
                .stderr
                .contains("retry refused after first attempt produced session")
        );
    }

    fn outcome_ok(model: &str, text: &str, tools: &[&str]) -> RunOutcome {
        RunOutcome {
            error_code: None,
            server_admission_not_dispatched: false,
            model: model.into(),
            exit_code: 0,
            text: text.into(),
            stderr: String::new(),
            session_id: Some("550e8400-e29b-41d4-a716-446655440000".into()),
            run_id: Some("run-test".into()),
            tool_calls_count: tools.len() as u32,
            tools_used: tools.iter().map(|s| s.to_string()).collect(),
            completion_tokens: 0,
            prompt_tokens: 0,
            cached_input_tokens: 0,
            cache_creation_tokens: 0,
            token_usage_coverage: None,
            duration_ms: 12,
            turn_rounds: 1,
            cache_hits: 0,
            total_tool_calls: tools.len() as u32,
            merged_tool_calls: None,
            ttft_ms: 0,
            final_state: None,
            interruption_kind: None,
            error_kind: None,
            explain_capture: None,
            stream_capture: None,
            tool_result_class_counts: std::collections::BTreeMap::new(),
        }
    }

    struct FixedJudger {
        score: f64,
    }

    struct SequenceExecutor {
        outcomes: std::sync::Mutex<Vec<RunOutcome>>,
        calls: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl CaseExecutor for SequenceExecutor {
        async fn execute(&self, _case: &Case, _model: &str) -> RunOutcome {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.outcomes.lock().unwrap().remove(0)
        }

        fn reproducer(&self, _case: &Case, _model: &str) -> String {
            "<sequence executor>".into()
        }
    }

    #[async_trait]
    impl Judger for FixedJudger {
        async fn judge(
            &self,
            _criterion: &Criterion,
            _o: &RunOutcome,
            _evidence: Option<&crate::judger::SemanticJudgerEvidence>,
        ) -> Result<JudgerResult, astra_core::ClassifiedError> {
            Ok(JudgerResult {
                assessment: JudgerAssessment::Grade(self.score),
                rationale: "fixed".into(),
                full_rationale: "fixed".into(),
                votes: Vec::new(),
            })
        }
    }

    struct NoopSessionLoader;
    impl SessionLoader for NoopSessionLoader {
        fn load(&self, _id: &str) -> Option<SessionCapture> {
            None
        }
    }

    struct FixedSessionLoader {
        capture: SessionCapture,
    }

    impl SessionLoader for FixedSessionLoader {
        fn load(&self, _id: &str) -> Option<SessionCapture> {
            Some(self.capture.clone())
        }
    }

    struct DelayedSessionLoader {
        unsettled: SessionCapture,
        settled: SessionCapture,
        calls: std::sync::atomic::AtomicUsize,
    }

    impl SessionLoader for DelayedSessionLoader {
        fn load(&self, _id: &str) -> Option<SessionCapture> {
            if self.calls.fetch_add(1, Ordering::Relaxed) == 0 {
                Some(self.unsettled.clone())
            } else {
                Some(self.settled.clone())
            }
        }
    }

    struct NeverSettledSessionLoader {
        capture: SessionCapture,
        calls: std::sync::atomic::AtomicUsize,
    }

    impl SessionLoader for NeverSettledSessionLoader {
        fn load(&self, _id: &str) -> Option<SessionCapture> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Some(self.capture.clone())
        }
    }

    #[tokio::test]
    async fn required_subsystem_health_is_runner_wide_and_forces_capture() {
        let exec = FakeExecutor::new();
        exec.seed("healthy", "m", outcome_ok("m", "done", &[]));
        let judger = FixedJudger { score: 1.0 };
        let loader = FixedSessionLoader {
            capture: SessionCapture {
                session_id: "sess-m".into(),
                journal_path: PathBuf::from("/typed-fixture"),
                events: vec![
                    crate::session_capture::JournalEvent {
                        event_type: "turn".into(),
                        raw: serde_json::json!({
                            "type": "turn",
                            "ts": (chrono::Utc::now() + chrono::Duration::minutes(1)).to_rfc3339(),
                            "session_id": "sess-m",
                            "turn": 3,
                            "metadata": {"run_id": "run-test"}
                        }),
                    },
                    crate::session_capture::JournalEvent {
                        event_type: "subsystem_settled".into(),
                        raw: serde_json::json!({
                        "turn": 3,
                        "ts": (chrono::Utc::now() + chrono::Duration::minutes(1)).to_rfc3339(),
                        "metadata": {"run_id": "run-test", "subsystem": "artifact_flush"}
                        }),
                    },
                ],
                skipped_lines: 0,
                dropped_lines: 0,
                integrity_errors: 0,
            },
        };
        let mut cfg = RunnerConfig::new(PathBuf::from("astra"))
            .with_fallback_models(vec!["m".into()])
            .with_required_session_subsystem_health();
        cfg.session_settle_timeout = Duration::ZERO;
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };

        let report = runner.run_all(&[case_with("healthy", vec![])]).await;
        assert_eq!(report.passed(), 1);
        assert!(
            report.runs[0].session.is_some(),
            "health gate must force durable capture"
        );
        assert!(report.runs[0].criteria.iter().any(|result| {
            matches!(result.criterion, Criterion::SessionSubsystemHealthy { .. }) && result.passed
        }));
    }

    #[tokio::test]
    async fn memoria_health_gate_does_not_poison_unrelated_cases() {
        let exec = FakeExecutor::new();
        exec.seed("ordinary", "m", outcome_ok("m", "done", &[]));
        exec.seed("memory", "m", outcome_ok("m", "done", &[]));
        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let mut cfg = RunnerConfig::new(PathBuf::from("astra"))
            .with_fallback_models(vec!["m".into()])
            .with_required_memoria_subsystem_health();
        cfg.session_settle_timeout = Duration::ZERO;
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let ordinary = case_with("ordinary", vec![]);
        let mut memory = case_with("memory", vec![]);
        memory.requires_memoria = true;

        let report = runner.run_all(&[ordinary, memory]).await;
        assert_eq!(report.runs.len(), 2);
        assert!(
            report
                .runs
                .iter()
                .find(|run| run.case_name == "ordinary")
                .unwrap()
                .is_passed()
        );
        assert!(
            !report
                .runs
                .iter()
                .find(|run| run.case_name == "memory")
                .unwrap()
                .is_passed()
        );
        assert!(!report.runs[0].criteria.iter().any(|result| {
            matches!(result.criterion, Criterion::SessionSubsystemHealthy { .. })
        }));
        assert!(report.runs[1].criteria.iter().any(|result| {
            matches!(result.criterion, Criterion::SessionSubsystemHealthy { .. }) && !result.passed
        }));
    }

    #[tokio::test]
    async fn nested_memoria_health_waits_for_settlement_before_evaluation() {
        let exec = FakeExecutor::new();
        exec.seed("nested-memory", "m", outcome_ok("m", "done", &[]));
        let turn = crate::session_capture::JournalEvent {
            event_type: "turn".into(),
            raw: serde_json::json!({
                "type": "turn",
                "ts": (chrono::Utc::now() + chrono::Duration::minutes(1)).to_rfc3339(),
                "session_id": "550e8400-e29b-41d4-a716-446655440000",
                "turn": 1,
                "metadata": {"run_id": "run-test"}
            }),
        };
        let settled = crate::session_capture::JournalEvent {
            event_type: "subsystem_settled".into(),
            raw: serde_json::json!({
                "ts": (chrono::Utc::now() + chrono::Duration::minutes(1)).to_rfc3339(),
                "turn": 1,
                "metadata": {"run_id": "run-test", "subsystem": "artifact_flush"}
            }),
        };
        let loader = DelayedSessionLoader {
            unsettled: SessionCapture {
                session_id: "550e8400-e29b-41d4-a716-446655440000".into(),
                journal_path: PathBuf::from("/nested-unsettled"),
                events: vec![turn.clone()],
                skipped_lines: 0,
                dropped_lines: 0,
                integrity_errors: 0,
            },
            settled: SessionCapture {
                session_id: "550e8400-e29b-41d4-a716-446655440000".into(),
                journal_path: PathBuf::from("/nested-settled"),
                events: vec![turn, settled],
                skipped_lines: 0,
                dropped_lines: 0,
                integrity_errors: 0,
            },
            calls: std::sync::atomic::AtomicUsize::new(0),
        };
        let judger = FixedJudger { score: 1.0 };
        let mut cfg = RunnerConfig::new(PathBuf::from("astra"))
            .with_fallback_models(vec!["m".into()])
            .with_required_memoria_subsystem_health();
        cfg.session_settle_timeout = Duration::from_secs(1);
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let case = case_with(
            "nested-memory",
            vec![Criterion::AllOf {
                criteria: vec![Criterion::SessionSubsystemHealthy {
                    settled_subsystem: Some("artifact_flush".into()),
                }],
            }],
        );

        let report = runner.run_all(&[case]).await;
        assert_eq!(report.passed(), 1);
        assert!(loader.calls.load(Ordering::Relaxed) >= 2);
    }

    #[tokio::test]
    async fn ordinary_turn_health_does_not_require_retired_memory_settlement() {
        let exec = FakeExecutor::new();
        exec.seed("nested-memory-no-target", "m", outcome_ok("m", "done", &[]));
        let turn = crate::session_capture::JournalEvent {
            event_type: "turn".into(),
            raw: serde_json::json!({
                "type": "turn",
                "ts": (chrono::Utc::now() + chrono::Duration::minutes(1)).to_rfc3339(),
                "session_id": "550e8400-e29b-41d4-a716-446655440000",
                "turn": 1,
                "metadata": {"run_id": "run-test"}
            }),
        };
        let clean_unsettled = SessionCapture {
            session_id: "550e8400-e29b-41d4-a716-446655440000".into(),
            journal_path: PathBuf::from("/nested-no-target-unsettled"),
            events: vec![turn.clone()],
            skipped_lines: 0,
            dropped_lines: 0,
            integrity_errors: 0,
        };
        let settled_with_error = SessionCapture {
            session_id: "550e8400-e29b-41d4-a716-446655440000".into(),
            journal_path: PathBuf::from("/nested-no-target-settled-error"),
            events: vec![
                turn,
                crate::session_capture::JournalEvent {
                    event_type: "subsystem_diagnostic".into(),
                    raw: serde_json::json!({
                        "turn": 1,
                        "metadata": {"run_id": "run-test", "severity": "error", "subsystem": "artifact_flush", "operation": "write", "code": "failed"}
                    }),
                },
                crate::session_capture::JournalEvent {
                    event_type: "subsystem_settled".into(),
                    raw: serde_json::json!({
                        "turn": 1,
                        "metadata": {"run_id": "run-test", "subsystem": "artifact_flush"}
                    }),
                },
            ],
            skipped_lines: 0,
            dropped_lines: 0,
            integrity_errors: 0,
        };
        let loader = DelayedSessionLoader {
            unsettled: clean_unsettled,
            settled: settled_with_error,
            calls: std::sync::atomic::AtomicUsize::new(0),
        };
        let judger = FixedJudger { score: 1.0 };
        let mut cfg = RunnerConfig::new(PathBuf::from("astra"))
            .with_fallback_models(vec!["m".into()])
            .with_required_memoria_subsystem_health();
        cfg.session_settle_timeout = Duration::from_secs(1);
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let case = case_with(
            "nested-memory-no-target",
            vec![Criterion::AllOf {
                criteria: vec![Criterion::SessionSubsystemHealthy {
                    settled_subsystem: None,
                }],
            }],
        );

        let report = runner.run_all(&[case]).await;
        assert_eq!(report.passed(), 1);
        assert_eq!(loader.calls.load(Ordering::Relaxed), 1);
        assert!(report.runs[0].criteria.iter().all(|result| {
            !matches!(
                result.criterion,
                Criterion::SessionSubsystemHealthy {
                    settled_subsystem: Some(_)
                }
            )
        }));
    }

    #[tokio::test]
    async fn explicit_async_health_never_settling_cannot_pass() {
        let exec = FakeExecutor::new();
        exec.seed(
            "nested-memory-never-settles",
            "m",
            outcome_ok("m", "done", &[]),
        );
        let capture = SessionCapture {
            session_id: "550e8400-e29b-41d4-a716-446655440000".into(),
            journal_path: PathBuf::from("/nested-never-settles"),
            events: vec![crate::session_capture::JournalEvent {
                event_type: "turn".into(),
                raw: serde_json::json!({
                    "type": "turn",
                    "ts": (chrono::Utc::now() + chrono::Duration::minutes(1)).to_rfc3339(),
                    "session_id": "550e8400-e29b-41d4-a716-446655440000",
                    "turn": 1,
                    "metadata": {"run_id": "run-test"}
                }),
            }],
            skipped_lines: 0,
            dropped_lines: 0,
            integrity_errors: 0,
        };
        let loader = NeverSettledSessionLoader {
            capture,
            calls: std::sync::atomic::AtomicUsize::new(0),
        };
        let judger = FixedJudger { score: 1.0 };
        let mut cfg = RunnerConfig::new(PathBuf::from("astra"))
            .with_fallback_models(vec!["m".into()])
            .with_required_memoria_subsystem_health();
        cfg.session_settle_timeout = Duration::from_millis(120);
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let case = case_with(
            "nested-memory-never-settles",
            vec![Criterion::AllOf {
                criteria: vec![Criterion::SessionSubsystemHealthy {
                    settled_subsystem: Some("explicit_async_task".into()),
                }],
            }],
        );

        let report = runner.run_all(&[case]).await;
        assert_eq!(report.passed(), 0);
        assert!(loader.calls.load(Ordering::Relaxed) >= 2);
        assert!(report.runs[0].criteria.iter().any(|result| {
            matches!(result.criterion, Criterion::AllOf { .. }) && !result.passed
        }));
    }

    #[tokio::test]
    async fn hard_session_evidence_rejects_old_run_id_replay() {
        let exec = FakeExecutor::new();
        let mut outcome = outcome_ok("m", "done", &[]);
        outcome.run_id = Some("run-new".into());
        exec.seed("replay", "m", outcome);
        let judger = FixedJudger { score: 1.0 };
        let loader = FixedSessionLoader {
            capture: SessionCapture {
                session_id: "sess-replay".into(),
                journal_path: PathBuf::from("/old-session"),
                events: vec![
                    crate::session_capture::JournalEvent {
                        event_type: "turn".into(),
                        raw: serde_json::json!({
                            "type": "turn",
                            "ts": chrono::Utc::now().to_rfc3339(),
                            "session_id": "sess-replay",
                            "turn": 1,
                            "metadata": {"run_id": "run-old"}
                        }),
                    },
                    crate::session_capture::JournalEvent {
                        event_type: "subsystem_settled".into(),
                        raw: serde_json::json!({
                            "turn": 1,
                            "metadata": {"subsystem": "artifact_flush"}
                        }),
                    },
                ],
                skipped_lines: 0,
                dropped_lines: 0,
                integrity_errors: 0,
            },
        };
        let mut cfg = RunnerConfig::new(PathBuf::from("astra"))
            .with_fallback_models(vec!["m".into()])
            .with_required_session_subsystem_health();
        cfg.session_settle_timeout = Duration::ZERO;
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let report = runner.run_all(&[case_with("replay", vec![])]).await;
        assert!(!report.runs[0].is_passed());
        assert!(report.runs[0].outcome.stderr.contains("canonical turn"));
    }

    #[tokio::test]
    async fn hard_session_evidence_ignores_old_tools_when_fresh_turn_has_none() {
        let exec = FakeExecutor::new();
        let mut outcome = outcome_ok("m", "done", &[]);
        outcome.run_id = Some("run-new".into());
        exec.seed("mixed-replay", "m", outcome);
        let fresh_ts = chrono::Utc::now() + chrono::Duration::minutes(1);
        let loader = FixedSessionLoader {
            capture: SessionCapture {
                session_id: "sess-mixed-replay".into(),
                journal_path: PathBuf::from("/mixed-session"),
                events: vec![
                    crate::session_capture::JournalEvent {
                        event_type: "turn".into(),
                        raw: serde_json::json!({
                            "type": "turn",
                            "ts": chrono::Utc::now().to_rfc3339(),
                            "session_id": "sess-mixed-replay",
                            "turn": 1,
                            "metadata": {"run_id": "run-old"},
                            "tool_calls": [{"name": "Read", "ok": true}]
                        }),
                    },
                    crate::session_capture::JournalEvent {
                        event_type: "turn".into(),
                        raw: serde_json::json!({
                            "type": "turn",
                            "ts": fresh_ts.to_rfc3339(),
                            "session_id": "sess-mixed-replay",
                            "turn": 2,
                            "metadata": {"run_id": "run-new"},
                            "tool_calls": []
                        }),
                    },
                ],
                skipped_lines: 0,
                dropped_lines: 0,
                integrity_errors: 0,
            },
        };
        let mut cfg =
            RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);
        cfg.session_settle_timeout = Duration::ZERO;
        let runner = SuiteRunner {
            executor: &exec,
            judger: &FixedJudger { score: 1.0 },
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let case = case_with(
            "mixed-replay",
            vec![Criterion::JournalToolCalled {
                name: "Read".into(),
                optional: false,
            }],
        );
        let report = runner.run_all(&[case]).await;
        assert_eq!(report.runs.len(), 1);
        assert!(
            !report.runs[0].is_passed(),
            "old tool evidence must not certify a fresh tool-free turn"
        );
        assert!(report.runs[0].criteria.iter().any(|result| {
            matches!(result.criterion, Criterion::JournalToolCalled { .. }) && !result.passed
        }));
    }

    #[tokio::test]
    async fn required_subsystem_health_fails_without_durable_capture() {
        let exec = FakeExecutor::new();
        exec.seed("missing", "m", outcome_ok("m", "done", &[]));
        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let mut cfg = RunnerConfig::new(PathBuf::from("astra"))
            .with_fallback_models(vec!["m".into()])
            .with_required_session_subsystem_health();
        cfg.session_settle_timeout = Duration::ZERO;
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };

        let report = runner.run_all(&[case_with("missing", vec![])]).await;
        assert_eq!(report.passed(), 0);
        assert!(report.runs[0].criteria.iter().any(|result| {
            matches!(result.criterion, Criterion::SessionSubsystemHealthy { .. }) && !result.passed
        }));
    }

    #[tokio::test]
    async fn run_all_serial() {
        let exec = FakeExecutor::new();
        exec.seed("c1", "a", outcome_ok("a", "t", &[]));
        exec.seed("c1", "b", outcome_ok("b", "t", &[]));

        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let cfg = RunnerConfig::new(PathBuf::from("astra"))
            .with_fallback_models(vec!["a".into(), "b".into()]);
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let cases = vec![case_with("c1", vec![])];
        let report = runner.run_all(&cases).await;
        assert_eq!(report.total(), 2);
        assert_eq!(report.passed(), 2);
    }

    #[tokio::test]
    async fn dashboard_lifecycle_exposes_queue_before_start_and_terminal() {
        let exec = FakeExecutor::new();
        exec.seed("queued", "m", outcome_ok("m", "done", &[]));
        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let (tx, mut rx) = tokio::sync::broadcast::channel(32);
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: RunnerConfig::new(PathBuf::from("astra"))
                .with_fallback_models(vec!["m".into()]),
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: Some(tx),
            run_id: "run-lifecycle".into(),
            cancel_flag: None,
        };

        let report = runner.run_all(&[case_with("queued", vec![])]).await;
        assert_eq!(report.passed(), 1);

        let mut types = Vec::new();
        while let Ok(event) = rx.try_recv() {
            let value = serde_json::to_value(event).expect("dashboard event serializes");
            types.push(value["type"].as_str().unwrap().to_string());
        }
        assert_eq!(
            types,
            vec![
                "suite_started",
                "case_queued",
                "case_started",
                "case_progress",
                "case_completed"
            ],
            "a case must never look started before its queue admission is visible"
        );
    }

    #[tokio::test]
    async fn unsupported_conversation_scope_is_unavailable_from_model_metadata() {
        let tmp = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            tmp.path().join(".models.yaml"),
            r#"
- name: kimi-k2.6
  provider: openai
  prompt_cache_capability:
    protocol: openai_auto_prefix
    volatile_placement: tail_suffix
    reuse_scope: intra_turn_rounds
"#,
        )
        .expect("write models yaml");

        let exec = FakeExecutor::new();
        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let mut cfg = RunnerConfig::new(PathBuf::from("astra"))
            .with_fallback_models(vec!["kimi-k2.6".into()]);
        cfg.working_dir = Some(tmp.path().to_path_buf());
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };

        let mut case = case_with("cache-prefix", vec![Criterion::ExitCode { code: 0 }]);
        case.required_cache_scope = Some(PromptCacheReuseScope::ConversationTurns);
        let report = runner.run_all(&[case]).await;
        assert_eq!(report.total(), 1);
        assert_eq!(report.passed(), 0);
        assert_eq!(report.failed(), 0);
        assert_eq!(report.unavailable(), 1);
        assert_eq!(report.runs[0].status, CaseRunStatus::Unavailable);
        assert_eq!(
            exec.calls.lock().unwrap_or_else(|e| e.into_inner()).len(),
            0,
            "executor must not run"
        );
        assert!(
            report.runs[0]
                .outcome
                .text
                .contains("unavailable: model metadata reports"),
            "{:#?}",
            report.runs[0].outcome
        );
        assert!(!report.runs[0].has_warnings);
        assert_eq!(
            report.runs[0].failure_class,
            Some(crate::classify::FailureClass::InfraVerificationUnavailable)
        );
    }

    #[tokio::test]
    async fn unknown_cache_scope_metadata_executes_for_actual_evidence() {
        let tmp = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            tmp.path().join(".models.yaml"),
            "- name: unknown-model\n  provider: openai\n",
        )
        .expect("write models yaml");

        let exec = FakeExecutor::new();
        exec.seed(
            "cache-prefix",
            "unknown-model",
            outcome_ok("unknown-model", "cache evidence", &[]),
        );
        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let mut cfg = RunnerConfig::new(PathBuf::from("astra"))
            .with_fallback_models(vec!["unknown-model".into()]);
        cfg.working_dir = Some(tmp.path().to_path_buf());
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };

        let mut case = case_with("cache-prefix", vec![Criterion::ExitCode { code: 0 }]);
        case.required_cache_scope = Some(PromptCacheReuseScope::ConversationTurns);
        let report = runner.run_all(&[case]).await;
        assert_eq!(report.total(), 1);
        assert_eq!(report.passed(), 0);
        assert_eq!(report.failed(), 1);
        assert_eq!(report.unavailable(), 0);
        assert_eq!(report.runs[0].status, CaseRunStatus::Failed);
        assert!(report.runs[0].criteria.iter().any(|criterion| {
            matches!(criterion.criterion, Criterion::PromptCacheReuseScope { .. })
                && !criterion.passed
        }));
        assert_eq!(
            exec.calls.lock().unwrap_or_else(|e| e.into_inner()).len(),
            1,
            "unknown metadata must execute so criteria can prove the case"
        );
    }

    #[tokio::test]
    async fn circuit_breaker_aborts_on_consecutive_infra() {
        let exec = FakeExecutor::new();
        // All cases return auth failure.
        for i in 0..5 {
            let name = format!("c{i}");
            exec.seed(
                &name,
                "m",
                RunOutcome::new("m")
                    .with_exit_code(3)
                    .with_stderr("Could not validate credentials"),
            );
        }

        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let cfg = RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig {
                parallel: 1,
                circuit_breaker_threshold: 3,
                retry_on_429: false,
                runs: 1,
            },
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let cases: Vec<Case> = (0..5)
            .map(|i| case_with(&format!("c{i}"), vec![Criterion::ExitCode { code: 0 }]))
            .collect();
        let report = runner.run_all(&cases).await;
        // Every planned item remains a terminal row: three real failures and
        // two explicit circuit-breaker cancellations.
        assert_eq!(report.total(), 5);
        assert_eq!(report.failed(), 3);
        assert_eq!(report.cancelled(), 2);
        assert!(report.runs[3..].iter().all(|r| r.is_cancelled()));
    }

    #[tokio::test]
    async fn failure_class_populated_on_fail() {
        let exec = FakeExecutor::new();
        exec.seed("c1", "m", RunOutcome::new("m").with_exit_code(124));

        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let cfg = RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let cases = vec![case_with("c1", vec![Criterion::ExitCode { code: 0 }])];
        let report = runner.run_all(&cases).await;
        assert_eq!(
            report.runs[0].failure_class,
            Some(FailureClass::InfraTimeout)
        );
    }

    #[tokio::test]
    async fn judger_preserves_text_diagnostics_but_refuses_uncaptured_actions() {
        let exec = FakeExecutor::new();
        exec.seed("c1", "m", outcome_ok("m", "hello", &["Read"]));
        exec.seed("c2", "m", outcome_ok("m", "hello", &[]));

        struct TrackingJudger {
            hits: std::sync::Mutex<u32>,
        }
        #[async_trait]
        impl Judger for TrackingJudger {
            async fn judge(
                &self,
                _criterion: &Criterion,
                _o: &RunOutcome,
                _evidence: Option<&crate::judger::SemanticJudgerEvidence>,
            ) -> Result<JudgerResult, astra_core::ClassifiedError> {
                *self.hits.lock().unwrap_or_else(|e| e.into_inner()) += 1;
                Ok(JudgerResult {
                    assessment: JudgerAssessment::Grade(1.0),
                    rationale: "".into(),
                    full_rationale: "".into(),
                    votes: Vec::new(),
                })
            }
        }
        let judger = TrackingJudger {
            hits: std::sync::Mutex::new(0),
        };
        let loader = NoopSessionLoader;
        let cfg = RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: false,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let j = Criterion::Judger {
            question: "q?".into(),
            threshold: 0.7,
            model: None,
        };
        let read_req = Criterion::ToolCalled {
            name: "Read".into(),
        };
        let cases = vec![
            case_with("c1", vec![read_req.clone(), j.clone()]),
            case_with("c2", vec![read_req, j]),
        ];
        let report = runner.run_all(&cases).await;
        assert_eq!(report.total(), 2);
        // c2 still fails (Hard criterion ToolCalled fails) even though
        // the judger ran and scored 1.0.
        assert_eq!(report.passed(), 1);
        // Text remains judgeable despite an unrelated hard failure. Claimed
        // actions without trace custody cannot be graded as observed facts.
        assert_eq!(*judger.hits.lock().unwrap_or_else(|e| e.into_inner()), 1);
        assert!(
            report
                .runs
                .iter()
                .find(|run| run.case_name == "c1")
                .unwrap()
                .criteria
                .iter()
                .any(
                    |result| matches!(result.criterion, Criterion::Judger { .. })
                        && result.detail.contains("judger unavailable")
                )
        );
    }

    #[tokio::test]
    async fn no_judger_flag_marks_judger_as_passed_skip() {
        let exec = FakeExecutor::new();
        exec.seed("c1", "m", outcome_ok("m", "hello", &[]));
        let judger = FixedJudger { score: 0.0 };
        let loader = NoopSessionLoader;
        let cfg = RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let case = case_with(
            "c1",
            vec![Criterion::Judger {
                question: "q?".into(),
                threshold: 0.7,
                model: None,
            }],
        );
        let report = runner.run_all(&[case]).await;
        assert_eq!(report.passed(), 1);
        assert!(report.runs[0].criteria[0].detail.contains("skipped"));
    }

    #[tokio::test]
    async fn no_judger_cannot_pass_a_required_judger() {
        let exec = FakeExecutor::new();
        exec.seed("c1", "m", outcome_ok("m", "hello", &[]));
        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let cfg = RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let case = case_with(
            "c1",
            vec![Criterion::HardJudger {
                question: "did the required side effect succeed?".into(),
                threshold: 0.7,
                model: None,
            }],
        );

        let report = runner.run_all(&[case]).await;
        assert_eq!(report.failed(), 1);
        assert!(
            report.runs[0].criteria[0]
                .detail
                .contains("required judger unavailable")
        );
    }

    #[tokio::test]
    async fn reports_case_when_no_model_source_as_unavailable() {
        let exec = FakeExecutor::new();
        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let cfg = RunnerConfig::new(PathBuf::from("astra"));
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let cases = vec![case_with("c1", vec![])];
        let report = runner.run_all(&cases).await;
        assert_eq!(report.total(), 1);
        assert_eq!(report.passed(), 0);
        assert_eq!(report.failed(), 0);
        assert_eq!(report.unavailable(), 1);
        assert_eq!(report.runs[0].status, CaseRunStatus::Unavailable);
        assert!(
            report.runs[0]
                .outcome
                .text
                .contains("could not resolve a model")
        );
        assert!(
            exec.calls
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty()
        );
    }

    #[tokio::test]
    async fn digest_collected_on_fail_only() {
        use crate::digest::test_support::FakeDigestCollector;

        let exec = FakeExecutor::new();
        exec.seed("c_fail", "m", outcome_ok("m", "hello", &[]));
        exec.seed("c_pass", "m", outcome_ok("m", "hello", &["Read"]));
        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let digest = FakeDigestCollector::new();
        digest.seed_ok(
            "550e8400-e29b-41d4-a716-446655440000",
            serde_json::json!({"aggregates": {"turns": 2}}),
        );

        let cfg = RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: Some(&digest),
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let read_req = Criterion::ToolCalled {
            name: "Read".into(),
        };
        let cases = vec![
            case_with("c_fail", vec![read_req.clone()]),
            case_with("c_pass", vec![read_req]),
        ];
        let report = runner.run_all(&cases).await;
        assert_eq!(report.passed(), 1);
        assert_eq!(report.failed(), 1);
        let calls = digest.calls.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0], "550e8400-e29b-41d4-a716-446655440000");
    }

    #[tokio::test]
    async fn session_capture_on_debug_log() {
        let exec = FakeExecutor::new();
        exec.seed("dbg", "m", outcome_ok("m", "text", &[]));
        let judger = FixedJudger { score: 1.0 };

        struct FixedLoader;
        impl SessionLoader for FixedLoader {
            fn load(&self, session_id: &str) -> Option<SessionCapture> {
                Some(SessionCapture {
                    session_id: session_id.to_string(),
                    journal_path: PathBuf::from("/fake"),
                    events: vec![],
                    skipped_lines: 0,
                    dropped_lines: 0,
                    integrity_errors: 0,
                })
            }
        }
        let loader = FixedLoader;
        let cfg = RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::OnDebugLog,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let mut case = case_with("dbg", vec![]);
        case.debug_log = true;
        let report = runner.run_all(&[case]).await;
        let s = report.runs[0].session.as_ref().unwrap();
        assert_eq!(s.session_id, "550e8400-e29b-41d4-a716-446655440000");
    }

    #[tokio::test]
    async fn setup_cmd_failure_aborts_case() {
        let exec = FakeExecutor::new();
        exec.seed("c1", "m", outcome_ok("m", "text", &[]));
        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let cfg = RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let mut case = case_with("c1", vec![]);
        case.setup_cmd = Some("false\nprintf 'must-not-run\\n'".into());
        let report = runner.run_all(&[case]).await;
        assert_eq!(report.total(), 1);
        assert!(
            !report.runs[0].is_passed(),
            "setup failure must mark case as FAIL"
        );
        assert_eq!(
            report.runs[0].failure_class,
            Some(crate::classify::FailureClass::PlatformSetupFailed)
        );
        assert!(
            report.runs[0]
                .outcome
                .stderr
                .contains("setup_cmd failed for case=c1"),
            "the artifact must retain setup diagnostics"
        );
        assert!(
            exec.calls
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty(),
            "executor must NOT be called when setup fails"
        );
    }

    #[tokio::test]
    async fn setup_failure_still_runs_teardown() {
        let exec = FakeExecutor::new();
        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let cfg = RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);
        let marker =
            std::env::temp_dir().join(format!("astra-harness-teardown-{}", std::process::id()));
        let _ = std::fs::remove_file(&marker);
        let mut case = case_with("setup-teardown", vec![]);
        case.setup_cmd = Some("false".into());
        case.verify_cmd = Some("echo should-not-verify >&2; exit 1".into());
        case.teardown_cmd = Some(format!("printf done > {}", marker.display()));
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let report = runner.run_all(&[case]).await;
        assert!(!report.runs[0].outcome.stderr.contains("should-not-verify"));
        assert!(!report.runs[0].is_passed());
        assert_eq!(
            std::fs::read_to_string(&marker)
                .expect("teardown marker")
                .as_str(),
            "done"
        );
        let _ = std::fs::remove_file(marker);
    }

    #[tokio::test]
    async fn verification_and_cleanup_report_distinct_failures() {
        let exec = FakeExecutor::new();
        exec.seed("c1", "m", outcome_ok("m", "text", &[]));
        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let cfg = RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        for (verify, teardown, expected) in [
            ("true", "true", None),
            (
                "false\ntrue",
                "true",
                Some(FailureClass::BehaviorContractViolation),
            ),
            (
                "exit 2",
                "true",
                Some(FailureClass::InfraVerificationUnavailable),
            ),
            (
                "true",
                "false\ntrue",
                Some(FailureClass::HarnessCleanupFailed),
            ),
            (
                "false",
                "false",
                Some(FailureClass::BehaviorContractViolation),
            ),
        ] {
            let mut case = case_with("c1", vec![]);
            case.verify_cmd = Some(verify.into());
            case.teardown_cmd = Some(teardown.into());
            let report = runner.run_all(&[case]).await;
            let run = &report.runs[0];
            assert_eq!(run.is_passed(), expected.is_none());
            assert_eq!(run.failure_class, expected);
            assert_eq!(run.cleanup_errors.len(), usize::from(teardown != "true"));
            assert_eq!(
                run.outcome.stderr.contains("verify_cmd failed for case=c1"),
                verify != "true"
            );
            assert_eq!(
                run.outcome
                    .stderr
                    .contains("teardown_cmd failed for case=c1"),
                teardown != "true"
            );
        }
    }

    #[tokio::test]
    async fn cleanup_failure_does_not_replace_the_product_failure() {
        let exec = FakeExecutor::new();
        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let tmp = tempfile::tempdir().unwrap();
        let blocked = tmp.path().join("blocked");
        std::fs::write(&blocked, "not a directory").unwrap();
        let mut cfg =
            RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);
        cfg.artifacts_dir = Some(blocked);
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let mut case = case_with("product-and-cleanup-fail", vec![]);
        case.setup_cmd = Some("false".into());
        case.teardown_cmd = Some("false".into());

        let report = runner.run_all(&[case]).await;
        assert!(!report.runs[0].is_passed());
        assert_eq!(
            report.runs[0].failure_class,
            Some(FailureClass::PlatformSetupFailed)
        );
        assert_eq!(report.runs[0].cleanup_errors.len(), 2);
        assert!(
            report.runs[0]
                .cleanup_errors
                .iter()
                .any(|error| error.contains("stream evidence persistence failed"))
        );
    }

    #[tokio::test]
    async fn stream_archive_precedes_deletion_and_failure_retains_session() {
        if !std::path::Path::new("/bin/sh").exists() {
            return;
        }
        for blocked in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let root = tmp.path().canonicalize().unwrap();
            let shim = root.as_path().join("astra-delete-shim");
            crate::test_support::write_executable_shim(&shim, concat!(
                "#!/bin/sh\n",
                "[ -s \"${0%/*}/artifacts/archive/m/0/stream-events.json\" ] || exit 88\n",
                "if [ \"$1\" = session ] && [ \"$2\" = cancel ]; then\n",
                "  printf '%s\\n' '{\"session_id\":\"550e8400-e29b-41d4-a716-446655440000\",\"status\":\"cancelled\",\"execution_settled\":true}'\n",
                "elif [ \"$1\" = session ] && [ \"$2\" = delete ]; then\n",
                "  touch \"${0%/*}/deleted\"\n",
                "else exit 89; fi\n",
            )).unwrap();
            let mut outcomes = Vec::new();
            for run_id in ["root", "step"] {
                let mut outcome = outcome_ok("m", "answer", &[]).with_final_state("completed");
                outcome.run_id = Some(run_id.into());
                let mut capture = crate::runner::StreamCapture::default();
                capture.session_id = outcome.session_id.clone();
                capture.root_run_id = outcome.run_id.clone();
                outcome.stream_capture = Some(capture);
                outcomes.push(outcome);
            }
            let exec = SequenceExecutor {
                outcomes: std::sync::Mutex::new(outcomes),
                calls: std::sync::atomic::AtomicUsize::new(0),
            };
            let judger = FixedJudger { score: 1.0 };
            let loader = FixedSessionLoader {
                capture: SessionCapture {
                    session_id: "550e8400-e29b-41d4-a716-446655440000".into(),
                    ..Default::default()
                },
            };
            let mut cfg = RunnerConfig::new(shim).with_fallback_models(vec!["m".into()]);
            cfg.cleanup_created_sessions = true;
            cfg.artifacts_dir = Some(root.as_path().join("artifacts"));
            if blocked {
                std::fs::write(cfg.artifacts_dir.as_ref().unwrap(), "blocked").unwrap();
            }
            let runner = SuiteRunner {
                executor: &exec,
                judger: &judger,
                session_loader: &loader,
                digest_collector: None,
                runner_cfg: cfg,
                no_judger: true,
                session_mode: SessionCaptureMode::Never,
                suite_cfg: SuiteConfig::default(),
                dashboard_tx: None,
                run_id: String::new(),
                cancel_flag: None,
            };
            let mut case = case_with("archive", vec![Criterion::ExitCode { code: 0 }]);
            case.steps.push(crate::case::CaseStep {
                prompt: "excluded follow-up prompt".into(),
                criteria: vec![],
                timeout_seconds: None,
            });
            let report = runner.run_all(&[case]).await;
            let run = &report.runs[0];
            assert_eq!(root.as_path().join("deleted").exists(), !blocked);
            assert_eq!(run.is_passed(), !blocked);
            assert!(
                run.outcome.stream_capture.is_none(),
                "aggregate has no physical stream"
            );
            if blocked {
                assert_eq!(run.failure_class, Some(FailureClass::HarnessCleanupFailed));
                assert!(
                    run.cleanup_errors
                        .iter()
                        .any(|error| error.contains("owned sessions retained"))
                );
                assert!(run.criteria.iter().all(|criterion| criterion.passed));
            } else {
                let saved: serde_json::Value = serde_json::from_slice(
                    &std::fs::read(
                        root.as_path()
                            .join("artifacts/archive/m/0/stream-events.json"),
                    )
                    .unwrap(),
                )
                .unwrap();
                assert_eq!(saved[0]["capture"]["root_run_id"], "root");
                assert_eq!(saved[1]["capture"]["root_run_id"], "step");
                assert_eq!(saved[1]["kind"], "step");
            }
        }
    }

    #[tokio::test]
    async fn memory_cleanup_removes_only_the_confirmed_creation_after_a_followup_timeout() {
        use crate::test_support::write_executable_shim;
        use tempfile::tempdir;

        let dir = tempdir().unwrap();
        let marker = dir.path().join("cleanup-args.txt");
        let shim = dir.path().join("astra-cleanup-shim");
        write_executable_shim(
            &shim,
            format!("#!/bin/sh\nprintf '%s\\n' \"$@\" >> {}\n", marker.display()),
        )
        .unwrap();

        let exec = FakeExecutor::new();
        exec.seed("cleanup", "m", outcome_ok("m", "text", &[]));
        let mut timeout = negative_outcome("timeout");
        timeout.exit_code = 124;
        timeout.session_id = None;
        timeout.run_id = Some("followup".into());
        exec.seed("cleanup__step0", "m", timeout);
        let judger = FixedJudger { score: 1.0 };
        struct StoreLoader(&'static str);
        impl SessionLoader for StoreLoader {
            fn load(&self, session_id: &str) -> Option<SessionCapture> {
                Some(SessionCapture {
                    session_id: session_id.to_string(),
                    journal_path: PathBuf::from("/fake"),
                    skipped_lines: 0,
                    dropped_lines: 0,
                    integrity_errors: 0,
                    events: vec![
                        crate::session_capture::JournalEvent {
                            event_type: "turn".into(),
                            raw: serde_json::json!({"ts":chrono::Utc::now(), "metadata":{"run_id":"run-test"}}),
                        },
                        crate::session_capture::JournalEvent {
                            event_type: "turn_error".into(),
                            raw: serde_json::json!({"ts":chrono::Utc::now(), "metadata":{"run_id":"followup"}}),
                        },
                        crate::session_capture::JournalEvent {
                            event_type: "llm_round".into(),
                            raw: serde_json::json!({
                                "ts": chrono::Utc::now().to_rfc3339(), "turn":1, "round":0,
                                "producer_scope":{"run_id":"run-test"},
                                "tool_calls":[{
                                    "name":"memory","tool_call_id":"save","round":0,"ok":true,"disposition":self.0,
                                    "args_full":r#"{"action":"remember"}"#,
                                    "result_full":r#"{"status":"completed","memory_id":"created-by-case"}"#
                                }]
                            }),
                        },
                    ],
                })
            }
        }
        let loader = StoreLoader("executed");
        let mut runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: RunnerConfig::new(shim).with_fallback_models(vec!["m".into()]),
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let mut case = case_with("cleanup", vec![]);
        case.cleanup_memory_records = true;
        case.steps.push(crate::case::CaseStep {
            prompt: "/memory organize".into(),
            criteria: vec![],
            timeout_seconds: None,
        });

        let refused = runner.run_all(std::slice::from_ref(&case)).await;
        assert!(!refused.runs[0].is_passed());
        assert!(refused.runs[0].steps.is_empty() && !marker.exists());
        runner.runner_cfg.profile = Some("isolated".into());
        runner.runner_cfg.fresh_memory_profile = runner.runner_cfg.profile.clone();
        let report = runner.run_all(std::slice::from_ref(&case)).await;
        assert_eq!(report.runs[0].steps[0].outcome.exit_code, 124);
        assert!(
            report.runs[0].cleanup_errors.is_empty(),
            "{:#?}",
            report.runs[0]
        );
        // An indeterminate write cannot authorize either memory or session deletion.
        runner.runner_cfg.cleanup_created_sessions = true;
        for (id, expected) in [
            (None, "no run_id"),
            (Some("absent"), "no canonical turn"),
            (Some("run-test"), "distinct terminal"),
        ] {
            let mut unbound = negative_outcome("timeout");
            unbound.run_id = id.map(String::from);
            exec.seed("cleanup", "m", outcome_ok("m", "text", &[]));
            exec.seed("cleanup__step0", "m", unbound);
            let missing = runner.run_all(std::slice::from_ref(&case)).await;
            assert!(
                missing.runs[0]
                    .cleanup_errors
                    .iter()
                    .any(|error| error.contains(expected))
            );
        }
        case.steps.clear();
        exec.seed("cleanup", "m", outcome_ok("m", "text", &[]));
        runner.runner_cfg.cleanup_created_sessions = true;
        runner.session_loader = &StoreLoader("unknown");
        let uncertain = runner.run_all(&[case]).await;
        assert!(
            uncertain.runs[0]
                .cleanup_errors
                .iter()
                .any(|error| error.contains("memory mutation outcome unknown"))
        );
        assert_eq!(
            std::fs::read_to_string(marker).unwrap(),
            "--profile\nisolated\nmemory\nforget\ncreated-by-case\n--if-session-id\n550e8400-e29b-41d4-a716-446655440000\n--reason\nAstra harness cleanup for case cleanup\n"
        );
    }

    #[tokio::test]
    async fn multi_turn_steps_tracked_in_report() {
        let exec = FakeExecutor::new();
        let mut root = outcome_ok("m", "step0-text", &["Read"]);
        (root.tool_calls_count, root.total_tool_calls) = (3, 5);
        let mut follow_up = outcome_ok("m", "step1-text", &["Write"]);
        (follow_up.tool_calls_count, follow_up.total_tool_calls) = (5, 3);
        exec.seed("mt", "m", root);
        exec.seed("mt__step0", "m", follow_up);

        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let cfg = RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let mut case = case_with(
            "mt",
            vec![Criterion::ToolsCountBetween { min: 10, max: 10 }],
        );
        case.steps = vec![crate::case::CaseStep {
            prompt: "follow up".into(),
            criteria: vec![],
            timeout_seconds: None,
        }];
        let report = runner.run_all(&[case]).await;
        assert_eq!(report.total(), 1);
        assert!(report.runs[0].is_passed());
        assert_eq!(report.runs[0].steps.len(), 1);
        assert_eq!(report.runs[0].steps[0].step_index, 0);
        assert_eq!(report.runs[0].steps[0].prompt, "follow up");
        let run = &report.runs[0];
        assert_eq!(run.attempts[0].outcome.tool_calls_count, 3);
        assert_eq!(run.steps[0].outcome.tool_calls_count, 5);
        assert_eq!(run.outcome.tool_calls_count, 8, "terminal reports");
        assert_eq!(run.outcome.total_tool_calls, 8, "cache denominator");
        assert_eq!(run.outcome.observed_tool_calls(), 10);
        let restored: RunOutcome =
            serde_json::from_value(serde_json::to_value(&run.outcome).unwrap()).unwrap();
        assert_eq!(restored.observed_tool_calls(), 10);
        assert!(run.criteria[0].passed);
        assert!(run.criteria[0].detail.contains("terminal=8, step_events=8"));
        let text = crate::report::render(&report, crate::report::Format::Text, true);
        assert!(
            text.lines()
                .any(|line| line.contains("case=mt ") && line.contains("tools=10 ")),
            "{text}"
        );
        // Text accumulates across turns (not last-step-wins).
        let merged = &report.runs[0].outcome.text;
        assert!(
            merged.contains("step0-text") && merged.contains("step1-text"),
            "accumulated text should contain both turns; got: {merged:?}"
        );
    }

    #[tokio::test]
    async fn lifecycle_gate_rejects_failed_root_before_follow_up() {
        for exit_code in [-1, 5, 9, 124] {
            let exec = FakeExecutor::new();
            let mut root = outcome_ok("m", "root", &["Read"]);
            root.exit_code = exit_code;
            root.completion_tokens = 11;
            exec.seed("lifecycle-root", "m", root);
            exec.seed("lifecycle-root__step0", "m", outcome_ok("m", "step", &[]));

            let directory = tempfile::tempdir().unwrap();
            let mut config =
                RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);
            config.working_dir = Some(directory.path().to_owned());
            let judger = FixedJudger { score: 1.0 };
            let loader = NoopSessionLoader;
            let runner = SuiteRunner {
                executor: &exec,
                judger: &judger,
                session_loader: &loader,
                digest_collector: None,
                runner_cfg: config,
                no_judger: true,
                session_mode: SessionCaptureMode::Never,
                suite_cfg: SuiteConfig::default(),
                dashboard_tx: None,
                run_id: String::new(),
                cancel_flag: None,
            };
            let mut case = case_with(
                "lifecycle-root",
                vec![Criterion::ToolCalled {
                    name: "Read".into(),
                }],
            );
            case.teardown_cmd = Some("printf done > teardown-marker".into());
            case.steps = vec![crate::case::CaseStep {
                prompt: "follow up".into(),
                criteria: vec![],
                timeout_seconds: None,
            }];

            let report = runner.run_all(&[case]).await;
            assert!(!report.runs[0].is_passed());
            assert!(
                report.runs[0]
                    .outcome
                    .stderr
                    .contains("lifecycle: root turn did not reach")
            );
            assert_eq!(exec.calls.lock().unwrap().len(), 1);
            assert!(report.runs[0].steps.is_empty());
            assert_eq!(report.runs[0].outcome.completion_tokens, 11);
            assert_eq!(report.runs[0].outcome.duration_ms, 12);
            assert_eq!(report.runs[0].outcome.text, "root");
            assert_eq!(
                std::fs::read_to_string(directory.path().join("teardown-marker")).unwrap(),
                "done"
            );
        }
    }

    fn negative_outcome(text: &str) -> RunOutcome {
        outcome_ok("m", text, &[])
            .with_exit_code(5)
            .with_final_state("interrupted")
            .with_interruption_kind("execution_incomplete")
    }

    #[tokio::test]
    async fn root_negative_journal_witness_must_precede_follow_up() {
        for evidence in [
            "current",
            "delayed_settlement",
            "zero_settlement_budget",
            "stale",
            "other_run",
            "other_session",
            "incomplete",
        ] {
            let exec = FakeExecutor::new();
            let root = negative_outcome("root");
            exec.seed("negative-journal", "m", root.clone());
            let mut step = outcome_ok("m", "step", &[]);
            step.run_id = Some("run-step".into());
            exec.seed("negative-journal__step0", "m", step);
            let fresh_timestamp = chrono::Utc::now() + chrono::Duration::minutes(1);
            let mut capture = SessionCapture {
                session_id: root.session_id.clone().unwrap(),
                events: vec![crate::session_capture::JournalEvent {
                    event_type: "turn_error".into(),
                    raw: serde_json::json!({
                        "ts": fresh_timestamp.to_rfc3339(),
                        "turn": 1,
                        "metadata": {"run_id": "run-test"}
                    }),
                }],
                ..Default::default()
            };
            let mut final_capture = capture.clone();
            final_capture
                .events
                .push(crate::session_capture::JournalEvent {
                    event_type: "turn".into(),
                    raw: serde_json::json!({
                        "ts": fresh_timestamp.to_rfc3339(),
                        "metadata": {"run_id": "run-step"}
                    }),
                });
            let expects_settlement =
                matches!(evidence, "delayed_settlement" | "zero_settlement_budget");
            if expects_settlement {
                final_capture
                    .events
                    .push(crate::session_capture::JournalEvent {
                        event_type: "subsystem_settled".into(),
                        raw: serde_json::json!({
                            "ts": fresh_timestamp.to_rfc3339(), "turn": 1,
                            "metadata": {"run_id": "run-test", "subsystem": "artifact_flush"}
                        }),
                    });
            }
            match evidence {
                "stale" => capture.events[0].raw["ts"] = "2000-01-01T00:00:00Z".into(),
                "other_run" => capture.events[0].raw["metadata"]["run_id"] = "old-run".into(),
                "other_session" => {
                    capture.session_id = "660e8400-e29b-41d4-a716-446655440000".into()
                }
                "incomplete" => capture.integrity_errors = 1,
                _ => {}
            }
            let loader = DelayedSessionLoader {
                unsettled: capture,
                settled: final_capture,
                calls: AtomicUsize::new(0),
            };
            let judger = FixedJudger { score: 1.0 };
            let mut config =
                RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);
            if evidence == "delayed_settlement" {
                config.session_settle_timeout = Duration::from_secs(1);
            }
            let runner = SuiteRunner {
                executor: &exec,
                judger: &judger,
                session_loader: &loader,
                digest_collector: None,
                runner_cfg: config,
                no_judger: true,
                session_mode: SessionCaptureMode::Never,
                suite_cfg: SuiteConfig::default(),
                dashboard_tx: None,
                run_id: String::new(),
                cancel_flag: None,
            };
            let mut case = case_with(
                "negative-journal",
                vec![Criterion::AllOf {
                    criteria: vec![
                        Criterion::ExitCode { code: 5 },
                        if expects_settlement {
                            Criterion::SessionSubsystemHealthy {
                                settled_subsystem: Some("artifact_flush".into()),
                            }
                        } else {
                            Criterion::SessionEventCount {
                                event_type: "turn_error".into(),
                                min: 1,
                                max: Some(1),
                                json_match: None,
                                optional: false,
                            }
                        },
                    ],
                }],
            );
            case.steps.push(crate::case::CaseStep {
                prompt: "recover after expected failure".into(),
                criteria: vec![],
                timeout_seconds: None,
            });
            let report = runner.run_all(&[case]).await;
            let admitted = matches!(evidence, "current" | "delayed_settlement");
            assert_eq!(
                exec.calls.lock().unwrap().len(),
                if admitted { 2 } else { 1 },
                "{evidence}"
            );
            assert_eq!(
                report.runs[0].steps.len(),
                usize::from(admitted),
                "{evidence}"
            );
            assert_eq!(report.runs[0].is_passed(), admitted, "{evidence}");
        }
    }

    async fn run_negative_fixture(
        case: Case,
        root: RunOutcome,
        step: Option<RunOutcome>,
    ) -> CaseRunReport {
        let exec = FakeExecutor::new();
        exec.seed(&case.name, "m", root);
        if let Some(mut step) = step {
            step.run_id = Some("run-step".into());
            exec.seed(&format!("{}__step0", case.name), "m", step);
        }
        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: RunnerConfig::new(PathBuf::from("astra"))
                .with_fallback_models(vec!["m".into()]),
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        runner.run_all(&[case]).await.runs.remove(0)
    }

    #[tokio::test]
    async fn explicit_negative_terminal_preserves_outcome_and_checks_interruption() {
        for (kind, expected_pass) in [("execution_incomplete", true), ("budget_exhausted", false)] {
            let case = case_with(
                "expected-negative",
                vec![
                    Criterion::ExitCode { code: 5 },
                    Criterion::FinalState {
                        expect: "interrupted".into(),
                    },
                    Criterion::InterruptionKind {
                        expect: kind.into(),
                    },
                    Criterion::TextContains {
                        needle: "NOT_VERIFIED".into(),
                    },
                ],
            );
            let report = run_negative_fixture(case, negative_outcome("NOT_VERIFIED"), None).await;
            assert_eq!(report.is_passed(), expected_pass, "{kind}");
            assert_eq!(
                report.outcome.exit_code, 5,
                "negative test success is not task success"
            );
            assert_eq!(report.outcome.final_state.as_deref(), Some("interrupted"));
        }
    }

    #[tokio::test]
    async fn negative_terminal_requires_a_passing_exit_code_witness() {
        for (leaf_passes, expected_pass) in [(false, false), (true, true)] {
            let case = case_with(
                "negative-witness",
                vec![Criterion::AnyOf {
                    criteria: vec![
                        Criterion::AllOf {
                            criteria: vec![
                                Criterion::ExitCode { code: 5 },
                                Criterion::TextContains {
                                    needle: if leaf_passes { "present" } else { "absent" }.into(),
                                },
                            ],
                        },
                        Criterion::TextContains {
                            needle: "present".into(),
                        },
                    ],
                }],
            );
            let report = run_negative_fixture(case, negative_outcome("present"), None).await;
            assert_eq!(report.is_passed(), expected_pass);
        }
    }

    #[tokio::test]
    async fn expected_codes_cannot_legalize_protocol_failures_or_outer_timeouts() {
        for outcome in [
            negative_outcome("bad protocol").with_exit_code(-1),
            negative_outcome("outer timeout")
                .with_exit_code(124)
                .with_interruption_kind("timeout"),
            RunOutcome {
                final_state: None,
                ..negative_outcome("missing terminal")
            },
            RunOutcome {
                run_id: None,
                ..negative_outcome("missing identity")
            },
        ] {
            let case = case_with(
                "invalid-negative",
                vec![Criterion::ExitCode {
                    code: outcome.exit_code,
                }],
            );
            assert!(!run_negative_fixture(case, outcome, None).await.is_passed());
        }
    }

    #[tokio::test]
    async fn root_and_step_negative_expectations_do_not_authorize_each_other() {
        for (root_code, step_expected, expected_pass) in
            [(0, true, true), (5, true, true), (5, false, false)]
        {
            let mut case = case_with("separate-negative", vec![Criterion::ExitCode { code: 5 }]);
            case.steps = vec![crate::case::CaseStep {
                prompt: "explicit continuation".into(),
                criteria: if step_expected {
                    vec![Criterion::ExitCode { code: 5 }]
                } else {
                    vec![]
                },
                timeout_seconds: None,
            }];
            let root = if root_code == 0 {
                outcome_ok("m", "root", &[])
            } else {
                negative_outcome("root")
            };
            let report = run_negative_fixture(case, root, Some(negative_outcome("step"))).await;
            assert_eq!(
                report.is_passed(),
                expected_pass,
                "root={root_code} step_expected={step_expected}"
            );
            assert_eq!(
                report.steps.len(),
                1,
                "admitted roots must execute the step"
            );
        }
        // Only a later step supplies this branch's text. It cannot retroactively
        // authorize the root's negative result through the aggregate outcome.
        let mut case = case_with(
            "root-witness",
            vec![Criterion::AnyOf {
                criteria: vec![
                    Criterion::ExitCode { code: 0 },
                    Criterion::AllOf {
                        criteria: vec![
                            Criterion::ExitCode { code: 5 },
                            Criterion::TextContains {
                                needle: "step only".into(),
                            },
                        ],
                    },
                ],
            }],
        );
        case.steps = vec![crate::case::CaseStep {
            prompt: "continue".into(),
            criteria: vec![Criterion::ExitCode { code: 5 }],
            timeout_seconds: None,
        }];
        let report = run_negative_fixture(
            case,
            negative_outcome("root"),
            Some(negative_outcome("step only")),
        )
        .await;
        assert!(!report.is_passed());
        assert!(report.steps.is_empty());
        assert!(report.outcome.stderr.contains("root turn did not reach"));
    }

    #[tokio::test]
    async fn expected_negative_rate_limit_is_not_automatically_retried() {
        let exec = SequenceExecutor {
            outcomes: std::sync::Mutex::new(vec![
                negative_outcome("limited").with_interruption_kind("rate_limited"),
            ]),
            calls: std::sync::atomic::AtomicUsize::new(0),
        };
        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: RunnerConfig::new(PathBuf::from("astra"))
                .with_fallback_models(vec!["m".into()]),
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig {
                retry_on_429: true,
                ..Default::default()
            },
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let report = runner
            .run_all(&[case_with(
                "expected-limit",
                vec![Criterion::ExitCode { code: 5 }],
            )])
            .await;
        assert!(report.runs[0].is_passed());
        assert_eq!(exec.calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn lifecycle_gate_stops_unsafe_follow_ups_and_preserves_teardown() {
        for scenario in [
            "timeout",
            "identity_drift",
            "expected_negative",
            "assertion_failure",
        ] {
            let exec = FakeExecutor::new();
            exec.seed("lifecycle-session", "m", outcome_ok("m", "root", &[]));
            let mut step = if matches!(scenario, "timeout" | "expected_negative") {
                negative_outcome("step evidence")
            } else {
                outcome_ok("m", "step evidence", &[])
            };
            if scenario == "timeout" {
                step.exit_code = 124;
                step.session_id = None;
            } else if scenario == "identity_drift" {
                step.session_id = Some("660e8400-e29b-41d4-a716-446655440000".into());
            }
            step.completion_tokens = 11;
            step.duration_ms = 17;
            exec.seed("lifecycle-session__step0", "m", step);
            exec.seed(
                "lifecycle-session__step1",
                "m",
                outcome_ok("m", "later", &[]),
            );

            let directory = tempfile::tempdir().unwrap();
            let judger = FixedJudger { score: 1.0 };
            let loader = NoopSessionLoader;
            let mut config =
                RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);
            config.working_dir = Some(directory.path().to_owned());
            let runner = SuiteRunner {
                executor: &exec,
                judger: &judger,
                session_loader: &loader,
                digest_collector: None,
                runner_cfg: config,
                no_judger: true,
                session_mode: SessionCaptureMode::Never,
                suite_cfg: SuiteConfig::default(),
                dashboard_tx: None,
                run_id: String::new(),
                cancel_flag: None,
            };
            let mut case = case_with("lifecycle-session", vec![]);
            case.teardown_cmd = Some("printf done > teardown-marker".into());
            case.steps = vec![
                crate::case::CaseStep {
                    prompt: "follow up".into(),
                    criteria: match scenario {
                        "expected_negative" => vec![Criterion::ExitCode { code: 5 }],
                        "assertion_failure" => vec![Criterion::TextContains {
                            needle: "absent".into(),
                        }],
                        _ => vec![],
                    },
                    timeout_seconds: None,
                },
                crate::case::CaseStep {
                    prompt: "dependent follow up".into(),
                    criteria: vec![],
                    timeout_seconds: None,
                },
            ];
            let report = runner.run_all(&[case]).await;
            let run = &report.runs[0];
            let unsafe_lifecycle = matches!(scenario, "timeout" | "identity_drift");
            assert_eq!(
                exec.calls.lock().unwrap().len(),
                if unsafe_lifecycle { 2 } else { 3 },
                "{scenario}"
            );
            assert_eq!(
                run.steps.len(),
                if unsafe_lifecycle { 1 } else { 2 },
                "{scenario}"
            );
            assert_eq!(
                run.is_passed(),
                scenario == "expected_negative",
                "{scenario}"
            );
            assert_eq!(run.steps[0].outcome.completion_tokens, 11);
            assert_eq!(run.steps[0].duration_ms, 17);
            assert_eq!(run.outcome.completion_tokens, 11);
            assert_eq!(
                run.outcome.duration_ms,
                if unsafe_lifecycle { 29 } else { 41 }
            );
            assert_eq!(run.steps[0].passed, scenario == "expected_negative");
            if scenario == "identity_drift" {
                assert!(run.outcome.stderr.contains("session identity diverged"));
            }
            assert!(run.outcome.text.contains("step evidence"));
            if unsafe_lifecycle {
                assert!(run.outcome.stderr.contains("lifecycle:"));
            }
            assert_eq!(
                std::fs::read_to_string(directory.path().join("teardown-marker")).unwrap(),
                "done"
            );
        }
    }

    #[tokio::test]
    async fn lifecycle_gate_rejects_invalid_equal_root_identity_before_follow_up() {
        let exec = FakeExecutor::new();
        let mut root = outcome_ok("m", "root", &[]);
        root.session_id = Some("not-a-uuid".into());
        exec.seed("invalid-session", "m", root);
        let mut step = outcome_ok("m", "step", &[]);
        step.session_id = Some("not-a-uuid".into());
        exec.seed("invalid-session__step0", "m", step);

        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: RunnerConfig::new(PathBuf::from("astra"))
                .with_fallback_models(vec!["m".into()]),
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let mut case = case_with("invalid-session", vec![]);
        case.steps = vec![crate::case::CaseStep {
            prompt: "follow up".into(),
            criteria: vec![],
            timeout_seconds: None,
        }];

        let report = runner.run_all(&[case]).await;
        assert!(!report.runs[0].is_passed());
        assert!(report.runs[0].steps.is_empty());
        assert!(
            report.runs[0]
                .outcome
                .stderr
                .contains("valid server-issued UUID session_id")
        );
        assert_eq!(
            exec.calls.lock().unwrap_or_else(|e| e.into_inner()).len(),
            1,
            "invalid root identity must prevent a follow-up admission"
        );
    }

    #[tokio::test]
    async fn lifecycle_gate_rejects_missing_root_identity_on_success() {
        let exec = FakeExecutor::new();
        let mut root = outcome_ok("m", "root", &[]);
        root.session_id = None;
        exec.seed("missing-session", "m", root);

        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: RunnerConfig::new(PathBuf::from("astra"))
                .with_fallback_models(vec!["m".into()]),
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };

        let report = runner
            .run_all(&[case_with("missing-session", vec![])])
            .await;
        assert!(!report.runs[0].is_passed());
        assert!(
            report.runs[0]
                .outcome
                .stderr
                .contains("did not return the server-issued UUID session_id")
        );
    }

    #[tokio::test]
    async fn prompt_cache_criteria_use_step_evidence_and_preserve_unknown_retry_cost() {
        for mode in ["complete", "missing", "overlap", "retry"] {
            let criterion = Criterion::PromptCacheTokens {
                min_read: 30,
                min_creation: 3,
                max_creation: Some(3),
            };
            let mut root = outcome_ok("m", "root", &[]).with_final_state("completed");
            let mut step = outcome_ok("m", "step", &[]).with_final_state("completed");
            root.run_id = Some("root".into());
            step.run_id = Some("step".into());
            root.explain_capture =
                crate::exec::test_support::cache_outcome("root", 10, 1).explain_capture;
            step.explain_capture =
                crate::exec::test_support::cache_outcome("step", 20, 2).explain_capture;
            for event in &mut step.explain_capture.as_mut().unwrap().events {
                event.turn_id = "next-turn".into();
            }
            // Mixed terminal counters must never stand in for primary evidence.
            root.cached_input_tokens = 999_999;
            match mode {
                "missing" => root.explain_capture = None,
                "overlap" => step = root.clone(),
                "retry" => {
                    root = RunOutcome::new("m")
                        .with_exit_code(1)
                        .with_final_state("interrupted")
                        .with_interruption_kind("rate_limited")
                        .with_stderr("HTTP 429: Too many requests");
                    step.explain_capture =
                        crate::exec::test_support::cache_outcome("step", 30, 3).explain_capture;
                }
                _ => {}
            }
            let exec = SequenceExecutor {
                outcomes: std::sync::Mutex::new(vec![root, step]),
                calls: std::sync::atomic::AtomicUsize::new(0),
            };
            let judger = FixedJudger { score: 1.0 };
            let loader = NoopSessionLoader;
            let runner = SuiteRunner {
                executor: &exec,
                judger: &judger,
                session_loader: &loader,
                digest_collector: None,
                runner_cfg: RunnerConfig::new(PathBuf::from("astra"))
                    .with_fallback_models(vec!["m".into()]),
                no_judger: true,
                session_mode: SessionCaptureMode::Never,
                suite_cfg: SuiteConfig {
                    retry_on_429: mode == "retry",
                    ..SuiteConfig::default()
                },
                dashboard_tx: None,
                run_id: String::new(),
                cancel_flag: None,
            };
            let nested_ratio = Criterion::AllOf {
                criteria: vec![Criterion::AnyOf {
                    criteria: vec![Criterion::ProviderPromptCacheReadRatio {
                        min: 0.1,
                        warmup_turns: 0,
                        warmup_rounds: 1,
                    }],
                }],
            };
            let mut case = case_with("cache-evidence", vec![criterion, nested_ratio]);
            case.required_cache_scope = Some(PromptCacheReuseScope::ConversationTurns);
            if mode != "retry" {
                case.steps.push(crate::case::CaseStep {
                    prompt: "continue".into(),
                    criteria: vec![],
                    timeout_seconds: None,
                });
            }
            let report = runner.run_all(&[case]).await;
            assert_eq!(exec.calls.load(Ordering::Relaxed), 2, "{mode}");
            let result = &report.runs[0].criteria[0];
            assert_eq!(result.passed, mode == "complete", "{mode}: {result:?}");
            let nested = &report.runs[0].criteria[1];
            assert_eq!(nested.passed, mode == "complete", "{mode}: {nested:?}");
            let scope = report.runs[0]
                .criteria
                .iter()
                .find(|result| matches!(result.criterion, Criterion::PromptCacheReuseScope { .. }))
                .expect("injected reuse-scope gate");
            assert_eq!(scope.passed, mode == "complete", "{mode}: {scope:?}");
            if mode != "complete" {
                assert!(
                    result.detail.contains("evidence unavailable"),
                    "{mode}: {result:?}"
                );
            }
            assert!(report.runs[0].outcome.explain_capture.is_none());
        }
    }

    #[tokio::test]
    async fn step_criteria_evaluated_and_fail_propagates() {
        let exec = FakeExecutor::new();
        exec.seed("mt", "m", outcome_ok("m", "step0-text", &["bash"]));
        // Step outcome has no tools — step criterion tool_called will fail.
        exec.seed("mt__step0", "m", outcome_ok("m", "step1-no-tools", &[]));

        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let cfg = RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let mut case = case_with("mt", vec![]);
        case.steps = vec![crate::case::CaseStep {
            prompt: "do something with bash".into(),
            criteria: vec![crate::criteria::Criterion::ToolCalled {
                name: "bash".into(),
            }],
            timeout_seconds: None,
        }];
        let report = runner.run_all(&[case]).await;
        assert_eq!(report.total(), 1);
        // Step criterion fails → overall case fails.
        assert!(
            !report.runs[0].is_passed(),
            "step criteria failure must propagate"
        );
        assert!(!report.runs[0].steps[0].passed);
        assert_eq!(report.runs[0].steps[0].criteria.len(), 1);
        assert!(!report.runs[0].steps[0].criteria[0].passed);
        assert_eq!(
            report.runs[0].failure_class,
            Some(crate::classify::FailureClass::ModelCapability),
            "step-local hard evidence must participate in failure classification"
        );
    }

    #[tokio::test]
    async fn required_step_judger_is_evaluated_not_left_as_a_placeholder() {
        let exec = FakeExecutor::new();
        exec.seed("mt", "m", outcome_ok("m", "step0-text", &[]));
        exec.seed("mt__step0", "m", outcome_ok("m", "4", &[]));

        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: RunnerConfig::new(PathBuf::from("astra"))
                .with_fallback_models(vec!["m".into()]),
            no_judger: false,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let mut case = case_with("mt", vec![]);
        case.steps = vec![crate::case::CaseStep {
            prompt: "What is two plus two?".into(),
            criteria: vec![Criterion::HardJudger {
                question: "Is the answer four?".into(),
                threshold: 0.7,
                model: None,
            }],
            timeout_seconds: None,
        }];

        let report = runner.run_all(&[case]).await;
        assert!(report.runs[0].is_passed(), "{:#?}", report.runs[0]);
        assert!(report.runs[0].steps[0].criteria[0].passed);
        assert_eq!(report.runs[0].steps[0].criteria[0].score, Some(1.0));
    }

    #[tokio::test]
    async fn capability_and_difficulty_in_report() {
        let exec = FakeExecutor::new();
        exec.seed("c1", "m", outcome_ok("m", "text", &[]));
        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let cfg = RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let mut case = case_with("c1", vec![]);
        case.capability = Some(crate::case::Capability::ToolUse);
        case.difficulty = Some(3);
        let report = runner.run_all(&[case]).await;
        assert_eq!(
            report.runs[0].capability,
            Some(crate::case::Capability::ToolUse)
        );
        assert_eq!(report.runs[0].difficulty, Some(3));
    }

    #[tokio::test]
    async fn wall_time_populated() {
        let exec = FakeExecutor::new();
        exec.seed("c1", "m", outcome_ok("m", "text", &[]));
        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let cfg = RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let report = runner.run_all(&[case_with("c1", vec![])]).await;
        assert!(report.started_at.is_some());
        assert!(report.ended_at.is_some());
        // wall_time_ms should be at least 0 (test completes instantly)
        // but the field must be populated.
    }

    #[tokio::test]
    async fn deterministic_multi_turn_case_does_not_invoke_a_judger() {
        let exec = FakeExecutor::new();
        exec.seed("mt", "m", outcome_ok("m", "step0", &[]));
        exec.seed("mt__step0", "m", outcome_ok("m", "6", &[]));

        struct CaptureJudger {
            questions: std::sync::Mutex<Vec<String>>,
            states: std::sync::Mutex<Vec<serde_json::Value>>,
        }
        #[async_trait]
        impl Judger for CaptureJudger {
            async fn judge(
                &self,
                criterion: &Criterion,
                outcome: &RunOutcome,
                evidence: Option<&crate::judger::SemanticJudgerEvidence>,
            ) -> Result<crate::judger::JudgerResult, astra_core::ClassifiedError> {
                self.questions
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(match criterion {
                        Criterion::Judger { question, .. }
                        | Criterion::HardJudger { question, .. } => question.clone(),
                        _ => panic!("expected judger criterion"),
                    });
                self.states.lock().unwrap().push(
                    crate::judger::build_judger_request(criterion, outcome, evidence)
                        .expect("valid request fixture")
                        .state,
                );
                Ok(crate::judger::JudgerResult {
                    assessment: JudgerAssessment::Acceptance(true),
                    rationale: "ok".into(),
                    full_rationale: "ok".into(),
                    votes: vec![],
                })
            }
        }
        let judger = CaptureJudger {
            questions: std::sync::Mutex::new(vec![]),
            states: std::sync::Mutex::new(vec![]),
        };
        let loader = NoopSessionLoader;
        let cfg = RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: false,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let mut case = case_with("mt", vec![]);
        case.prompt = "What is 2+2? Answer with just the number.".into();
        case.steps = vec![crate::case::CaseStep {
            prompt: "Actually what is 2+2+2?".into(),
            criteria: vec![],
            timeout_seconds: None,
        }];
        let _ = runner.run_all(&[case.clone()]).await;
        assert!(
            judger.questions.lock().unwrap().is_empty(),
            "only an explicit semantic criterion may spend a judge call or product session"
        );
        case.criteria.push(Criterion::HardJudger {
            question: "Judge the response to each user request".into(),
            threshold: 1.0,
            model: None,
        });
        let report = runner.run_all(&[case.clone()]).await;
        assert_eq!(report.runs[0].outcome.text, "step0\n\n6");
        case.steps.clear();
        let single = runner.run_all(&[case]).await;
        assert_eq!(single.runs[0].outcome.text, "step0");
        let states = judger.states.lock().unwrap();
        assert_eq!(states.len(), 2);
        let transcript: serde_json::Value =
            serde_json::from_str(states[0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(
            transcript["ordered_exchanges"][0]["user_prompt"],
            "What is 2+2? Answer with just the number."
        );
        assert_eq!(
            transcript["ordered_exchanges"][0]["assistant_response"],
            "step0"
        );
        assert_eq!(
            transcript["ordered_exchanges"][1]["user_prompt"],
            "Actually what is 2+2+2?"
        );
        assert_eq!(
            transcript["ordered_exchanges"][1]["assistant_response"],
            "6"
        );
        assert!(transcript.get("omitted_exchanges").is_none());
        let single: serde_json::Value =
            serde_json::from_str(states[1]["text"].as_str().unwrap()).unwrap();
        assert_eq!(single["ordered_exchanges"].as_array().unwrap().len(), 1);
        assert_eq!(
            single["ordered_exchanges"][0]["user_prompt"],
            "What is 2+2? Answer with just the number."
        );
        assert_eq!(
            single["ordered_exchanges"][0]["assistant_response"],
            "step0"
        );
    }

    #[tokio::test]
    async fn auth_failure_warning_on_non_consecutive_failures() {
        let exec = FakeExecutor::new();
        // c0: auth fail, c1: pass, c2: auth fail → total=2, warning expected
        let auth_failure = || {
            RunOutcome::new("m")
                .with_exit_code(3)
                .with_stderr("Could not validate credentials")
        };
        exec.seed("c0", "m", auth_failure());
        exec.seed("c1", "m", outcome_ok("m", "ok", &[]));
        exec.seed("c2", "m", auth_failure());

        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let cfg = RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig {
                circuit_breaker_threshold: 10,
                ..Default::default()
            },
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let cases = vec![
            case_with("c0", vec![Criterion::ExitCode { code: 0 }]),
            case_with("c1", vec![]),
            case_with("c2", vec![Criterion::ExitCode { code: 0 }]),
        ];
        let report = runner.run_all(&cases).await;
        // c0 and c2 fail (auth), c1 passes
        assert_eq!(report.failed(), 2);
        assert_eq!(report.passed(), 1);
        // The warning was printed to stderr (we can't capture eprintln
        // easily, but the auth counter logic is exercised).
    }

    #[tokio::test]
    async fn parallel_execution_produces_sorted_results() {
        let exec = FakeExecutor::new();
        exec.seed("b", "m", outcome_ok("m", "b-text", &[]));
        exec.seed("a", "m", outcome_ok("m", "a-text", &[]));
        exec.seed("c", "m", outcome_ok("m", "c-text", &[]));

        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let cfg = RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig {
                parallel: 3,
                ..Default::default()
            },
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        let cases = vec![
            case_with("b", vec![]),
            case_with("a", vec![]),
            case_with("c", vec![]),
        ];
        let report = runner.run_all(&cases).await;
        assert_eq!(report.total(), 3);
        assert_eq!(report.passed(), 3);
        // Parallel path sorts by (case_name, model, run_index).
        let names: Vec<&str> = report.runs.iter().map(|r| r.case_name.as_str()).collect();
        assert_eq!(names, vec!["a", "b", "c"]);
    }

    #[tokio::test]
    async fn cancel_flag_stops_run_early() {
        let exec = FakeExecutor::new();
        for i in 0..5 {
            let name = format!("c{i}");
            exec.seed(&name, "m", outcome_ok("m", "text", &[]));
        }

        let cancel = Arc::new(AtomicBool::new(false));
        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let cfg = RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);

        // Use a custom executor that sets the cancel flag after the first case.
        struct CancelAfterFirst {
            inner: FakeExecutor,
            flag: Arc<AtomicBool>,
            call_count: AtomicUsize,
        }
        #[async_trait]
        impl CaseExecutor for CancelAfterFirst {
            async fn execute(&self, case: &Case, model: &str) -> RunOutcome {
                let n = self.call_count.fetch_add(1, Ordering::Relaxed);
                if n >= 1 {
                    // After the first case completes, set cancel flag.
                    self.flag.store(true, Ordering::Relaxed);
                }
                self.inner.execute(case, model).await
            }
            fn reproducer(&self, _case: &Case, _model: &str) -> String {
                String::new()
            }
        }

        let cancel_exec = CancelAfterFirst {
            inner: {
                let e = FakeExecutor::new();
                for i in 0..5 {
                    let name = format!("c{i}");
                    e.seed(&name, "m", outcome_ok("m", "text", &[]));
                }
                e
            },
            flag: cancel.clone(),
            call_count: AtomicUsize::new(0),
        };

        let runner = SuiteRunner {
            executor: &cancel_exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: Some(cancel),
        };
        let cases: Vec<Case> = (0..5)
            .map(|i| case_with(&format!("c{i}"), vec![]))
            .collect();
        let report = runner.run_all(&cases).await;
        // Cancellation stops execution, but planned work is represented by
        // explicit terminal rows instead of disappearing from the report.
        assert_eq!(report.total(), 5);
        assert_eq!(report.passed(), 2);
        assert_eq!(report.cancelled(), 3);
        assert!(report.runs[2..].iter().all(|r| r.is_cancelled()));
    }

    #[tokio::test]
    async fn parallel_cancel_does_not_launch_cases_that_are_still_queued() {
        struct SlowExecutor {
            calls: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl CaseExecutor for SlowExecutor {
            async fn execute(&self, _case: &Case, model: &str) -> RunOutcome {
                self.calls.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep(Duration::from_millis(80)).await;
                outcome_ok(model, "done", &[])
            }
        }

        let calls = Arc::new(AtomicUsize::new(0));
        let cancel = Arc::new(AtomicBool::new(false));
        let exec = SlowExecutor {
            calls: calls.clone(),
        };
        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: RunnerConfig::new(PathBuf::from("astra"))
                .with_fallback_models(vec!["m".into()]),
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig {
                parallel: 2,
                ..Default::default()
            },
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: Some(cancel.clone()),
        };
        let cases: Vec<Case> = (0..4)
            .map(|index| case_with(&format!("parallel-{index}"), vec![]))
            .collect();

        let mut run = Box::pin(runner.run_all(&cases));
        tokio::select! {
            report = &mut run => panic!("run completed before cancellation: {report:?}"),
            _ = tokio::time::sleep(Duration::from_millis(20)) => {}
        }
        cancel.store(true, Ordering::Relaxed);
        let report = run.await;

        assert_eq!(calls.load(Ordering::Relaxed), 2);
        assert_eq!(report.passed(), 2);
        assert_eq!(report.cancelled(), 2);
        assert!(
            report
                .runs
                .iter()
                .filter(|r| r.is_cancelled())
                .all(|r| { r.outcome.text.contains("cancelled") })
        );
    }

    #[tokio::test]
    async fn has_warnings_when_soft_criterion_fails() {
        let exec = FakeExecutor::new();
        // Outcome with 0 tokens — the TokensBetween criterion will fail.
        exec.seed("c1", "m", outcome_ok("m", "hello", &["Read"]));

        let judger = FixedJudger { score: 1.0 };
        let loader = NoopSessionLoader;
        let cfg = RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);
        let runner = SuiteRunner {
            executor: &exec,
            judger: &judger,
            session_loader: &loader,
            digest_collector: None,
            runner_cfg: cfg,
            no_judger: true,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        };
        // Hard criterion passes (ToolCalled "Read"), Soft criterion fails
        // (TokensBetween 100..500, but outcome has 0 tokens).
        let case = case_with(
            "c1",
            vec![
                Criterion::ToolCalled {
                    name: "Read".into(),
                },
                Criterion::TokensBetween { min: 100, max: 500 },
            ],
        );
        let report = runner.run_all(&[case]).await;
        assert!(
            report.runs[0].is_passed(),
            "case should PASS because Hard criterion passed"
        );
        assert!(
            report.runs[0].has_warnings,
            "case should have warnings because Soft criterion failed"
        );
    }

    #[tokio::test]
    async fn compaction_diagnostics_require_each_group_in_its_own_run() {
        use crate::session_capture::JournalEvent;
        use serde_json::json;
        let mut case = Case::from_path(
            &PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("cases/compaction/session_evidence.yaml"),
        )
        .unwrap();
        // This replay ends at the diagnostic groups, before the workspace handoff.
        assert!(case.setup_cmd.take().is_some());
        assert!(case.verify_cmd.take().is_some());
        assert!(case.teardown_cmd.is_none());
        case.steps.truncate(3);
        case.criteria
            .retain(|c| matches!(c, Criterion::JournalToolArgumentSet { .. }));
        for (groups, expected_steps, global_pass) in [
            (
                [vec![1, 2, 3, 4, 1], vec![5, 6, 7, 8], vec![9, 10, 11, 12]],
                [true; 3],
                true,
            ),
            (
                [vec![1, 2, 3, 4], vec![5, 6, 7, 8, 1], vec![9, 10, 11, 12]],
                [true; 3],
                true,
            ),
            (
                [vec![1, 2, 3, 4], vec![5, 6, 7, 8, 13], vec![9, 10, 11, 12]],
                [true; 3],
                false,
            ),
            (
                [(1..=12).collect(), vec![1], vec![1]],
                [true, false, false],
                true,
            ),
        ] {
            let exec = FakeExecutor::new();
            let root = outcome_ok("m", "SUBMITTED", &[]);
            let mut capture = SessionCapture {
                session_id: root.session_id.clone().unwrap(),
                journal_path: PathBuf::new(),
                events: vec![],
                skipped_lines: 0,
                dropped_lines: 0,
                integrity_errors: 0,
            };
            let turn = |id: &str, files: &[i32]| {
                let calls: Vec<_> = files
                    .iter()
                    .enumerate()
                    .map(|(n, file)| {
                        json!({
                            "tool_call_id": format!("{id}-{n}"),
                            "name": "read_file",
                            "disposition": "executed",
                            "ok": true,
                            "args_full": {"path": format!(".continuity/log{file}")}
                        })
                    })
                    .collect();
                JournalEvent {
                    event_type: "turn".into(),
                    raw: json!({
                        "type": "turn", "ts": "2099-01-01T00:00:00Z",
                        "metadata": {"run_id": id}, "tool_calls": calls,
                    }),
                }
            };
            capture
                .events
                .push(turn(root.run_id.as_deref().unwrap(), &[]));
            exec.seed(&case.name, "m", root);
            for (i, files) in groups.iter().enumerate() {
                let id = format!("read-{i}");
                capture.events.push(turn(&id, files));
                let mut outcome = outcome_ok("m", "CHECKED", &vec!["read_file"; files.len()]);
                outcome.run_id = Some(id);
                exec.seed(&format!("{}__step{i}", case.name), "m", outcome);
            }
            let loader = FixedSessionLoader { capture };
            let runner = semantic_runner(&exec, &FixedJudger { score: 1.0 }, &loader);
            let report = runner.run_all(std::slice::from_ref(&case)).await;
            let run = &report.runs[0];
            assert_eq!(
                run.steps.iter().map(|s| s.passed).collect::<Vec<_>>(),
                expected_steps
            );
            assert_eq!(run.criteria[0].passed, global_pass);
            let expected = global_pass && expected_steps.into_iter().all(|passed| passed);
            assert_eq!(run.is_passed(), expected, "{:?}", run.outcome.stderr);
            if expected {
                assert!(run.has_warnings);
            }
        }
    }

    #[tokio::test]
    async fn step_warnings_and_quality_scores_reach_text_and_eval_without_failing_case() {
        for (score, expected) in [(0.0, 70.0), (1.0, 100.0)] {
            let exec = FakeExecutor::new();
            exec.seed("mt", "m", outcome_ok("m", "turn0", &[]));
            exec.seed("mt__step0", "m", outcome_ok("m", "turn1", &[]));

            let judger = FixedJudger { score };
            let loader = NoopSessionLoader;
            let cfg =
                RunnerConfig::new(PathBuf::from("astra")).with_fallback_models(vec!["m".into()]);
            let runner = SuiteRunner {
                executor: &exec,
                judger: &judger,
                session_loader: &loader,
                digest_collector: None,
                runner_cfg: cfg,
                no_judger: false,
                session_mode: SessionCaptureMode::Never,
                suite_cfg: SuiteConfig::default(),
                dashboard_tx: None,
                run_id: String::new(),
                cancel_flag: None,
            };
            let mut case = case_with("mt", vec![]);
            case.steps = vec![crate::case::CaseStep {
                prompt: "follow up".into(),
                // Soft criterion that will fail (0 tokens not in 100..500).
                criteria: vec![
                    Criterion::TokensBetween { min: 100, max: 500 },
                    Criterion::Judger {
                        question: "Does the response explain the correction?".into(),
                        threshold: 0.8,
                        model: None,
                    },
                ],
                timeout_seconds: None,
            }];
            let report = runner.run_all(&[case]).await;
            let run = &report.runs[0];
            assert!(run.is_passed() && run.steps[0].passed && run.has_warnings);
            assert_eq!(run.steps[0].criteria[1].score, Some(score));
            assert_eq!(
                crate::eval::evaluate(&report).model_scores[0].dimensions[0].score,
                expected
            );
            for verbose in [false, true] {
                let text = crate::report::render(&report, crate::report::Format::Text, verbose);
                let (_, step) = text.split_once("step[0]").unwrap();
                assert!(step.contains("[WARN] terminal_reported_tokens="), "{text}");
                let marker = if score == 0.0 { "WARN" } else { " ok " };
                assert!(
                    step.contains(&format!("[{marker}] judger={score:.2}")),
                    "{text}"
                );
            }
        }
    }

    const SEMANTIC_SESSION_ID: &str = "550e8400-e29b-41d4-a716-446655440000";

    fn semantic_adoption() -> Criterion {
        Criterion::ExecutionChildResultsAdopted {
            children: vec![crate::criteria::ChildExecutionExpectation {
                expected_result: None,
                model: "test-model".into(),
                initial_thinking: None,
                answered_question: false,
                workspace_mutation: None,
                logical_rounds: None,
                slot_index: None,
            }],
            fanout_group: None,
        }
    }

    fn semantic_case(name: &str) -> Case {
        case_with(
            name,
            vec![
                semantic_adoption(),
                Criterion::HardJudger {
                    question: "Does the parent faithfully report the child result?".into(),
                    threshold: 1.0,
                    model: None,
                },
            ],
        )
    }

    fn bound_semantic_capture() -> crate::execution_capture::SessionExecutionCapture {
        let mut capture = crate::execution_capture::tests::capture();
        capture.session_id = SEMANTIC_SESSION_ID.into();
        capture.run_tree.session_id = SEMANTIC_SESSION_ID.into();
        capture.reflection.session_id = SEMANTIC_SESSION_ID.into();
        let transcript = capture.transcript.as_mut().expect("fixture transcript");
        transcript.session_id = SEMANTIC_SESSION_ID.into();
        for item in &mut transcript.items {
            item.session_id = SEMANTIC_SESSION_ID.into();
        }
        capture
    }

    fn semantic_outcome(
        capture: Option<crate::execution_capture::SessionExecutionCapture>,
    ) -> RunOutcome {
        let mut outcome = outcome_ok("m", "The child reported observed-value.", &[]);
        outcome.run_id = Some("root".into());
        if let Some(capture) = capture {
            let mut stream = crate::runner::StreamCapture::default();
            stream.session_id = Some(SEMANTIC_SESSION_ID.into());
            stream.root_run_id = Some("root".into());
            stream.identity_verified = true;
            stream.owner = Some(capture.owner.clone());
            stream.execution = Some(capture);
            outcome.stream_capture = Some(stream);
        }
        outcome
    }

    struct SemanticSessionLoader;
    impl SessionLoader for SemanticSessionLoader {
        fn load(&self, session_id: &str) -> Option<SessionCapture> {
            let mut trace = crate::execution_capture::tests::trace(&bound_semantic_capture());
            trace.session_id = session_id.into();
            trace.events.push(crate::session_capture::JournalEvent {
                event_type: "turn".into(),
                raw: serde_json::json!({"type":"turn", "turn":1,
                    "ts":chrono::Utc::now().to_rfc3339(), "metadata":{"run_id":"root"}}),
            });
            Some(trace)
        }
    }

    fn semantic_runner<'a>(
        executor: &'a dyn CaseExecutor,
        judger: &'a dyn Judger,
        loader: &'a dyn SessionLoader,
    ) -> SuiteRunner<'a> {
        SuiteRunner {
            executor,
            judger,
            session_loader: loader,
            digest_collector: None,
            runner_cfg: RunnerConfig::new(PathBuf::from("astra"))
                .with_fallback_models(vec!["m".into()]),
            no_judger: false,
            session_mode: SessionCaptureMode::Never,
            suite_cfg: SuiteConfig::default(),
            dashboard_tx: None,
            run_id: String::new(),
            cancel_flag: None,
        }
    }

    struct SemanticCaptureJudger {
        hits: AtomicUsize,
        child_bodies: std::sync::Mutex<Vec<String>>,
        accepted: bool,
    }

    impl SemanticCaptureJudger {
        fn new() -> Self {
            Self {
                hits: AtomicUsize::new(0),
                child_bodies: std::sync::Mutex::new(Vec::new()),
                accepted: true,
            }
        }
    }

    #[async_trait]
    impl Judger for SemanticCaptureJudger {
        async fn judge(
            &self,
            criterion: &Criterion,
            outcome: &RunOutcome,
            evidence: Option<&crate::judger::SemanticJudgerEvidence>,
        ) -> Result<JudgerResult, astra_core::ClassifiedError> {
            self.hits.fetch_add(1, Ordering::Relaxed);
            let evidence = evidence.expect("semantic evidence fixture");
            let request = crate::judger::build_judger_request(criterion, outcome, Some(evidence))
                .expect("valid request fixture");
            let body = request.state["verified_child_evidence"]["children"][0]["content"]
                .as_str()
                .expect("verified child body fixture");
            self.child_bodies
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .push(body.into());
            Ok(JudgerResult {
                assessment: JudgerAssessment::Acceptance(self.accepted),
                rationale: "affirmative semantic fixture".into(),
                full_rationale: "affirmative semantic fixture".into(),
                votes: Vec::new(),
            })
        }
    }

    #[tokio::test]
    async fn semantic_suite_passes_verified_child_body_to_required_judger() {
        let exec = FakeExecutor::new();
        exec.seed(
            "semantic-intact",
            "m",
            semantic_outcome(Some(bound_semantic_capture())),
        );
        let judger = SemanticCaptureJudger::new();
        let loader = SemanticSessionLoader;
        let runner = semantic_runner(&exec, &judger, &loader);

        let report = runner.run_all(&[semantic_case("semantic-intact")]).await;

        assert_eq!(report.runs[0].status, CaseRunStatus::Passed, "{report:?}");
        assert_eq!(judger.hits.load(Ordering::Relaxed), 1);
        let child_bodies = judger
            .child_bodies
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        assert_eq!(
            child_bodies.as_slice(),
            [String::from("observed-value")].as_slice()
        );
    }

    #[tokio::test]
    async fn semantic_suite_gates_judger_on_contradiction_or_missing_capture() {
        let mut contradiction = bound_semantic_capture();
        contradiction.reflection.graph_slice.nodes[0]
            .metadata
            .as_mut()
            .unwrap()["execution_spine"]["facts"][1]["children"][0]["result_sha256"] =
            "known-wrong-digest".into();

        for (name, capture, detail, unavailable) in [
            (
                "semantic-contradiction",
                Some(contradiction),
                "child execution or custody contradicted",
                false,
            ),
            (
                "semantic-missing-capture",
                None,
                "required judger unavailable",
                true,
            ),
        ] {
            let exec = FakeExecutor::new();
            exec.seed(name, "m", semantic_outcome(capture));
            let judger = SemanticCaptureJudger::new();
            let loader = SemanticSessionLoader;
            let runner = semantic_runner(&exec, &judger, &loader);

            let report = runner.run_all(&[semantic_case(name)]).await;

            assert!(!report.runs[0].is_passed(), "{name}: {report:?}");
            assert_eq!(judger.hits.load(Ordering::Relaxed), 0, "{name}");
            assert!(report.runs[0].criteria.iter().any(|result| {
                matches!(result.criterion, Criterion::HardJudger { .. })
                    && result.detail.contains(detail)
            }));
            if unavailable {
                assert_eq!(
                    report.runs[0].failure_class,
                    Some(FailureClass::InfraVerificationUnavailable),
                    "{name}"
                );
            }
        }
    }

    #[tokio::test]
    async fn semantic_retry_retains_the_only_execution_and_classifies_its_result() {
        futures::future::join_all(["success", "missing", "contradiction", "rejected"].map(
            |fault| async move {
                let mut first = RunOutcome::new("m")
                    .with_exit_code(1)
                    .with_final_state("interrupted")
                    .with_interruption_kind("rate_limited")
                    .with_stderr("HTTP 429; earlier diagnostic: 401 Unauthorized");
                first.prompt_tokens = 7;
                first.completion_tokens = 3;
                first.duration_ms = 11;
                let mut capture = bound_semantic_capture();
                if fault == "contradiction" {
                    capture.reflection.graph_slice.nodes[0]
                        .metadata
                        .as_mut()
                        .unwrap()["execution_spine"]["facts"][1]["children"][0]["result_sha256"] =
                        "wrong-digest".into();
                }
                let mut second = semantic_outcome((fault != "missing").then_some(capture));
                second.prompt_tokens = 13;
                second.completion_tokens = 5;
                second.duration_ms = 17;
                let exec = SequenceExecutor {
                    outcomes: std::sync::Mutex::new(vec![first, second]),
                    calls: AtomicUsize::new(0),
                };
                let mut judger = SemanticCaptureJudger::new();
                judger.accepted = fault != "rejected";
                let loader = SemanticSessionLoader;
                let mut runner = semantic_runner(&exec, &judger, &loader);
                runner.suite_cfg.retry_on_429 = true;
                let mut case = semantic_case("semantic-retry");
                case.criteria.push(Criterion::AllOf {
                    criteria: vec![Criterion::ExecutionChildCount { min: 1, max: 1 }],
                });
                let report = runner.run_all(&[case]).await;
                let run = &report.runs[0];
                assert_eq!(exec.calls.load(Ordering::Relaxed), 2, "{fault}");
                assert_eq!(run.attempts.len(), 2, "{fault}");
                assert_eq!(run.outcome.prompt_tokens, 20);
                assert_eq!(run.outcome.completion_tokens, 8);
                assert_eq!(run.outcome.duration_ms, 28);
                assert!(run.outcome.stderr.contains("401 Unauthorized"));
                assert!(run.outcome.explain_capture.is_none());
                assert_eq!(run.outcome.stream_capture.is_some(), fault != "missing");
                assert_eq!(
                    judger.hits.load(Ordering::Relaxed),
                    usize::from(matches!(fault, "success" | "rejected")),
                    "{fault}",
                );
                assert_eq!(run.is_passed(), fault == "success", "{fault}: {run:?}");
                let expected = match fault {
                    "missing" => Some(FailureClass::InfraVerificationUnavailable),
                    "contradiction" => Some(FailureClass::BehaviorContractViolation),
                    "rejected" => Some(FailureClass::ModelQualityLow),
                    _ => None,
                };
                assert_eq!(run.failure_class, expected, "{fault}: {run:?}");
                if fault == "success" {
                    assert!(run.criteria.iter().all(|criterion| criterion.passed));
                    assert_eq!(*judger.child_bodies.lock().unwrap(), ["observed-value"]);
                }
            },
        ))
        .await;
    }

    #[tokio::test]
    async fn semantic_suite_rejects_programmatic_invalid_criterion_before_execution() {
        let exec = FakeExecutor::new();
        let judger = SemanticCaptureJudger::new();
        let loader = NoopSessionLoader;
        let runner = semantic_runner(&exec, &judger, &loader);
        let case = case_with("semantic-invalid", vec![semantic_adoption()]);
        let mut step_case = semantic_case("semantic-step-invalid");
        let step_criteria = std::mem::take(&mut step_case.criteria);
        step_case.criteria = vec![Criterion::TextContains {
            needle: "answer".into(),
        }];
        step_case.steps = vec![crate::case::CaseStep {
            prompt: "follow up".into(),
            criteria: step_criteria,
            timeout_seconds: None,
        }];
        let mut nested_step_case = step_case.clone();
        nested_step_case.name = "semantic-nested-step-invalid".into();
        let nested_adoption = nested_step_case.steps[0].criteria[0].clone();
        nested_step_case.steps[0].criteria[0] = Criterion::AnyOf {
            criteria: vec![nested_adoption],
        };

        let report = runner.run_all(&[case, step_case, nested_step_case]).await;

        assert_eq!(report.runs.len(), 3);
        assert!(
            report
                .runs
                .iter()
                .all(|run| run.status == CaseRunStatus::Unavailable)
        );
        assert!(exec.calls.lock().unwrap().is_empty());
        assert_eq!(judger.hits.load(Ordering::Relaxed), 0);
        assert!(
            report.runs[0].criteria[0]
                .detail
                .contains("top-level HardJudger companion")
        );
        assert!(
            report.runs[1].criteria[0]
                .detail
                .contains("steps[0] cannot contain semantic child adoption")
        );
        assert!(
            report.runs[2].criteria[0]
                .detail
                .contains("semantic child adoption cannot be nested under AnyOf or AllOf")
        );
    }
}
