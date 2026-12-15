//! `astra-test` — CLI entrypoint. Parse args, run preflight, hand off
//! to [`astra_test_harness::suite::SuiteRunner`].

use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::Parser;

use astra_test_harness::case::{Case, expand_prompt_variants, matches_filter};
use astra_test_harness::criteria::{Criterion, requires_session_capture};
use astra_test_harness::digest::AstraCliDigestCollector;
use astra_test_harness::exec::AstraCliExecutor;
use astra_test_harness::judger::{
    AstraCliJudger, ExternalCmdJudger, Judger, JudgerConfig, QuorumAgg, QuorumJudger,
    warn_if_same_family,
};
use astra_test_harness::preflight::{run_preflight, validate_revision_bound_cases};
use astra_test_harness::report::{Format, render};
use astra_test_harness::runner::{RunnerConfig, resolve_models, resolve_runner_profile_owner};
use astra_test_harness::suite::{
    ScopedDiskSessionLoader, SessionCaptureMode, SuiteConfig, SuiteRunner,
};

#[derive(Debug, Parser)]
#[command(
    name = "astra-test",
    about = "Declarative CLI test harness for astra: cases × models × agent judger."
)]
struct Args {
    /// Directory containing case YAML files.
    /// Optional when --live-dashboard is used (auto-detected).
    #[arg(long, value_name = "DIR")]
    suite: Option<PathBuf>,

    /// Validate product capability coverage against shipped model probes and exit.
    #[arg(long)]
    audit_capabilities: bool,

    /// Run only model probes declared by the product capability matrix.
    #[arg(long)]
    capability_probes: bool,

    /// Expand meaning-preserving user-turn rewrites and run every rewrite
    /// against the canonical journey's exact same typed criteria.
    #[arg(long)]
    prompt_variants: bool,

    /// Comma-separated fallback model list.
    #[arg(long, value_name = "CSV", default_value = "")]
    models: String,

    /// Path to the astra binary.
    #[arg(long, value_name = "PATH")]
    astra_bin: Option<PathBuf>,

    /// Working directory for each subprocess.
    #[arg(long, value_name = "DIR")]
    working_dir: Option<PathBuf>,

    /// Filter cases by name (glob pattern, e.g. "fork_*" or "hello*").
    #[arg(long, value_name = "PATTERN")]
    filter: Option<String>,

    /// Override all case-level `models:` fields with this model.
    /// Forces every case to run against exactly this one model.
    #[arg(long, value_name = "MODEL")]
    force_model: Option<String>,

    /// Parallel execution concurrency. Default 1 (serial).
    #[arg(long, default_value_t = 1)]
    parallel: usize,

    /// Run each (case, model) pair N times to detect flaky behavior.
    /// Report shows pass rate per case.
    #[arg(long, default_value_t = 1)]
    runs: u32,

    /// Circuit breaker: abort after N consecutive infra failures.
    #[arg(long, default_value_t = 3)]
    circuit_breaker: usize,

    /// Model for judger scoring.
    #[arg(long, value_name = "MODEL", default_value = "claude-sonnet-4-6")]
    judger_model: String,

    /// Provider deadline for the built-in judge (1–120 seconds); process
    /// timeout for --judger-cmd, which retains its external command contract.
    #[arg(long, default_value_t = 120)]
    judger_timeout: u64,

    /// Run the judger N times and aggregate.
    #[arg(long, value_name = "N", default_value_t = 1)]
    judger_n: u32,

    /// Aggregation for --judger-n.
    #[arg(long, value_name = "AGG", default_value = "median")]
    judger_agg: String,

    /// Output format: text or json.
    #[arg(long, default_value = "text")]
    format: String,

    /// Print full stderr/text on every case.
    #[arg(long)]
    verbose: bool,

    /// Skip the LLM judger step entirely.
    #[arg(long)]
    no_judger: bool,

    /// Force-load session journals for every case.
    #[arg(long)]
    capture_session: bool,

    /// Disable on-FAIL journal digest.
    #[arg(long)]
    no_digest_on_fail: bool,

    /// Timeout for digest subprocess.
    #[arg(long, default_value_t = 15)]
    digest_timeout: u64,

    /// Skip pre-flight checks.
    #[arg(long)]
    skip_preflight: bool,

    /// Retry rate-limited (429) cases once after backoff.
    #[arg(long)]
    retry_on_429: bool,

    /// External judger command. Receives {question, outcome} JSON on
    /// stdin, returns {score, rationale} JSON on stdout.
    /// Overrides --judger-model when set.
    #[arg(long, value_name = "CMD")]
    judger_cmd: Option<String>,

    /// External executor command. Receives case JSON on stdin,
    /// returns RunOutcome JSON on stdout. Overrides built-in astra executor.
    #[arg(long, value_name = "CMD")]
    executor_cmd: Option<String>,

    /// Directory to persist per-case artifacts (stdout, stderr, report, digest).
    /// Layout: <dir>/<case>/<model>/<run_index>/
    #[arg(long, value_name = "DIR")]
    artifacts_dir: Option<PathBuf>,

    /// Profile name for astra credentials. When preflight auto-registers
    /// it writes to "harness-auto" by default; this flag lets you pick
    /// a different profile to avoid clobbering active user credentials.
    #[arg(long, value_name = "PROFILE")]
    profile: Option<String>,

    /// Register a dedicated account on a disposable server for memory-writing cases.
    #[arg(long, conflicts_with_all = ["profile", "skip_preflight", "executor_cmd"])]
    fresh_owner: bool,

    /// Run an LLM-powered post-run summary analyzing cross-model
    /// performance, capability gaps, and efficiency patterns.
    /// Uses the judger model by default; override with --summarize-model.
    #[arg(long)]
    summarize: bool,

    /// Model to use for the post-run summary. Implies --summarize.
    #[arg(long, value_name = "MODEL")]
    summarize_model: Option<String>,

    /// Timeout for the summarizer LLM call in seconds.
    #[arg(long, default_value_t = 180)]
    summarize_timeout: u64,

    /// Save the full JSON report to a file for post-run introspection
    /// by AI agents or dashboards.
    #[arg(long, value_name = "PATH")]
    report_file: Option<PathBuf>,

    /// Write secret-free lifecycle/results JSONL incrementally, including on interruption.
    #[arg(long, value_name = "PATH", conflicts_with = "live_dashboard")]
    progress_file: Option<PathBuf>,

    /// Save the structured evaluation report (capability scores, runtime
    /// health, efficiency metrics) to a JSON file.
    #[arg(long, value_name = "PATH")]
    eval_file: Option<PathBuf>,

    /// Start a live dashboard server for real-time test visualization.
    /// Opens http://localhost:PORT (default 9100) in your browser.
    #[arg(long, value_name = "PORT", default_missing_value = "9100", num_args = 0..=1)]
    live_dashboard: Option<u16>,
}

fn collect_judger_models(
    criteria: &[Criterion],
    default_model: &str,
    include_advisory: bool,
    models: &mut Vec<String>,
) {
    for criterion in criteria {
        match criterion {
            Criterion::Judger { model, .. } if include_advisory => {
                models.push(model.as_deref().unwrap_or(default_model).to_string());
            }
            Criterion::HardJudger { model, .. } => {
                models.push(model.as_deref().unwrap_or(default_model).to_string());
            }
            Criterion::AnyOf { criteria } | Criterion::AllOf { criteria } => {
                collect_judger_models(criteria, default_model, include_advisory, models);
            }
            _ => {}
        }
    }
}

fn collect_preflight_models(
    cases: &[Case],
    fallback: &[String],
    judge: &str,
    include_advisory: bool,
) -> Vec<String> {
    let mut models = Vec::new();
    for case in cases {
        models.extend(case.models.as_deref().unwrap_or(fallback).iter().cloned());
        models.extend(case.required_models.iter().cloned());
        collect_judger_models(&case.criteria, judge, include_advisory, &mut models);
        for step in &case.steps {
            collect_judger_models(&step.criteria, judge, include_advisory, &mut models);
        }
    }
    models.sort();
    models.dedup();
    models
}

fn resolve_suite_dir(explicit: &std::path::Path, astra_bin: &std::path::Path) -> PathBuf {
    if !explicit.as_os_str().is_empty() && explicit.is_dir() {
        return std::fs::canonicalize(explicit).unwrap_or_else(|_| explicit.to_path_buf());
    }
    let astra_abs = std::fs::canonicalize(astra_bin).unwrap_or_else(|_| astra_bin.to_path_buf());
    // Walk up from the astra binary to find the repo root containing the cases dir.
    // Binary is at <repo>/target/{debug,release}/astra, so check each ancestor.
    let mut dir = astra_abs.as_path();
    while let Some(parent) = dir.parent() {
        let candidate = parent.join("crates/astra-test-harness/cases");
        if candidate.is_dir() {
            return candidate;
        }
        // Also check if parent IS the rust/ dir (cwd might be there).
        let candidate2 = parent.join("crates/astra-test-harness/cases");
        if candidate2.is_dir() {
            return candidate2;
        }
        dir = parent;
    }
    // Fallback: try relative to cwd.
    if let Ok(cwd) = std::env::current_dir() {
        for suffix in [
            "crates/astra-test-harness/cases",
            "crates/astra-test-harness/cases",
        ] {
            let candidate = cwd.join(suffix);
            if candidate.is_dir() {
                return candidate;
            }
        }
    }
    PathBuf::from("crates/astra-test-harness/cases")
}

fn find_on_path(name: &str) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        if dir.as_os_str().is_empty() {
            continue;
        }
        let candidate = dir.join(name);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

fn newer_workspace_binary(a: PathBuf, b: PathBuf) -> PathBuf {
    let a_mtime = std::fs::metadata(&a).and_then(|m| m.modified()).ok();
    let b_mtime = std::fs::metadata(&b).and_then(|m| m.modified()).ok();
    match (a_mtime, b_mtime) {
        (Some(a_time), Some(b_time)) if b_time > a_time => b,
        _ => a,
    }
}

fn resolve_workspace_astra_bin(ancestor: &std::path::Path) -> Option<PathBuf> {
    let debug = ancestor.join("target/debug/astra");
    let release = ancestor.join("target/release/astra");
    match (debug.is_file(), release.is_file()) {
        (true, true) => Some(newer_workspace_binary(debug, release)),
        (true, false) => Some(debug),
        (false, true) => Some(release),
        (false, false) => None,
    }
}

fn resolve_astra_bin(explicit: Option<PathBuf>) -> Result<PathBuf> {
    if let Some(p) = explicit {
        if !p.is_file() {
            anyhow::bail!(
                "--astra-bin {:?} does not exist or is not a file",
                p.display()
            );
        }
        return Ok(p);
    }
    if let Ok(env_path) = std::env::var("ASTRA_BIN")
        && !env_path.trim().is_empty()
    {
        let p = PathBuf::from(env_path);
        if p.is_file() {
            eprintln!(
                "[astra-test] using astra bin from ASTRA_BIN: {}",
                p.display()
            );
            return Ok(p);
        }
    }
    if let Some(found) = find_on_path("astra") {
        eprintln!(
            "[astra-test] using astra bin from PATH: {}",
            found.display()
        );
        return Ok(found);
    }
    let cwd = std::env::current_dir().map_err(|e| anyhow::anyhow!("cwd: {e}"))?;
    for ancestor in cwd.ancestors() {
        if let Some(candidate) = resolve_workspace_astra_bin(ancestor) {
            eprintln!(
                "[astra-test] using astra bin from workspace: {}",
                candidate.display()
            );
            return Ok(candidate);
        }
    }
    anyhow::bail!(
        "could not locate the astra binary. Tried: --astra-bin flag, \
         ASTRA_BIN env var, `astra` on PATH, and target/{{debug,release}}/astra \
         relative to any ancestor of {}",
        cwd.display()
    )
}

fn main() -> Result<()> {
    if astra_build_info::write_json_if_requested()
        .map_err(|error| anyhow::anyhow!("build identity: {error}"))?
    {
        return Ok(());
    }
    let args = Args::parse();
    initialize_execution_environment()?;
    // Registration selects a new current profile. Keep it out of the caller's
    // credential store, including the admin profile used to seed live CI.
    let credentials = args.fresh_owner.then(tempfile::tempdir).transpose()?;
    if let Some(dir) = &credentials {
        // SAFETY: the runtime and worker threads have not been started.
        unsafe { std::env::set_var("ASTRA_CLI_CREDENTIALS_DIR", dir.path()) };
    }
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?
        .block_on(run(args))
}

fn initialize_execution_environment() -> Result<()> {
    use astra_core::config::{
        ASTRA_CONFIG_SOURCE_ENV, ASTRA_CONFIG_SOURCE_EXPLICIT_ENV, explicit_env_config_requested,
    };
    if !explicit_env_config_requested()? {
        dotenvy::dotenv().ok();
    }
    // Validate again: the startup dotenv may itself select a source.
    explicit_env_config_requested()?;
    if std::env::var_os("ASTRA_EXPECTED_BUILD_GIT_SHA").is_some() {
        // SAFETY: startup runs before application threads are created. Tests
        // exercise this only in an isolated subprocess with one selected test.
        unsafe { std::env::set_var(ASTRA_CONFIG_SOURCE_ENV, ASTRA_CONFIG_SOURCE_EXPLICIT_ENV) };
    }
    Ok(())
}

async fn wait_for_suite_interrupt() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}

async fn run(args: Args) -> Result<()> {
    let progress_file = args
        .progress_file
        .as_ref()
        .map(|path| {
            std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(path)
        })
        .transpose()
        .context("create fresh harness progress file")?;
    if args.skip_preflight && std::env::var_os("ASTRA_EXPECTED_BUILD_GIT_SHA").is_some() {
        anyhow::bail!("--skip-preflight cannot bypass ASTRA_EXPECTED_BUILD_GIT_SHA verification");
    }
    if std::env::var_os("ASTRA_EXPECTED_BUILD_GIT_SHA").is_some()
        && (args.live_dashboard.is_some() || args.executor_cmd.is_some())
    {
        anyhow::bail!(
            "revision verification requires the built-in CLI executor without --live-dashboard"
        );
    }
    if !args.no_judger && args.judger_cmd.is_none() {
        astra_test_harness::judger::validate_builtin_judger_timeout(args.judger_timeout)
            .map_err(anyhow::Error::msg)?;
    }

    if args.audit_capabilities {
        let suite_path = args
            .suite
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("--suite is required with --audit-capabilities"))?;
        let cases = Case::load_dir(suite_path)
            .with_context(|| format!("load cases from {}", suite_path.display()))?;
        let coverage =
            astra_test_harness::capability_coverage::validate_capability_coverage(&cases)
                .map_err(|issues| anyhow::anyhow!(issues.join("\n")))?;
        println!(
            "capability coverage: {} product capabilities, {} model probes, {} deterministic-only boundaries",
            coverage.product_capabilities,
            coverage.model_probes.len(),
            coverage.deterministic_only,
        );
        for probe in coverage.model_probes {
            println!("model-probe: {probe}");
        }
        return Ok(());
    }

    // All consumers must execute the same artifact, even after changing CWD.
    let astra_bin = std::fs::canonicalize(resolve_astra_bin(args.astra_bin.clone())?)
        .context("resolve absolute astra binary path")?;

    // ── Dashboard-only mode ─────────────────────────────────────────
    // When --live-dashboard is passed without a full CLI run config,
    // start the dashboard server and let the user configure everything
    // from the web UI.
    if let Some(port) = args.live_dashboard {
        let suite_dir = resolve_suite_dir(args.suite.as_deref().unwrap_or("".as_ref()), &astra_bin);
        let fallback_models: Vec<String> = args
            .models
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        let dashboard_config = astra_test_harness::dashboard::DashboardConfig {
            suite_dir,
            astra_bin,
            available_models: fallback_models,
            judger_model: args.judger_model.clone(),
        };
        let server = astra_test_harness::dashboard::DashboardServer::new(dashboard_config);
        eprintln!("[astra-test] starting dashboard at http://localhost:{port}");
        eprintln!("[astra-test] open in your browser — configure and run from there.");
        eprintln!("[astra-test] press Ctrl-C to stop.");
        server.start(port).await?;
        return Ok(());
    }

    // ── Normal CLI mode ─────────────────────────────────────────────
    let suite_path = args.suite.as_ref().ok_or_else(|| {
        anyhow::anyhow!(
            "--suite is required in CLI mode. Use --live-dashboard for the web console."
        )
    })?;
    let mut cases = Case::load_dir(suite_path)
        .with_context(|| format!("load cases from {}", suite_path.display()))?;
    if cases.is_empty() {
        anyhow::bail!("no cases found in {}", suite_path.display());
    }

    if args.capability_probes {
        let coverage =
            astra_test_harness::capability_coverage::retain_model_probe_cases(&mut cases)
                .map_err(|issues| anyhow::anyhow!(issues.join("\n")))?;
        eprintln!(
            "[astra-test] selected {} model probes for {} product capabilities; {} boundaries remain deterministic-only",
            coverage.model_probes.len(),
            coverage.product_capabilities,
            coverage.deterministic_only,
        );
    }

    if args.prompt_variants {
        let added = expand_prompt_variants(&mut cases).map_err(anyhow::Error::msg)?;
        eprintln!(
            "[astra-test] expanded {added} prompt variants into {} total cases; equivalence-class weights preserved",
            cases.len()
        );
    }

    // Apply --filter
    if let Some(ref pattern) = args.filter {
        cases.retain(|c| matches_filter(&c.name, pattern));
        if cases.is_empty() {
            anyhow::bail!("no cases match filter {:?}", pattern);
        }
        eprintln!("[astra-test] filter matched {} case(s)", cases.len());
    }

    if args.fresh_owner || std::env::var_os("ASTRA_EXPECTED_BUILD_GIT_SHA").is_some() {
        validate_revision_bound_cases(&cases)?;
    }

    // Apply --force-model: override case-level models
    if let Some(ref forced) = args.force_model {
        for case in &mut cases {
            case.models = Some(vec![forced.clone()]);
        }
    }

    let fallback_models: Vec<String> = args
        .models
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    let mut runner_cfg = RunnerConfig::new(astra_bin.clone())
        .with_fallback_models(fallback_models.clone())
        .with_required_memoria_subsystem_health();
    let mut runner_profile = args.profile.clone();
    let memory_cleanup = cases.iter().any(|case| case.cleanup_memory_records);
    if !args.skip_preflight || args.fresh_owner || memory_cleanup {
        let preflight_models = collect_preflight_models(
            &cases,
            &fallback_models,
            &args.judger_model,
            !args.no_judger,
        );
        let require_memoria = cases.iter().any(Case::requires_memoria);
        let preflight = async {
            if args.fresh_owner {
                runner_cfg.register_fresh_owner().await?;
                runner_profile = runner_cfg.profile.clone();
            } else if memory_cleanup {
                return Err(astra_test_harness::preflight::PreflightError::AuthFailed {
                    detail: "memory-writing cases require --fresh-owner on a disposable server"
                        .into(),
                });
            }
            if args.skip_preflight {
                return Ok(runner_profile.clone());
            }
            run_preflight(
                &astra_bin,
                &preflight_models,
                runner_profile.as_deref(),
                (!args.fresh_owner).then_some(args.profile.as_deref().unwrap_or("harness-auto")),
                require_memoria,
            )
            .await
        }
        .await;
        if (!args.skip_preflight || preflight.is_err())
            && let Err(error) = astra_test_harness::preflight::write_preflight_result(
                args.report_file.as_deref(),
                &preflight_models,
                &preflight,
            )
        {
            eprintln!("[astra-test] WARNING: could not persist safe preflight facts: {error}");
        }
        runner_profile = preflight
            .map_err(|error| anyhow::anyhow!("pre-flight check failed: {error}"))?
            .or(runner_profile);
    }

    let runner_identity =
        resolve_runner_profile_owner(runner_profile.as_deref()).map_err(anyhow::Error::msg)?;
    astra_services::configure_local_owner_scope(runner_identity.local_owner_scope.clone());
    if args.fresh_owner {
        anyhow::ensure!(
            runner_cfg.profile == runner_profile
                && runner_cfg.artifact_owner_scopes == runner_identity.artifact_owner_scopes,
            "fresh owner changed during preflight"
        );
    }
    runner_profile = Some(runner_identity.profile_name);

    let cancel_flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    runner_cfg.cancel_flag = Some(cancel_flag.clone());
    runner_cfg.working_dir = args.working_dir.clone();
    runner_cfg.profile = runner_profile.clone();
    runner_cfg.artifact_owner_scopes = runner_identity.artifact_owner_scopes.clone();
    runner_cfg.cleanup_created_sessions = true;
    runner_cfg.artifacts_dir = args.artifacts_dir.clone();

    let judger_cfg = JudgerConfig {
        astra_bin: astra_bin.clone(),
        profile: runner_profile.clone(),
        default_model: args.judger_model.clone(),
        timeout_seconds: args.judger_timeout,
    };

    let executor: Box<dyn astra_test_harness::exec::CaseExecutor> =
        if let Some(ref cmd) = args.executor_cmd {
            Box::new(astra_test_harness::exec::ExternalCmdExecutor::new(
                cmd.clone(),
                180,
            ))
        } else {
            Box::new(AstraCliExecutor::new(runner_cfg.clone()))
        };
    let cli_judger = AstraCliJudger::new(judger_cfg);
    let quorum_agg: QuorumAgg = args
        .judger_agg
        .parse()
        .map_err(|e: String| anyhow::anyhow!(e))?;
    let judger: Box<dyn Judger> = if let Some(ref cmd) = args.judger_cmd {
        Box::new(ExternalCmdJudger::new(cmd.clone(), args.judger_timeout))
    } else if args.judger_n > 1 {
        Box::new(QuorumJudger::new(cli_judger, args.judger_n, quorum_agg))
    } else {
        Box::new(cli_judger)
    };

    let mut configured_judger_models = Vec::new();
    for case in &cases {
        collect_judger_models(
            &case.criteria,
            &args.judger_model,
            !args.no_judger,
            &mut configured_judger_models,
        );
        for step in &case.steps {
            collect_judger_models(
                &step.criteria,
                &args.judger_model,
                !args.no_judger,
                &mut configured_judger_models,
            );
        }
    }
    configured_judger_models.sort();
    configured_judger_models.dedup();
    if !configured_judger_models.is_empty() {
        let mut tested: Vec<String> = Vec::new();
        for c in &cases {
            if let Ok(ms) = resolve_models(c, &runner_cfg) {
                tested.extend(ms);
            }
        }
        tested.sort();
        tested.dedup();
        for judger_model in configured_judger_models {
            warn_if_same_family(&judger_model, &tested);
        }
    }

    let session_loader =
        ScopedDiskSessionLoader::new(runner_identity.artifact_owner_scopes.clone());
    let needs_session_capture = cases
        .iter()
        .any(|case| requires_session_capture(&case.criteria));
    let session_mode = if args.capture_session || args.verbose || needs_session_capture {
        SessionCaptureMode::Always
    } else {
        SessionCaptureMode::OnDebugLog
    };

    let digest = AstraCliDigestCollector::new(astra_bin.clone())
        .with_timeout(args.digest_timeout)
        .with_profile(runner_profile.clone());
    let digest_collector: Option<&dyn astra_test_harness::digest::DigestCollector> =
        if args.no_digest_on_fail {
            None
        } else {
            Some(&digest)
        };

    let suite_cfg = SuiteConfig {
        parallel: args.parallel.max(1),
        circuit_breaker_threshold: args.circuit_breaker,
        retry_on_429: args.retry_on_429,
        runs: args.runs.max(1),
    };

    let (progress_tx, progress_task) = if let Some(file) = progress_file {
        let (tx, rx) = tokio::sync::broadcast::channel(4096);
        let task = tokio::spawn(astra_test_harness::progress::observe(
            file,
            rx,
            cancel_flag.clone(),
        ));
        (Some(tx), Some(task))
    } else {
        (None, None)
    };
    let runner = SuiteRunner {
        executor: executor.as_ref(),
        judger: judger.as_ref(),
        session_loader: &session_loader,
        digest_collector,
        runner_cfg,
        no_judger: args.no_judger,
        session_mode,
        suite_cfg,
        dashboard_tx: progress_tx.clone(),
        run_id: String::from("cli"),
        cancel_flag: Some(cancel_flag.clone()),
    };

    // Register only for the suite: preflight retains its normal signal
    // behavior, while an active case gets time to kill its process group and
    // settle the exact observed Session before this process exits.
    let interrupt_task = tokio::spawn(async move {
        if wait_for_suite_interrupt().await.is_ok() {
            eprintln!(
                "[astra-test] interrupt received; cancelling active case and settling its session"
            );
            cancel_flag.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    });
    tokio::task::yield_now().await;
    let suite = std::sync::Arc::new(runner.run_all(&cases).await);
    interrupt_task.abort();
    if let Some(tx) = progress_tx {
        let _ = tx.send(
            astra_test_harness::dashboard::DashboardEvent::SuiteCompleted {
                run_id: "cli".into(),
                report: suite.clone(),
                sequence: astra_test_harness::dashboard::next_dashboard_event_sequence(),
            },
        );
    }
    if let Some(task) = progress_task {
        task.await.context("join harness progress observer")??;
    }

    // Persist artifacts if requested.
    if let Some(ref dir) = args.artifacts_dir {
        for run in &suite.runs {
            if let Err(e) = astra_test_harness::artifacts::persist_artifacts(dir, run) {
                eprintln!(
                    "[astra-test] WARNING: failed to write artifacts for {} × {}: {e}",
                    run.case_name, run.model
                );
            }
        }
    }

    let fmt: Format = args
        .format
        .parse()
        .map_err(|e: String| anyhow::anyhow!(e))?;
    println!("{}", render(&suite, fmt, args.verbose));

    // Save JSON report for post-run introspection.
    if let Some(ref path) = args.report_file {
        let json = astra_test_harness::report::render(
            &suite,
            astra_test_harness::report::Format::Json,
            false,
        );
        if let Err(e) = std::fs::write(path, &json) {
            eprintln!(
                "[astra-test] WARNING: failed to write report to {}: {e}",
                path.display()
            );
        } else {
            eprintln!(
                "[astra-test] report saved to {} ({} bytes)",
                path.display(),
                json.len()
            );
        }
    }

    // Save structured evaluation report.
    if let Some(ref path) = args.eval_file {
        let eval = astra_test_harness::eval::evaluate(&suite);
        let json = serde_json::to_string_pretty(&eval).unwrap_or_default();
        if let Err(e) = std::fs::write(path, &json) {
            eprintln!(
                "[astra-test] WARNING: failed to write eval to {}: {e}",
                path.display()
            );
        } else {
            eprintln!(
                "[astra-test] eval saved to {} (overall={:.0})",
                path.display(),
                eval.overall_score
            );
        }
    }

    // Optional LLM summary.
    let want_summary = args.summarize || args.summarize_model.is_some();
    if want_summary {
        let summary_model = args
            .summarize_model
            .as_deref()
            .unwrap_or(&args.judger_model);
        eprintln!("[astra-test] generating LLM summary (model={summary_model})...");
        match astra_test_harness::summarizer::summarize(
            &astra_bin,
            runner_profile.as_deref(),
            summary_model,
            &suite,
            args.summarize_timeout,
        )
        .await
        {
            Ok(text) => {
                println!("\n=== LLM summary ===\n{text}\n");
            }
            Err(e) => {
                eprintln!("[astra-test] WARNING: summarizer failed: {e}");
            }
        }
    }

    if suite.non_passed() > 0 {
        std::process::exit(1);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    #[tokio::test]
    async fn cli_progress_drains_before_nonzero_exit_without_a_provider() {
        use clap::Parser;
        const CHILD: &str = "ASTRA_PROGRESS_CLI_CHILD";
        if let Ok(mode) = std::env::var(CHILD) {
            let root = std::path::PathBuf::from(std::env::var("ASTRA_PROGRESS_CLI_ROOT").unwrap());
            let _guard = astra_credentials::set_test_credentials_dir(root.join("credentials"));
            astra_credentials::CredentialStore::new()
                .mutate(|credentials| {
                    credentials.current_profile = Some("progress".into());
                    credentials.profiles.insert(
                        "progress".into(),
                        astra_credentials::Profile {
                            account_id: Some("account-progress".into()),
                            ..Default::default()
                        },
                    );
                })
                .unwrap();
            let args = super::Args::parse_from([
                "astra-test",
                "--suite",
                root.to_str().unwrap(),
                "--astra-bin",
                "/usr/bin/true",
                "--models",
                if mode == "unavailable" { "" } else { "m" },
                "--skip-preflight",
                "--no-judger",
                "--no-digest-on-fail",
                "--executor-cmd",
                "printf '{}'; exit 42",
                "--progress-file",
                root.join("progress.jsonl").to_str().unwrap(),
            ]);
            super::run(args).await.unwrap();
            panic!("nonpassing suite must exit nonzero");
        }
        for mode in ["unavailable", "failed"] {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(
                dir.path().join("case.yaml"),
                "name: cli-case\nprompt: private-sentinel\n",
            )
            .unwrap();
            let result = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "tests::cli_progress_drains_before_nonzero_exit_without_a_provider",
                    "--test-threads=1",
                ])
                .env(CHILD, mode)
                .env("ASTRA_PROGRESS_CLI_ROOT", dir.path())
                .env("ASTRA_CONFIG_SOURCE", "explicit-env")
                .env_remove("ASTRA_EXPECTED_BUILD_GIT_SHA")
                .output()
                .unwrap();
            assert_eq!(result.status.code(), Some(1), "{result:?}");
            let lines = std::fs::read_to_string(dir.path().join("progress.jsonl")).unwrap();
            assert!(!lines.contains("private-sentinel"));
            let events: Vec<serde_json::Value> = lines
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert_eq!(events.last().unwrap()["type"], "suite_completed");
            let row = events
                .iter()
                .find(|e| e["type"] == "case_completed")
                .unwrap();
            assert_eq!(row["row"]["status"], mode);
        }
    }

    #[test]
    fn selected_case_prerequisites_survive_forced_parent_and_include_fallback() {
        let suite = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("cases");
        let mut child = astra_test_harness::case::Case::from_path(
            &suite.join("multi_turn_delegation_followup.yaml"),
        )
        .unwrap();
        child.models = Some(vec!["glm-5.3".into()]);
        assert!(child.required_models.is_empty());
        assert_eq!(
            super::collect_preflight_models(std::slice::from_ref(&child), &[], "glm-5.3", true),
            ["glm-5.3"]
        );
        // A genuinely cross-model case still keeps its explicit prerequisites.
        child.required_models = vec!["glm-5.2".into()];
        let smoke =
            astra_test_harness::case::Case::from_path(&suite.join("hello_text_contains.yaml"))
                .unwrap();
        let fallback = vec!["fallback-parent".into()];
        assert_eq!(
            super::collect_preflight_models(&[child, smoke.clone()], &fallback, "glm-5.3", true),
            ["fallback-parent", "glm-5.2", "glm-5.3"]
        );
        // Filtering happens before collection: unrelated cases cannot require
        // the child model, and an advisory-off run cannot omit hard prerequisites.
        assert_eq!(
            super::collect_preflight_models(&[smoke], &fallback, "glm-5.3", false),
            ["fallback-parent"]
        );
    }

    use super::resolve_workspace_astra_bin;
    use astra_test_harness::runner::resolve_runner_profile_owner;
    use std::fs;
    use std::time::Duration;

    #[test]
    fn revision_environment_is_inherited_without_loading_case_dotenv() {
        const CHILD: &str = "ASTRA_TEST_REVISION_ENV_CHILD";
        match std::env::var(CHILD).as_deref() {
            Ok("case") => {
                // Exercise the actual shared configuration loader used by
                // CLI AppSettings, not a second implementation of dotenv.
                let _ = astra_core::AppSettings::from_env();
                assert!(std::env::var_os("ASTRA_API_URL").is_none());
                assert!(astra_core::config::explicit_env_config_requested().unwrap());
                return;
            }
            Ok("startup") => {
                super::initialize_execution_environment().unwrap();
                assert_eq!(
                    std::env::var_os("ASTRA_TRACE").is_some(),
                    std::env::var("ASTRA_TEST_LOAD_STARTUP_DOTENV").unwrap() == "true",
                );
                let status = std::process::Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "tests::revision_environment_is_inherited_without_loading_case_dotenv",
                        "--test-threads=1",
                    ])
                    .env(CHILD, "case")
                    .current_dir(std::env::var_os("ASTRA_TEST_CASE_DIRECTORY").unwrap())
                    .status()
                    .unwrap();
                assert!(status.success());
                return;
            }
            _ => {}
        }
        let directory = tempfile::tempdir().unwrap();
        let case = directory.path().join("case");
        fs::create_dir(&case).unwrap();
        fs::write(
            directory.path().join(".env"),
            "ASTRA_TRACE=startup-marker\n",
        )
        .unwrap();
        fs::write(
            case.join(".env"),
            "ASTRA_API_URL=http://different-case-server.invalid\n",
        )
        .unwrap();
        for already_explicit in [false, true] {
            let mut command = std::process::Command::new(std::env::current_exe().unwrap());
            command
                .args([
                    "--exact",
                    "tests::revision_environment_is_inherited_without_loading_case_dotenv",
                    "--test-threads=1",
                ])
                .current_dir(directory.path())
                .env(CHILD, "startup")
                .env("ASTRA_TEST_CASE_DIRECTORY", &case)
                .env(
                    "ASTRA_TEST_LOAD_STARTUP_DOTENV",
                    (!already_explicit).to_string(),
                )
                .env(
                    "ASTRA_EXPECTED_BUILD_GIT_SHA",
                    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                )
                .env_remove("ASTRA_TRACE")
                .env_remove("ASTRA_API_URL")
                .env_remove("ASTRA_SERVER_CONFIG")
                .env_remove("ASTRA_CONFIG_SOURCE");
            if already_explicit {
                command.env("ASTRA_CONFIG_SOURCE", "explicit-env");
            }
            let output = command.output().unwrap();
            assert!(output.status.success(), "{output:?}");
        }
    }

    #[test]
    fn workspace_bin_prefers_only_available_debug_binary() {
        let dir = tempfile::tempdir().unwrap();
        let debug = dir.path().join("target/debug");
        fs::create_dir_all(&debug).unwrap();
        let debug_bin = debug.join("astra");
        fs::write(&debug_bin, b"debug").unwrap();

        assert_eq!(resolve_workspace_astra_bin(dir.path()), Some(debug_bin));
    }

    #[test]
    fn workspace_bin_prefers_newer_profile_binary() {
        let dir = tempfile::tempdir().unwrap();
        let release = dir.path().join("target/release");
        let debug = dir.path().join("target/debug");
        fs::create_dir_all(&release).unwrap();
        fs::create_dir_all(&debug).unwrap();
        let release_bin = release.join("astra");
        let debug_bin = debug.join("astra");

        fs::write(&release_bin, b"release").unwrap();
        std::thread::sleep(Duration::from_millis(20));
        fs::write(&debug_bin, b"debug").unwrap();
        assert_eq!(
            resolve_workspace_astra_bin(dir.path()),
            Some(debug_bin.clone())
        );

        std::thread::sleep(Duration::from_millis(20));
        fs::write(&release_bin, b"release-newer").unwrap();
        assert_eq!(resolve_workspace_astra_bin(dir.path()), Some(release_bin));
    }

    #[test]
    fn runner_profile_owner_uses_the_bound_account_namespace() {
        let dir = tempfile::tempdir().unwrap();
        let _guard = astra_credentials::set_test_credentials_dir(dir.path().to_path_buf());
        astra_credentials::CredentialStore::new()
            .mutate(|credentials| {
                credentials.current_profile = Some("profile-a".to_string());
                credentials.profiles.insert(
                    "profile-a".to_string(),
                    astra_credentials::Profile {
                        account_id: Some("account-a".to_string()),
                        ..Default::default()
                    },
                );
            })
            .unwrap();

        let identity = resolve_runner_profile_owner(None).unwrap();
        assert_eq!(identity.profile_name, "profile-a");
        assert_eq!(
            identity.local_owner_scope.id(),
            astra_credentials::local_profile_owner_id("profile-a", Some("account-a")).unwrap()
        );
        assert_eq!(identity.artifact_owner_scopes.len(), 2);
        assert_eq!(identity.artifact_owner_scopes[1].id(), "account-a");
    }
}
