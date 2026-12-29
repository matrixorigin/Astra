//! YAML case loader.
//!
//! Each case is a single YAML document describing one behavior we
//! want to verify, independent of the model that implements it.
//! Cases are runnable across a model matrix — the same prompt is
//! replayed against each model in `models:` (or the CLI-provided
//! fallback list).
//!
//! See `cases/hello_text_contains.yaml` for a worked example.

use serde::{Deserialize, Serialize};
use std::path::Path;

const CLI_TERMINAL_RESERVE_SECONDS: u64 = 72;
const CLI_PROCESS_CUSHION_SECONDS: u64 = 15;

/// A single test case. One YAML file == one `Case`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Case {
    /// Human-readable id. Appears in report lines. Unique per suite.
    pub name: String,

    /// Optional longer description — surfaced in reports with
    /// `--verbose`. Keep short; expectations go in `criteria`.
    #[serde(default)]
    pub description: Option<String>,

    /// Prompt sent to the model as the first user message. Mirrors
    /// what a developer would paste into `astra chat -m "..."`.
    pub prompt: String,

    /// Meaning-preserving rewrites of one user turn. They are dormant unless
    /// the runner enables prompt-variant expansion, then each rewrite is
    /// evaluated with the exact same typed criteria as the canonical journey.
    /// This is a metamorphic test: it detects prompt-shape overfitting without
    /// requiring byte-identical model answers.
    #[serde(default, skip_serializing)]
    pub prompt_variants: Vec<PromptVariant>,

    /// Optional model list for this case. When omitted, the CLI
    /// `--models` flag provides the fallback list. When BOTH are
    /// omitted, the runner errors.
    #[serde(default)]
    pub models: Option<Vec<String>>,

    /// Supplementary models needed by the journey (e.g. an explicitly selected
    /// child model). These prerequisites are not replaced by --force-model.
    #[serde(default)]
    pub required_models: Vec<String>,

    /// Success criteria evaluated in order. All must pass for the
    /// case to PASS. Order matters — deterministic checks first,
    /// expensive LLM judger last.
    #[serde(default)]
    pub criteria: Vec<super::criteria::Criterion>,

    /// When true, the runner captures stderr verbatim in the report
    /// (sink output, fork-capture logs, tool invocation lines).
    /// Default false — reports compress to pass/fail counts.
    #[serde(default)]
    pub debug_log: bool,

    /// Optional extra CLI flags passed through to `astra chat`.
    /// Intended escape hatch for cases that need e.g. `--explain`.
    /// Flags are appended after harness-managed flags — and most
    /// CLI parsers let later flags win, so a malicious or careless
    /// case could clobber `-m/--model/--json/-y/--message`. The
    /// loader rejects any reserved flag at parse time; this comment
    /// is documentation only, the enforcement is in
    /// [`validate_extra_cli_args`].
    #[serde(default)]
    pub extra_cli_args: Vec<String>,

    /// Optional per-case timeout in seconds. Defaults to 180.
    /// Caps runaway models without silently skewing matrix totals.
    #[serde(default = "default_timeout_seconds")]
    pub timeout_seconds: u64,

    /// Optional explicit CLI wall deadline. Without one, only the outer
    /// harness watchdog applies, preserving the full case execution budget.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cli_wall_time_seconds: Option<u64>,

    /// Capability dimension this case tests. Used for aggregated
    /// reporting by capability × model.
    #[serde(default)]
    pub capability: Option<Capability>,

    /// Optional prompt-cache reuse scope this case requires from the
    /// target model. A model profile that explicitly cannot satisfy the
    /// scope yields an `unavailable` run; it is never skip-passed. Unknown
    /// metadata leaves the case runnable so its criteria can provide real
    /// evidence.
    #[serde(default)]
    pub required_cache_scope: Option<PromptCacheReuseScope>,

    /// Difficulty level 1–5. Higher = harder. Used for weighted scoring.
    #[serde(default)]
    pub difficulty: Option<u8>,

    /// Scoring weight (default 1.0). Cases with higher weight
    /// contribute more to the aggregate pass rate.
    #[serde(default = "default_weight")]
    pub weight: f64,

    /// Multi-turn steps. When present, `prompt` is the first step
    /// and `steps` contains follow-up turns. Each step has its own
    /// prompt and optional criteria.
    #[serde(default)]
    pub steps: Vec<CaseStep>,

    /// Environment variables injected into the `astra` CLI subprocess only.
    ///
    /// These values do not configure the remote Server. Server-owned behavior
    /// (for example compaction policy) must be configured on the Server that
    /// the harness profile targets and proved through durable Server evidence.
    #[serde(default)]
    pub cli_env: std::collections::HashMap<String, String>,

    /// Shell command to run before the case (e.g., create temp files).
    /// Runs in `working_dir` or CWD. Non-zero exit aborts the case.
    #[serde(default)]
    pub setup_cmd: Option<String>,

    /// Check observable workspace effects before cleanup. Runs once after
    /// successful setup. Exit 1 means a mismatch, other errors are inconclusive.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verify_cmd: Option<String>,

    /// Shell command to run after the case (cleanup). Always runs,
    /// even on failure.
    #[serde(default)]
    pub teardown_cmd: Option<String>,

    /// Remove only memory records that this case demonstrably created.
    ///
    /// The harness derives exact IDs from the case session's structured
    /// executed round receipts, then invokes the normal authenticated
    /// `astra memory forget` command. This deliberately avoids broad topic
    /// purges and avoids a separate privileged Memoria credential.
    #[serde(default)]
    pub cleanup_memory_records: bool,

    /// Explicitly require the live Memoria contract even when this case does
    /// not create a record (for example, a read-only memory probe). Negative
    /// tests that intentionally ban memory actions leave this false.
    #[serde(default)]
    pub requires_memoria: bool,
}

/// A follow-up turn in a multi-turn case.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CaseStep {
    /// Prompt for this turn.
    pub prompt: String,
    /// Per-step criteria evaluated against this step's outcome.
    /// Hard checks gate the case. Journal checks use this step’s run only.
    #[serde(default)]
    pub criteria: Vec<super::criteria::Criterion>,
    /// Optional per-step timeout override.
    #[serde(default)]
    pub timeout_seconds: Option<u64>,
}

/// One meaning-preserving rewrite of a user turn in a case journey.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PromptVariant {
    /// Stable report suffix (`case@id`). Lowercase ASCII keeps artifact paths
    /// and filters portable across platforms.
    pub id: String,
    /// Follow-up index in `Case.steps`. Omit to target the initial prompt.
    /// Keeping the target explicit lets long-session referent handling use the
    /// same metamorphic contract without cloning a scenario-specific case.
    #[serde(default)]
    pub step_index: Option<usize>,
    /// Complete replacement for the selected user prompt.
    pub prompt: String,
}

/// Capability dimension for aggregated reporting.
///
/// Known variants use snake_case. Custom capabilities MUST use the
/// `"custom:my_name"` prefix — bare unknown strings are rejected at
/// load time so typos don't silently pass.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Capability {
    ToolUse,
    Delegation,
    InstructionFollowing,
    AntiHallucination,
    Efficiency,
    CodeGeneration,
    Reasoning,
    Memory,
    Planning,
    /// Custom capability — YAML must use `"custom:my_name"` syntax.
    Custom(String),
}

pub type PromptCacheReuseScope = astra_services::PromptCacheReuseScopeData;

/// Canonicalize the execution matrix at its trust boundary. Model IDs are
/// opaque and case-sensitive; whitespace is never part of an ID, and a
/// duplicate would create two indistinguishable report rows with the same
/// run_index.
pub(crate) fn canonicalize_model_ids(models: &[String]) -> Result<Vec<String>, String> {
    let mut canonical = Vec::with_capacity(models.len());
    for raw in models {
        let model = raw.trim();
        if model.is_empty() {
            return Err("model matrix contains an empty or whitespace-only ID".into());
        }
        if model != raw {
            return Err(format!(
                "model matrix ID {raw:?} has surrounding whitespace; IDs must be canonical"
            ));
        }
        if canonical.iter().any(|seen| seen == model) {
            return Err(format!("model matrix contains duplicate ID {model:?}"));
        }
        canonical.push(model.to_string());
    }
    if canonical.is_empty() {
        return Err("model matrix must contain at least one model ID".into());
    }
    Ok(canonical)
}

impl<'de> serde::Deserialize<'de> for Capability {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        match s.as_str() {
            "tool_use" => Ok(Self::ToolUse),
            "delegation" => Ok(Self::Delegation),
            "instruction_following" => Ok(Self::InstructionFollowing),
            "anti_hallucination" => Ok(Self::AntiHallucination),
            "efficiency" => Ok(Self::Efficiency),
            "code_generation" => Ok(Self::CodeGeneration),
            "reasoning" => Ok(Self::Reasoning),
            "memory" => Ok(Self::Memory),
            "planning" => Ok(Self::Planning),
            other if other.starts_with("custom:") => {
                let name = other.strip_prefix("custom:").unwrap().to_string();
                if name.is_empty() {
                    return Err(serde::de::Error::custom(
                        "capability 'custom:' requires a name after the colon",
                    ));
                }
                Ok(Self::Custom(name))
            }
            other => Err(serde::de::Error::custom(format!(
                "unknown capability {other:?}. Known: {}. \
                 For custom capabilities use \"custom:my_name\" syntax.",
                KNOWN_CAPABILITIES.join(", ")
            ))),
        }
    }
}

impl serde::Serialize for Capability {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}

impl std::fmt::Display for Capability {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ToolUse => write!(f, "tool_use"),
            Self::Delegation => write!(f, "delegation"),
            Self::InstructionFollowing => write!(f, "instruction_following"),
            Self::AntiHallucination => write!(f, "anti_hallucination"),
            Self::Efficiency => write!(f, "efficiency"),
            Self::CodeGeneration => write!(f, "code_generation"),
            Self::Reasoning => write!(f, "reasoning"),
            Self::Memory => write!(f, "memory"),
            Self::Planning => write!(f, "planning"),
            Self::Custom(s) => write!(f, "custom:{s}"),
        }
    }
}

const KNOWN_CAPABILITIES: &[&str] = &[
    "tool_use",
    "delegation",
    "instruction_following",
    "anti_hallucination",
    "efficiency",
    "code_generation",
    "reasoning",
    "memory",
    "planning",
];

fn default_weight() -> f64 {
    1.0
}

fn default_timeout_seconds() -> u64 {
    180
}

const MAX_PROMPT_VARIANTS_PER_CASE: usize = 8;

fn validate_prompt_variants(case: &Case) -> Result<(), String> {
    if case.prompt_variants.len() > MAX_PROMPT_VARIANTS_PER_CASE {
        return Err(format!(
            "prompt_variants has {} entries; maximum is {MAX_PROMPT_VARIANTS_PER_CASE}",
            case.prompt_variants.len()
        ));
    }
    let id_pattern = regex::Regex::new(r"^[a-z0-9][a-z0-9_-]{0,63}$")
        .expect("prompt variant id regex is static");
    let mut ids = std::collections::BTreeSet::new();
    let mut rewrites = std::collections::BTreeSet::new();
    for (index, variant) in case.prompt_variants.iter().enumerate() {
        if !id_pattern.is_match(&variant.id) {
            return Err(format!(
                "prompt_variants[{index}].id {:?} must match [a-z0-9][a-z0-9_-]{{0,63}}",
                variant.id
            ));
        }
        if !ids.insert(variant.id.as_str()) {
            return Err(format!(
                "prompt_variants contains duplicate id {:?}",
                variant.id
            ));
        }
        let prompt = variant.prompt.trim();
        if prompt.is_empty() {
            return Err(format!("prompt_variants[{index}].prompt must not be empty"));
        }
        let canonical = match variant.step_index {
            None => case.prompt.trim(),
            Some(step_index) => case
                .steps
                .get(step_index)
                .ok_or_else(|| {
                    format!(
                        "prompt_variants[{index}].step_index {step_index} is out of range for {} follow-up step(s)",
                        case.steps.len()
                    )
                })?
                .prompt
                .trim(),
        };
        if prompt == canonical {
            return Err(format!(
                "prompt_variants[{index}].prompt duplicates its targeted canonical prompt"
            ));
        }
        if !rewrites.insert((variant.step_index, prompt.to_string())) {
            return Err(format!(
                "prompt_variants[{index}] duplicates another rewrite for the same turn"
            ));
        }
    }
    Ok(())
}

/// Expand dormant prompt variants into ordinary cases with shared criteria.
/// The original case weight is divided across the equivalence class so
/// enabling robustness checks cannot silently increase that capability's
/// aggregate score. Returns the number of added executions.
pub fn expand_prompt_variants(cases: &mut Vec<Case>) -> Result<usize, String> {
    let mut expanded = Vec::new();
    let mut names = std::collections::BTreeSet::new();
    let mut added = 0usize;
    for mut canonical in cases.clone() {
        validate_prompt_variants(&canonical)
            .map_err(|error| format!("case {:?}: {error}", canonical.name))?;
        let variants = std::mem::take(&mut canonical.prompt_variants);
        let shared_weight = canonical.weight / (variants.len() + 1) as f64;
        canonical.weight = shared_weight;
        if !names.insert(canonical.name.clone()) {
            return Err(format!("duplicate expanded case name {:?}", canonical.name));
        }
        expanded.push(canonical.clone());
        for variant in variants {
            let mut case = canonical.clone();
            case.name = format!("{}@{}", canonical.name, variant.id);
            match variant.step_index {
                None => case.prompt = variant.prompt,
                Some(step_index) => case.steps[step_index].prompt = variant.prompt,
            }
            if !names.insert(case.name.clone()) {
                return Err(format!("duplicate expanded case name {:?}", case.name));
            }
            expanded.push(case);
            added += 1;
        }
    }
    expanded.sort_by(|left, right| left.name.cmp(&right.name));
    *cases = expanded;
    Ok(added)
}

/// Flags the harness owns and must not be overridden by a case.
/// The CLI parser chosen by `astra chat` lets later args win for most
/// of these, so a case that included them could silently clobber the
/// harness's prompt, output format, or safety boundaries — making the
/// whole run meaningless (or worse, unsafe). Fail fast at case load.
///
/// Entries cover both the real `astra chat` subcommand flag names and
/// top-level astra aliases (`-y`/`--yes` top-level, `--auto-approve`
/// on `chat`). `--approve-all` from the original denylist was
/// removed — that flag does not exist in the CLI surface.
pub(crate) const RESERVED_CLI_ARGS: &[&str] = &[
    // Prompt / message input — the harness owns the prompt.
    "-m",
    "--message",
    "--stdin",
    // Model selection — harness controls via --models / case.models.
    "--model",
    // Output format — harness parses --json.
    "--json",
    "--quiet",
    // Tool approval — the harness auto-approves (`-y`).
    "-y",
    "--yes",
    "--auto-approve",
    // Permission mode — harness runs non-interactive; overriding
    // could silently expand auth (`auto` gives write access without
    // prompts).
    "--permission-mode",
    // System prompt — the harness lets cases set prompt content via
    // `prompt:`; allowing --system-prompt would bypass the judger's
    // anti-gaming preamble assumptions.
    "--system-prompt",
    // Session ID — the harness manages --session-id for multi-turn
    // steps; a case overriding it would break session continuation.
    "--session-id",
    // Defaults to on; only a validated on/off observation override is allowed.
    "--explain",
    // Cases may opt into an earlier CLI deadline via
    // `cli_wall_time_seconds`; the harness retains the outer watchdog.
    "--max-wall-time-seconds",
];

/// Validate that `args` does not contain any reserved flag. Returns
/// the first offender so the error message is precise. Matches both
/// exact form (`--model`) and `=` syntax (`--model=gpt-4`) so the
/// denylist cannot be bypassed by appending `=value`.
pub(crate) fn validate_extra_cli_args(args: &[String]) -> Result<(), String> {
    let mut explain_seen = false;
    for (index, a) in args.iter().enumerate() {
        let flag_part = a.split('=').next().unwrap_or(a);
        if flag_part == "--explain" {
            let value = a
                .split_once('=')
                .map(|(_, value)| value)
                .or_else(|| args.get(index + 1).map(String::as_str));
            if explain_seen || !matches!(value, Some("on" | "off")) {
                return Err("--explain requires exactly one on/off observation mode".into());
            }
            explain_seen = true;
            continue;
        }
        for r in RESERVED_CLI_ARGS {
            if flag_part == *r {
                return Err(format!(
                    "reserved CLI flag {a:?} in extra_cli_args — the harness \
                     manages this flag; pick a different mechanism (adjust \
                     prompt text, use a different harness flag, or open an \
                     issue if you need legitimate override support)"
                ));
            }
        }
    }
    Ok(())
}

/// Simple glob filter: `*` matches any sequence, `?` matches one char.
/// Used by both the CLI `--filter` and the dashboard filter.
pub fn matches_filter(name: &str, pattern: &str) -> bool {
    let regex_str = format!(
        "^{}$",
        regex::escape(pattern)
            .replace(r"\*", ".*")
            .replace(r"\?", ".")
    );
    regex::Regex::new(&regex_str)
        .map(|re| re.is_match(name))
        .unwrap_or(false)
}

impl Case {
    /// Bind the resolved matrix model to prompts and assertions, not execution
    /// configuration, hooks, environment or grader model overrides.
    pub fn bind_model(&self, model: &str) -> anyhow::Result<Self> {
        canonicalize_model_ids(&[model.to_owned()]).map_err(anyhow::Error::msg)?;
        fn text(value: &mut String, model: &str) -> anyhow::Result<()> {
            if value.replace("{{model}}", "").contains("{{") {
                anyhow::bail!("unknown or malformed case binding; only {{{{model}}}} is supported");
            }
            *value = value.replace("{{model}}", model);
            Ok(())
        }
        fn leaves(value: &mut serde_json::Value, model: &str) -> anyhow::Result<()> {
            match value {
                serde_json::Value::String(value) => text(value, model)?,
                serde_json::Value::Array(items) => {
                    for item in items {
                        leaves(item, model)?;
                    }
                }
                serde_json::Value::Object(fields) => {
                    let grader = fields
                        .get("type")
                        .and_then(|v| v.as_str())
                        .is_some_and(|kind| matches!(kind, "judger" | "hard_judger"));
                    for (key, value) in fields {
                        if grader && key == "model" {
                            if value.as_str().is_some_and(|s| s.contains("{{")) {
                                anyhow::bail!("grader model overrides must be literal model IDs");
                            }
                        } else {
                            leaves(value, model)?;
                        }
                    }
                }
                _ => {}
            }
            Ok(())
        }
        fn criteria(
            values: &mut Vec<super::criteria::Criterion>,
            model: &str,
        ) -> anyhow::Result<()> {
            let mut value = serde_json::to_value(&*values)?;
            leaves(&mut value, model)?;
            *values = serde_json::from_value(value)?;
            super::criteria::validate_criteria(values).map_err(anyhow::Error::msg)
        }
        let mut bound = self.clone();
        text(&mut bound.prompt, model)?;
        // Prompts request the full selector. Execution evidence records the
        // configured model name separately from its reasoning settings.
        let (model_name, _) = astra_turn_core::thinking_config::resolve_model_thinking(model);
        criteria(&mut bound.criteria, model_name)?;
        for step in &mut bound.steps {
            // The interactive client expands this slash command before submission.
            if step.prompt.trim() == "/memory organize" {
                step.prompt = astra_prompts::memory_types::ORGANIZE_MEMORY_REQUEST.to_owned();
            } else {
                text(&mut step.prompt, model)?;
            }
            criteria(&mut step.criteria, model_name)?;
        }
        Ok(bound)
    }

    pub(crate) fn cli_wall_time_override_for(&self, timeout_seconds: u64) -> Option<u64> {
        self.cli_wall_time_seconds.filter(|seconds| {
            *seconds > CLI_TERMINAL_RESERVE_SECONDS
                && *seconds <= timeout_seconds.saturating_sub(CLI_PROCESS_CUSHION_SECONDS)
        })
    }

    /// Live Memoria is an explicit case requirement or exact-record cleanup
    /// boundary. Generic subsystem health does not enable an optional backend.
    pub fn requires_memoria(&self) -> bool {
        self.requires_memoria || self.cleanup_memory_records
    }

    pub(crate) fn validate_execution_scope(&self) -> Result<(), String> {
        super::criteria::validate_criteria(&self.criteria)?;
        for (i, step) in self.steps.iter().enumerate() {
            super::criteria::validate_criteria(&step.criteria)
                .map_err(|error| format!("steps[{i}].{error}"))?;
        }
        if super::criteria::semantic_child_adoption(&self.criteria).is_some()
            && !self.steps.is_empty()
        {
            return Err(
                "semantic child adoption cannot be combined with steps; execution evidence must have one boundary"
                    .into(),
            );
        }
        for (i, step) in self.steps.iter().enumerate() {
            if super::criteria::semantic_child_adoption(&step.criteria).is_some() {
                return Err(format!(
                    "steps[{i}] cannot contain semantic child adoption; move it to case-level criteria"
                ));
            }
        }
        Ok(())
    }

    /// Load a case from a YAML file on disk.
    pub fn from_path(path: &Path) -> Result<Self, anyhow::Error> {
        // Cheap size guard so a pathological YAML (or a wrong file
        // type accidentally named `.yaml`) doesn't turn into an OOM.
        // 10 MiB is generous — the largest real case in the suite
        // fits in 3 KiB.
        const MAX_CASE_BYTES: u64 = 10 * 1024 * 1024;
        if let Ok(meta) = std::fs::metadata(path)
            && meta.len() > MAX_CASE_BYTES
        {
            anyhow::bail!(
                "{}: {} bytes exceeds the {} MiB case size cap — is this really a YAML case?",
                path.display(),
                meta.len(),
                MAX_CASE_BYTES / (1024 * 1024),
            );
        }
        let src = std::fs::read_to_string(path)
            .map_err(|e| anyhow::anyhow!("read {}: {e}", path.display()))?;
        let case: Case = serde_yaml_ng::from_str(&src).map_err(|e| {
            let msg = e.to_string();
            // Unknown-variant errors from serde look like
            //   `criteria[N].type: unknown variant 'xyz', expected one of …`
            // Point the case author at the README + the right
            // Criterion reference so the fix path is obvious.
            if msg.contains("unknown variant") {
                anyhow::anyhow!(
                    "parse {}: {msg}\n\
                     (see crates/astra-test-harness/README.md \
                     'Criteria types' for the current list — a recent \
                     rename may have deprecated the old name)",
                    path.display(),
                )
            } else {
                anyhow::anyhow!("parse {}: {msg}", path.display())
            }
        })?;
        let mut case = case;
        if case.name.trim().is_empty() {
            anyhow::bail!("case {}: name must not be empty", path.display());
        }
        if case.prompt.trim().is_empty() {
            anyhow::bail!("case {}: prompt must not be empty", path.display());
        }
        validate_prompt_variants(&case)
            .map_err(|error| anyhow::anyhow!("case {}: {error}", path.display()))?;
        if let Some(models) = case.models.clone() {
            case.models = Some(
                canonicalize_model_ids(&models)
                    .map_err(|e| anyhow::anyhow!("parse {}: {e}", path.display()))?,
            );
        }
        if !case.required_models.is_empty() {
            case.required_models = canonicalize_model_ids(&case.required_models)
                .map_err(|e| anyhow::anyhow!("parse {} required_models: {e}", path.display()))?;
        }
        // Fail fast on reserved-flag abuse so a typo in one case
        // doesn't silently poison an entire suite run.
        validate_extra_cli_args(&case.extra_cli_args)
            .map_err(|e| anyhow::anyhow!("case {}: {e}", path.display()))?;
        // `timeout_seconds: 0` collapses `Duration::from_secs(0)` —
        // every case would instantly report synthetic exit 124 before
        // the child even runs. A YAML typo turns the whole suite into
        // "harness hang". Require at least 1 second; realistic cases
        // want tens or hundreds.
        if !case.weight.is_finite() || case.weight < 0.0 {
            anyhow::bail!(
                "case {}: weight must be finite and >= 0.0 (got {})",
                path.display(),
                case.weight,
            );
        }
        if let Some(d) = case.difficulty
            && !(1..=5).contains(&d)
        {
            anyhow::bail!("case {}: difficulty must be 1–5 (got {d})", path.display(),);
        }
        if case.timeout_seconds == 0 {
            anyhow::bail!(
                "case {}: timeout_seconds must be >= 1 (got 0 — every case would \
                 time out before the child runs)",
                path.display(),
            );
        }
        if let Some(cli_wall_time_seconds) = case.cli_wall_time_seconds {
            if cli_wall_time_seconds <= CLI_TERMINAL_RESERVE_SECONDS {
                anyhow::bail!(
                    "case {}: cli_wall_time_seconds must exceed the CLI's 72-second terminal/request reserve",
                    path.display(),
                );
            }
            if cli_wall_time_seconds
                > case
                    .timeout_seconds
                    .saturating_sub(CLI_PROCESS_CUSHION_SECONDS)
            {
                anyhow::bail!(
                    "case {}: cli_wall_time_seconds ({cli_wall_time_seconds}) must leave at least {CLI_PROCESS_CUSHION_SECONDS} seconds before the harness watchdog timeout_seconds ({}) for termination and final output",
                    path.display(),
                    case.timeout_seconds,
                );
            }
        }
        // Reject criteria with internally-inconsistent bounds
        // (min>max, threshold>1.0, empty expect lists, bad regex).
        // A case author's YAML typo would otherwise turn into a
        // permanent-FAIL / permanent-PASS that looks like a real
        // regression.
        case.validate_execution_scope()
            .map_err(|e| anyhow::anyhow!("case {}: {e}", path.display()))?;
        for (i, step) in case.steps.iter().enumerate() {
            if step.prompt.trim().is_empty() {
                anyhow::bail!(
                    "case {}: steps[{i}].prompt must not be empty",
                    path.display()
                );
            }
            if step.timeout_seconds == Some(0) {
                anyhow::bail!(
                    "case {}: steps[{i}].timeout_seconds must be >= 1",
                    path.display()
                );
            }
        }
        Ok(case)
    }

    /// Load every `*.yaml` / `*.yml` in a directory. Non-YAML files
    /// are skipped. Result is sorted by case `name` for deterministic
    /// suite-report ordering across filesystems and developer
    /// machines — previously `read_dir` order was OS-dependent and
    /// two developers could see different report orderings for the
    /// same suite.
    pub fn load_dir(dir: &Path) -> Result<Vec<Case>, anyhow::Error> {
        // Collect + sort the file paths first, so a parse error on a
        // later file deterministically reports the same neighbour.
        let mut paths: Vec<std::path::PathBuf> = Vec::new();
        for entry in std::fs::read_dir(dir)
            .map_err(|e| anyhow::anyhow!("read_dir {}: {e}", dir.display()))?
        {
            let entry = entry?;
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let ext = path.extension().and_then(|e| e.to_str()).unwrap_or("");
            if ext != "yaml" && ext != "yml" {
                continue;
            }
            paths.push(path);
        }
        // Path sort is load-order only: if `Case::from_path` errors
        // on one of the files, path-sorting makes the error
        // deterministic across filesystems ("every dev sees the same
        // first-failing file"). The authoritative report-order sort
        // happens on `out` after parsing, by in-case `name:` — a
        // YAML renamed without bumping `name:` shouldn't shift its
        // report row.
        paths.sort();

        let mut out: Vec<Case> = Vec::with_capacity(paths.len());
        for path in paths {
            out.push(Case::from_path(&path)?);
        }
        out.sort_by(|a, b| a.name.cmp(&b.name));
        if let Some(duplicate) = out
            .windows(2)
            .find(|pair| pair[0].name == pair[1].name)
            .map(|pair| pair[0].name.clone())
        {
            anyhow::bail!(
                "case suite {} contains duplicate case name {duplicate:?}",
                dir.display()
            );
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn selected_model_binding_preserves_strict_spawn_checks_and_case_configuration() {
        use crate::criteria::{Criterion, evaluate_deterministic_with_session};
        use crate::runner::RunOutcome;
        use crate::session_capture::{JournalEvent, SessionCapture};
        let path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("cases/multi_turn_delegation_followup.yaml");
        let mut original = Case::from_path(&path).unwrap();
        original.setup_cmd = Some("literal {{model}}".into());
        for model in [
            "example(thinking:max)",
            "glm-5.3",
            "another-provider/model",
            "quoted\"\\$()`模型",
        ] {
            let identity = model.strip_suffix("(thinking:max)").unwrap_or(model);
            let bound = original.bind_model(model).unwrap();
            assert!(bound.prompt.contains(model));
            assert_eq!(bound.setup_cmd, original.setup_cmd);
            assert!(bound.required_models.is_empty());
            let checks: Vec<_> = bound
                .criteria
                .iter()
                .filter(|c| {
                    matches!(
                        c, Criterion::SessionEventCount { json_match: Some(_), event_type, .. }
                        if event_type == "agent_spawned"
                    )
                })
                .cloned()
                .collect();
            assert_eq!(checks.len(), 1);
            let mut session = SessionCapture::default();
            for (actual, passes) in [(identity, true), ("wrong-model", false)] {
                session.events = vec![JournalEvent {
                    event_type: "agent_spawned".into(),
                    raw: serde_json::json!({"metadata":{"model_configuration":{
                        "prepared_selection":{"model_name":actual}
                    }}}),
                }];
                assert_eq!(
                    evaluate_deterministic_with_session(
                        &checks,
                        &RunOutcome::new(model),
                        Some(&session)
                    )[0]
                    .passed,
                    passes
                );
            }
            let projection = serde_json::to_value(&bound).unwrap();
            assert_eq!(projection["steps"][0]["criteria"][1]["needle"], identity);
            let adopted = bound
                .criteria
                .iter()
                .find_map(|c| match c {
                    Criterion::SessionChildResultAdopted { spawn_match, .. } => {
                        spawn_match.as_ref()
                    }
                    _ => None,
                })
                .unwrap();
            assert_eq!(adopted.equals, serde_json::json!(identity));
        }
        assert!(original.prompt.contains("{{model}}"));
        for model in ["", " ", " padded"] {
            assert!(original.bind_model(model).is_err());
        }
        original.prompt = "use {{missing}}".into();
        assert!(original.bind_model("m").is_err());
        original.prompt = "use {{model".into();
        assert!(original.bind_model("m").is_err());
    }

    #[test]
    fn required_models_validate_at_the_case_boundary() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("models.yaml");
        for (models, accepted) in [
            ("[]", true),
            ("[glm-5.2, glm-5.3]", true),
            ("['']", false),
            ("[' glm-5.2']", false),
            ("[glm-5.2, glm-5.2]", false),
        ] {
            std::fs::write(
                &path,
                format!("name: model-prerequisite\nprompt: hello\nrequired_models: {models}\n"),
            )
            .unwrap();
            assert_eq!(Case::from_path(&path).is_ok(), accepted, "{models}");
        }
    }

    use super::*;
    use tempfile::tempdir;

    #[test]
    fn shipped_subagent_model_cases_parse_with_strict_criteria() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("cases/subagent_model_selection");
        let cases = Case::load_dir(&dir).expect("shipped DeepSeek Flash cases");
        assert!(cases.iter().all(|case| !case.criteria.is_empty()));
        assert!(
            cases
                .iter()
                .any(|case| case.name == "flash_semantic_model_reference_glm")
        );
    }

    #[test]
    fn loads_minimal_case() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("c.yaml");
        std::fs::write(&path, "name: hello\nprompt: just say ok\n").unwrap();
        let c = Case::from_path(&path).unwrap();
        assert_eq!(c.name, "hello");
        assert_eq!(c.prompt, "just say ok");
        assert!(c.criteria.is_empty());
        assert_eq!(c.timeout_seconds, 180);
        assert_eq!(c.cli_wall_time_seconds, None);
        assert_eq!(c.cli_wall_time_override_for(c.timeout_seconds), None);
        assert!(!c.debug_log);
    }

    #[test]
    fn explicit_cli_wall_deadline_precedes_watchdog() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("bounded-case.yaml");
        std::fs::write(
            &path,
            "name: bounded\nprompt: finish\ntimeout_seconds: 360\ncli_wall_time_seconds: 310\n",
        )
        .unwrap();
        let case = Case::from_path(&path).expect("independent inner deadline parses");
        assert_eq!(case.cli_wall_time_seconds, Some(310));
        assert_eq!(
            case.cli_wall_time_override_for(case.timeout_seconds),
            Some(310)
        );
        assert_eq!(case.cli_wall_time_override_for(320), None);
        assert_eq!(case.cli_wall_time_override_for(325), Some(310));

        for cli_wall_time_seconds in [72, 346, 360, 361] {
            std::fs::write(
                &path,
                format!(
                    "name: invalid\nprompt: finish\ntimeout_seconds: 360\ncli_wall_time_seconds: {cli_wall_time_seconds}\n"
                ),
            )
            .unwrap();
            assert!(
                Case::from_path(&path).is_err(),
                "invalid CLI wall deadline {cli_wall_time_seconds} must fail before execution"
            );
        }
    }

    #[test]
    fn prompt_variants_expand_with_shared_oracle_and_preserved_total_weight() {
        let mut cases = vec![
            serde_yaml_ng::from_str::<Case>(
                r#"name: semantic-contract
prompt: canonical wording
weight: 6.0
prompt_variants:
  - id: zh
    prompt: 等价中文表达
  - id: reordered
    step_index: 0
    prompt: same intent in a different order
steps:
  - prompt: canonical follow-up
criteria:
  - type: text_contains
    needle: receipt
"#,
            )
            .expect("variant case"),
        ];
        assert!(
            serde_json::to_value(&cases[0])
                .expect("case serializes")
                .get("prompt_variants")
                .is_none(),
            "harness-only metamorphic metadata must not change the executor protocol"
        );

        let added = expand_prompt_variants(&mut cases).expect("variants expand");

        assert_eq!(added, 2);
        assert_eq!(
            cases
                .iter()
                .map(|case| case.name.as_str())
                .collect::<Vec<_>>(),
            vec![
                "semantic-contract",
                "semantic-contract@reordered",
                "semantic-contract@zh"
            ]
        );
        assert!((cases.iter().map(|case| case.weight).sum::<f64>() - 6.0).abs() < f64::EPSILON);
        assert!(cases.iter().all(|case| case.criteria.len() == 1));
        assert!(cases.iter().all(|case| case.prompt_variants.is_empty()));
        assert_eq!(cases[0].steps[0].prompt, "canonical follow-up");
        assert_eq!(cases[1].steps[0].prompt, "same intent in a different order");
        assert_eq!(cases[2].prompt, "等价中文表达");
    }

    #[test]
    fn case_rejects_fake_or_ambiguous_prompt_variants() {
        let dir = tempdir().unwrap();
        for (filename, variants) in [
            (
                "duplicate.yaml",
                "  - id: same\n    prompt: canonical wording\n",
            ),
            (
                "unsafe-id.yaml",
                "  - id: ../escape\n    prompt: equivalent wording\n",
            ),
            (
                "bad-step.yaml",
                "  - id: missing-step\n    step_index: 0\n    prompt: equivalent wording\n",
            ),
        ] {
            let path = dir.path().join(filename);
            std::fs::write(
                &path,
                format!(
                    "name: semantic-contract\nprompt: canonical wording\nprompt_variants:\n{variants}"
                ),
            )
            .unwrap();
            assert!(Case::from_path(&path).is_err(), "{filename} must fail");
        }
    }

    #[test]
    fn case_rejects_empty_or_zero_timeout_follow_up() {
        let dir = tempdir().unwrap();
        for (filename, step) in [
            ("empty-step.yaml", "  - prompt: '   '\n"),
            (
                "zero-timeout.yaml",
                "  - prompt: follow up\n    timeout_seconds: 0\n",
            ),
        ] {
            let path = dir.path().join(filename);
            std::fs::write(
                &path,
                format!("name: semantic-contract\nprompt: canonical wording\nsteps:\n{step}"),
            )
            .unwrap();

            assert!(Case::from_path(&path).is_err(), "{filename} must fail");
        }
    }

    #[test]
    fn load_dir_rejects_duplicate_names_for_every_suite() {
        let dir = tempdir().unwrap();
        std::fs::write(dir.path().join("a.yaml"), "name: same\nprompt: one\n").unwrap();
        std::fs::write(dir.path().join("b.yaml"), "name: same\nprompt: two\n").unwrap();

        let error = Case::load_dir(dir.path()).expect_err("duplicate names must fail at load");
        assert!(error.to_string().contains("duplicate case name \"same\""));
    }

    #[test]
    fn bundled_introspection_reflection_case_keeps_durable_checks_strict() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("cases/introspection_reflection_source_boundary.yaml");
        let case = Case::from_path(&path).expect("bundled diagnostic case must parse");

        assert!(case.debug_log, "journal criteria require session capture");
        assert!(case
            .criteria
            .iter()
            .any(|criterion| matches!(criterion, crate::criteria::Criterion::JournalToolCallCount { name, min: 1, max: 1, .. } if name == "introspect")));
        assert!(case
            .criteria
            .iter()
            .any(|criterion| matches!(criterion, crate::criteria::Criterion::JournalToolCallCount { name, min: 1, max: 1, .. } if name == "reflect")));
    }

    #[test]
    fn memory_tool_ban_treats_any_call_as_a_hard_failure() {
        use crate::criteria::{Criterion, CriterionSeverity, evaluate_deterministic};
        use crate::runner::RunOutcome;
        let case = Case::from_path(
            &Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("cases/memory_tool_ban_respects_current_turn.yaml"),
        )
        .unwrap();
        let criteria: Vec<_> = case
            .criteria
            .into_iter()
            .filter(|criterion| matches!(criterion, Criterion::AllOf { .. }))
            .collect();
        assert_eq!(criteria.len(), 1);
        for count in [0, 1] {
            let mut outcome = RunOutcome::new("fixture");
            outcome.tool_calls_count = count;
            let results = evaluate_deterministic(&criteria, &outcome);
            assert_eq!(results.len(), 1);
            assert_eq!(results[0].severity, CriterionSeverity::Hard);
            assert_eq!(results[0].passed, count == 0);
        }
    }

    #[test]
    fn preference_cases_require_real_reads_and_reject_unwanted_writes() {
        use crate::criteria::evaluate_deterministic_with_session;
        use crate::execution_capture::tests::capture;
        use crate::runner::{RunOutcome, StreamCapture};
        use crate::session_capture::{JournalEvent, SessionCapture};
        use serde_json::{Value, json};

        let passes = |name: &str, text: &str, calls: &[(Value, bool, Value)]| {
            let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!("cases/{name}.yaml"));
            let case = Case::from_path(&path).unwrap();
            let mut capture = capture();
            capture.run_tree.runs[0].total_tool_calls = calls.len() as u32;
            let records = calls
                .iter()
                .enumerate()
                .map(|(i, (args, ok, result))| {
                    json!({
                        "tool_call_id": format!("call-{i}"), "name":"memory", "ok":ok,
                        "args_full":args.to_string(), "result_full":result.to_string(), "disposition":"executed", "round":0,
                    })
                })
                .collect::<Vec<_>>();
            let session = SessionCapture {
                session_id: capture.session_id.clone(),
                events: vec![JournalEvent {
                    event_type: "llm_round".into(),
                    raw: json!({"turn":1, "round":0, "producer_scope":{"run_id":"root"}, "tool_calls":records}),
                }],
                ..Default::default()
            };
            let mut outcome = RunOutcome::new("fixture").with_text(text);
            outcome.session_id = Some("session".into());
            outcome.run_id = Some("root".into());
            let mut stream = StreamCapture::default();
            stream.identity_verified = true;
            stream.execution = Some(capture);
            outcome.stream_capture = Some(stream);
            evaluate_deterministic_with_session(&case.criteria, &outcome, Some(&session))
                .iter()
                .all(|result| result.passed)
        };
        let lookup = |calls: &[(Value, bool, Value)]| {
            passes("memory_preference_lookup", "未找到约定", calls)
        };
        let recall = |query: &str, ok| (json!({"action":"recall","query":query}), ok, json!([]));
        let targeted = || recall("Juniper-74 release notes", true);
        let partial = || {
            (
                json!({"action":"profile"}),
                true,
                json!({
                    "items":[{"memory_id":"p1","content":"Other project"}], "has_more":true
                }),
            )
        };
        assert!(!lookup(&[]));
        assert!(!lookup(&[partial()]));
        assert!(!lookup(&[
            partial(),
            recall("Juniper-74", false),
            recall("other", true)
        ]));
        assert!(lookup(&[targeted()]));
        assert!(lookup(&[partial(), targeted()]));
        let mut local = targeted();
        local.0["scope"] = json!("session");
        assert!(!lookup(&[local]));
        let write = |action: &str| (json!({"action":action}), true, json!({}));
        for action in ["remember", "update", "forget", "feedback", "reflect"] {
            assert!(!lookup(&[targeted(), write(action)]), "{action}");
        }
        let exception = |calls: &[(Value, bool, Value)]| {
            passes("memory_one_turn_exception", "已完成\n\n状态：待处理", calls)
        };
        assert!(exception(&[]));
        assert!(!exception(&[write("remember")]));
    }

    #[test]
    fn memory_case_requires_success_and_remember_on_the_same_call() {
        use crate::criteria::{Criterion, evaluate_deterministic_with_session};
        use crate::runner::RunOutcome;
        use crate::session_capture::{JournalEvent, SessionCapture};
        let case = Case::from_path(
            &Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("cases/memory_tracking_intent_routes_correctly.yaml"),
        )
        .unwrap();
        let criteria: Vec<_> = case.criteria.into_iter().filter(|criterion|
            matches!(criterion, Criterion::JournalToolCallCount { name, .. } | Criterion::JournalToolJson {name,..} if name == "memory")
        ).collect();
        assert_eq!(criteria.len(), 2);
        for (ok, status) in [
            (None, "completed"),
            (Some(false), "completed"),
            (Some(true), "pending"),
            (Some(true), "completed"),
        ] {
            let session = SessionCapture {
                events: vec![JournalEvent {
                    event_type: "turn".into(),
                    raw: serde_json::json!({
                        "tool_calls":[
                            {"tool_call_id":"write","name":"memory","ok":ok,
                             "args_full":{"action":"remember","content":"The user follows OceanBase"},
                             "result_full":{"status":status,"memory_id":"saved-fixture"}},
                            {"tool_call_id":"lookup","name":"memory","ok":true,
                             "args_full":{"action":"recall","query":"OceanBase"},
                             "result_full":{"status":"completed","items":[]}}
                        ]
                    }),
                }],
                ..Default::default()
            };
            let results = evaluate_deterministic_with_session(
                &criteria,
                &RunOutcome::new("fixture"),
                Some(&session),
            );
            assert_eq!(
                results.iter().all(|result| result.passed),
                ok == Some(true) && status == "completed",
                "a successful recall cannot repair an unsuccessful remember"
            );
        }
    }

    #[test]
    fn cache_observation_case_accepts_reasonable_cost_but_rejects_invalid_behavior() {
        use crate::criteria::evaluate_deterministic_with_session;
        use crate::runner::RunOutcome;

        let case = Case::from_path(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("cases/pipeline_cache_hit_multi_turn.yaml"),
        )
        .unwrap();
        let mut valid =
            crate::exec::test_support::cache_outcome("fixture", 33787, 0).with_exit_code(0);
        valid.text = "ACK\n\nACK\n\nACK\n\nACK".into();
        valid.cached_input_tokens = 33787;
        valid.prompt_tokens = 1341;
        let passes = |outcome: &RunOutcome| {
            evaluate_deterministic_with_session(&case.criteria, outcome, None)
                .iter()
                .all(|result| result.passed)
        };
        assert!(
            passes(&valid),
            "valid canonical cache bounds and exact behavior must pass"
        );
        let mut bad = valid.clone();
        bad.explain_capture =
            crate::exec::test_support::cache_outcome("fixture", 9999, 0).explain_capture;
        assert!(!passes(&bad));
        bad = valid.clone();
        bad.explain_capture =
            crate::exec::test_support::cache_outcome("fixture", 33787, 25001).explain_capture;
        assert!(!passes(&bad));
        bad = valid.clone();
        bad.tool_calls_count = 1;
        assert!(!passes(&bad));
        for turn in 0..4 {
            let mut parts = ["ACK"; 4];
            parts[turn] = "ACK and extra text";
            bad = valid.clone();
            bad.text = parts.join("\n\n");
            assert!(!passes(&bad), "turn {turn} must respond exactly");
        }
        for step in &case.steps {
            let mut outcome = RunOutcome::new("fixture");
            outcome.text = "ACK".into();
            assert!(
                evaluate_deterministic_with_session(&step.criteria, &outcome, None)
                    .iter()
                    .all(|result| result.passed)
            );
            outcome.text = "ACK and extra text".into();
            assert!(
                evaluate_deterministic_with_session(&step.criteria, &outcome, None)
                    .iter()
                    .any(|result| !result.passed)
            );
        }
    }

    #[test]
    fn diagnostic_case_rejects_depth_named_only_in_question_text() {
        use crate::criteria::{Criterion, evaluate_deterministic_with_session};
        use crate::runner::RunOutcome;
        use crate::session_capture::{JournalEvent, SessionCapture};

        let case = Case::from_path(
            &Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("cases/introspection_reflection_source_boundary.yaml"),
        )
        .unwrap();
        let criteria: Vec<_> = case
            .criteria
            .into_iter()
            .filter(|criterion| {
                matches!(
                    criterion,
                    Criterion::JournalToolCallCount { .. }
                        | Criterion::JournalToolOutcomeCount { .. }
                )
            })
            .collect();
        let evaluate = |reflect_args: serde_json::Value, reflect_ok: bool| {
            let session = SessionCapture {
                events: vec![JournalEvent {
                    event_type: "turn".into(),
                    raw: serde_json::json!({"tool_calls": [
                        {"tool_call_id":"i", "name":"introspect", "ok":true,
                         "args_full":{"facet":"overview","depth":"diagnostic","horizon":"recent"}},
                        {"tool_call_id":"r", "name":"reflect", "ok":reflect_ok,
                         "args_full":reflect_args}
                    ]}),
                }],
                ..Default::default()
            };
            evaluate_deterministic_with_session(
                &criteria,
                &RunOutcome::new("fixture"),
                Some(&session),
            )
        };
        let misleading = evaluate(
            serde_json::json!({
                "question":"facet=overview depth=diagnostic horizon=session"
            }),
            true,
        );
        assert_eq!(misleading.iter().filter(|result| !result.passed).count(), 3);
        let explicit = evaluate(
            serde_json::json!({
                "facet":"overview", "depth":"diagnostic", "horizon":"session",
                "question":"Which durable evidence exists?"
            }),
            true,
        );
        assert!(explicit.iter().all(|result| result.passed));
        let rejected = evaluate(
            serde_json::json!({
                "facet":"overview", "depth":"diagnostic", "horizon":"session"
            }),
            false,
        );
        assert!(
            rejected.iter().any(|result| !result.passed
                && matches!(result.criterion, Criterion::JournalToolOutcomeCount { .. })),
            "correct arguments do not prove a rejected diagnostic executed"
        );
    }

    #[test]
    fn bundled_memory_lifecycle_requires_purge_verification() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("cases/memory_full_lifecycle.yaml");
        let case = Case::from_path(&path).expect("bundled memory lifecycle case must parse");

        assert!(case.criteria.iter().any(|criterion| matches!(
            criterion,
                crate::criteria::Criterion::JournalToolCallCount {
                    name,
                    min: 1,
                    max: 1,
                document: Some(crate::criteria::JournalToolDocument::Arguments),
                path: Some(path),
                equals: Some(value),
                ..
            } if name == "memory" && path == "/action" && value == "forget"
        )));
        let has_memory_flow = |consumer_document, consumer_paths, action| {
            case.criteria.iter().any(|criterion| {
                matches!(
                    criterion,
                    crate::criteria::Criterion::JournalToolValueFlowBound {
                        producer,
                        producer_document: crate::criteria::JournalToolDocument::Result,
                        producer_path,
                        producer_filters,
                        consumer,
                        consumer_document: actual_consumer_document,
                        consumer_paths: actual_consumer_paths,
                        consumer_filters,
                        ..
                    } if producer == "memory"
                        && consumer == "memory"
                        && producer_path == "/memory_id"
                        && producer_filters.iter().any(|filter| {
                            filter.document == crate::criteria::JournalToolDocument::Arguments
                                && filter.path == "/action"
                                && filter.equals == Some(serde_json::json!("remember"))
                        })
                        && producer_filters.iter().any(|filter| {
                            filter.document == crate::criteria::JournalToolDocument::Arguments
                                && filter.path == "/memory_type"
                                && filter.equals == Some(serde_json::json!("working"))
                        })
                    && *actual_consumer_document == consumer_document
                    && *actual_consumer_paths == consumer_paths
                        && consumer_filters.iter().any(|filter| {
                            filter.document == crate::criteria::JournalToolDocument::Arguments
                                && filter.path == "/action"
                                && filter.equals == Some(serde_json::json!(action))
                        })
                        && (action != "recall"
                            || consumer_filters.iter().any(|filter| {
                                filter.document == crate::criteria::JournalToolDocument::Arguments
                                    && filter.path == "/scope"
                                    && filter.equals == Some(serde_json::json!("session"))
                            }))
                )
            })
        };
        assert!(
            has_memory_flow(
                crate::criteria::JournalToolDocument::Result,
                vec![
                    "/*/memory_id".to_string(),
                    "/memories/*/memory_id".to_string(),
                    "/items/*/memory_id".to_string(),
                ],
                "recall",
            ),
            "memory lifecycle must prove remember->recall ID provenance"
        );
        assert!(
            has_memory_flow(
                crate::criteria::JournalToolDocument::Arguments,
                vec!["/memory_id".to_string(), "/memory_ids".to_string()],
                "forget",
            ),
            "memory lifecycle must prove remember->forget ID provenance"
        );
        assert!(case.cleanup_memory_records);
    }

    #[test]
    fn semantic_child_adoption_requires_one_case_level_execution_boundary() {
        let dir = tempdir().unwrap();
        let valid = r#"name: semantic
prompt: answer the task
criteria:
  - type: execution_child_results_adopted
    children:
      - model: test-model
  - type: hard_judger
    question: Does the child answer the task?
"#;
        let valid_path = dir.path().join("valid.yaml");
        std::fs::write(&valid_path, valid).unwrap();
        assert!(Case::from_path(&valid_path).is_ok());

        for (name, source) in [
            (
                "top-level-with-step.yaml",
                r#"name: semantic
prompt: answer
steps:
  - prompt: follow up
criteria:
  - type: execution_child_results_adopted
    children:
      - model: test-model
  - type: hard_judger
    question: Does the child answer the task?
"#,
            ),
            (
                "step-semantic.yaml",
                r#"name: semantic
prompt: answer
criteria:
  - type: text_contains
    needle: answer
steps:
  - prompt: follow up
    criteria:
      - type: execution_child_results_adopted
        children:
          - model: test-model
      - type: hard_judger
        question: Does the child answer the task?
"#,
            ),
        ] {
            let path = dir.path().join(name);
            std::fs::write(&path, source).unwrap();
            assert!(Case::from_path(&path).is_err(), "{name} must be rejected");
        }
    }

    #[test]
    fn bundled_active_run_tool_result_case_requires_exact_reads_not_round_budget() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("cases/active_run_tool_result_retention.yaml");
        let case = Case::from_path(&path).expect("bundled active-run case must parse");

        let hard_group = case
            .criteria
            .iter()
            .find_map(|criterion| match criterion {
                crate::criteria::Criterion::AllOf { criteria } => Some(criteria),
                _ => None,
            })
            .expect("exact tool count must be required");

        assert!(
            hard_group.iter().any(|criterion| matches!(
                criterion,
                crate::criteria::Criterion::ToolsCountBetween { min: 8, max: 8 }
            )),
            "the scenario must fail when the model skips or invents tool work"
        );
        assert!(
            case.criteria.iter().any(|criterion| matches!(
                criterion,
                crate::criteria::Criterion::TurnRoundsBetween { min: 2, max: 15 }
            )),
            "round budget must remain an independent diagnostic"
        );
        let exact_read_paths = case
            .criteria
            .iter()
            .filter(|criterion| {
                matches!(
                    criterion,
                    crate::criteria::Criterion::JournalToolCallCount {
                        name,
                        min: 1,
                        max: 1,
                        document: Some(crate::criteria::JournalToolDocument::Arguments),
                        path: Some(path),
                        equals: Some(_),
                        ..
                    } if name == "read_file" && path == "/path"
                )
            })
            .count();
        assert_eq!(
            exact_read_paths, 8,
            "all eight requested reads must be proved by durable argument evidence"
        );
        assert!(
            !case.prompt.contains("DASHMAP_VERSION: 6.1.0"),
            "the capability prompt must not disclose the answer it is meant to recover"
        );
    }

    #[test]
    fn compaction_pilot_requires_every_summary_run_to_confirm_compression() {
        use crate::criteria::{Criterion, evaluate_deterministic_with_session};
        use crate::runner::RunOutcome;
        use crate::session_capture::{JournalEvent, SessionCapture};
        use serde_json::json;

        let path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("cases/compaction/session_evidence.yaml");
        let case = Case::from_path(&path).unwrap();
        let checks: Vec<_> = case
            .criteria
            .into_iter()
            .filter(|c| matches!(c, Criterion::SessionEventCount { .. }))
            .collect();
        let passes = |session: &SessionCapture| {
            evaluate_deterministic_with_session(&checks, &RunOutcome::new("fixture"), Some(session))
                .iter()
                .all(|result| result.passed)
        };
        let summary = |run: &str, kind: &str| JournalEvent {
            event_type: "CompactionFired".into(),
            raw: json!({"run_id":run,"payload":{"kind":kind}}),
        };
        let trace = |run: &str, compressed: bool| JournalEvent {
            event_type: "context_assembly_recorded".into(),
            raw: json!({"metadata":{"run_id":run},
                "context_assembly_trace":{"token_budget":{"compression_triggered":compressed}}}),
        };
        let mut session = SessionCapture {
            events: vec![
                trace("other", true),
                summary("other", "pressure_warning"),
                summary("a", "pre_turn_summary"),
                summary("a", "pre_turn_summary"),
                trace("a", true),
            ],
            ..Default::default()
        };
        assert!(!passes(&session));
        session.events.push(summary("b", "pre_turn_summary"));
        assert!(
            !passes(&session),
            "another run cannot supply the missing trace"
        );
        session.events.push(trace("b", true));
        assert!(
            passes(&session),
            "one trace covers all summaries in its run"
        );
        session.events.push(summary("c", "pre_turn_summary"));
        session.events.push(trace("c", false));
        assert!(
            !passes(&session),
            "meeting the minimum cannot hide another unconfirmed run"
        );
    }

    #[test]
    fn memory_repository_requires_the_confirmed_note_in_the_next_turn() {
        use crate::criteria::{Criterion, CriterionSeverity, evaluate_deterministic_with_session};
        use crate::runner::RunOutcome;
        use crate::session_capture::{JournalEvent, SessionCapture};
        use astra_turn_core::context_assembly_trace::{MemoryInjection, SystemPromptBreakdown};
        use serde_json::json;

        let case = Case::from_path(
            &Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("cases/session_evidence/memory_repository.yaml"),
        )
        .unwrap();
        let mut outcome = RunOutcome::new("fixture");
        outcome.exit_code = 0;
        outcome.run_id = Some("save".into());
        let event = |name: &str, raw| JournalEvent {
            event_type: name.into(),
            raw,
        };
        let content = "Release check EMBER-724";
        let prompt = SystemPromptBreakdown {
            memory_admission_recorded: true,
            repository_memories: vec![
                MemoryInjection::from_excerpt("other", "semantic", "unrelated", 0.9),
                MemoryInjection::from_excerpt("saved", "semantic", content, 0.8),
            ],
            ..Default::default()
        };
        let args = json!({"action":"remember", "content":content, "memory_type":"semantic"});
        let receipt = json!({
            "status": "completed", "memory_id": "saved",
            "project_scope": "repository", "index_eligible": true,
        });
        // The CLI trace can precede the Server round in the merged capture.
        let session = SessionCapture {
            events: vec![
                event("turn", json!({"turn":7, "metadata":{"run_id":"save"}})),
                event("turn", json!({"turn":8, "metadata":{"run_id":"follow"}})),
                event(
                    "context_assembly_recorded",
                    json!({
                        "turn": 8,
                        "metadata": {"run_id":"follow"},
                        "context_assembly_trace": {"system_prompt": prompt}
                    }),
                ),
                event(
                    "llm_round",
                    json!({
                        "turn": 7,
                        "round": 0,
                        "producer_scope": {"run_id": "save"},
                        "tool_calls": [{
                            "name": "memory", "tool_call_id": "write",
                            "ok": true, "disposition": "executed",
                            "args_full": args.to_string(), "result_full": receipt.to_string()
                        }]
                    }),
                ),
            ],
            ..Default::default()
        };
        let evaluate = |s: &SessionCapture| {
            evaluate_deterministic_with_session(&case.criteria, &outcome, Some(s))
        };
        let results = evaluate(&session);
        assert!(results.iter().all(|r| r.passed), "{results:?}");
        let reject = |changed: &SessionCapture, field: &str| {
            assert!(
                evaluate(changed).iter().any(|r| {
                    matches!(r.criterion, Criterion::SessionMemoryAdmission { .. })
                        && r.severity == CriterionSeverity::Hard
                        && !r.passed
                }),
                "accepted invalid {field}"
            );
        };
        // The marker falls beyond the display preview. The admission proof
        // must distinguish equal-length notes with the same ID and prefix.
        let prefix = "长期约定".repeat(30);
        let mut long = session.clone();
        let mut saved = args.clone();
        saved["content"] = json!(format!("{prefix}\n   {content}"));
        long.events[3].raw["tool_calls"][0]["args_full"] = json!(saved.to_string());
        let admission = |body: &str| {
            let mut changed = long.clone();
            changed.events[2].raw["context_assembly_trace"]["system_prompt"]["repository_memories"]
                [1] = json!(MemoryInjection::from_excerpt(
                "saved", "semantic", body, 0.8
            ));
            changed
        };
        let full = admission(&format!("{prefix} {content}"));
        assert!(evaluate(&full).iter().all(|r| r.passed));
        reject(
            &admission(&format!("{prefix} Release check EMBER-725")),
            "changed suffix",
        );
        reject(&admission(&prefix), "budget-clipped note");
        let mut unverified = full;
        unverified.events[2].raw["context_assembly_trace"]["system_prompt"]["repository_memories"]
            [1]["excerpt_sha256"] = json!(null);
        reject(&unverified, "missing excerpt digest");
        for (field, value) in [
            ("memory_id", json!("unrelated")),
            ("memory_type", json!("profile")),
            ("content_preview", json!("different text")),
            ("is_topic", json!(true)),
        ] {
            let mut changed = session.clone();
            let prompt = &mut changed.events[2].raw["context_assembly_trace"]["system_prompt"];
            prompt["repository_memories"][1][field] = value;
            reject(&changed, field);
        }
        for (field, value) in [
            ("memory_id", json!("")),
            ("status", json!("failed")),
            ("project_scope", json!("user")),
            ("index_eligible", json!(false)),
        ] {
            let mut changed = session.clone();
            let mut result = receipt.clone();
            result[field] = value;
            changed.events[3].raw["tool_calls"][0]["result_full"] = json!(result.to_string());
            reject(&changed, field);
        }
        for (index, path, value) in [
            (
                2,
                "/context_assembly_trace/system_prompt/memory_admission_recorded",
                json!(false),
            ),
            (2, "/metadata/run_id", json!("other")),
            (2, "/turn", json!(7)),
            (1, "/turn", json!(9)),
            (3, "/producer_scope/run_id", json!("child")),
            (3, "/tool_calls/0/disposition", json!("deferred")),
        ] {
            let mut changed = session.clone();
            *changed.events[index].raw.pointer_mut(path).unwrap() = value;
            reject(&changed, path);
        }
    }

    #[test]
    fn ordinary_tool_cases_do_not_claim_compaction() {
        fn claims_compaction(criterion: &crate::criteria::Criterion) -> bool {
            match criterion {
                crate::criteria::Criterion::SessionEventCount { event_type, .. } => {
                    event_type == "CompactionFired"
                }
                crate::criteria::Criterion::AnyOf { criteria }
                | crate::criteria::Criterion::AllOf { criteria } => {
                    criteria.iter().any(claims_compaction)
                }
                _ => false,
            }
        }

        let cases_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("cases");
        for name in [
            "multi_turn_read_reuse.yaml",
            "active_run_tool_result_retention.yaml",
            "multi_turn_tool_pairing_integrity.yaml",
        ] {
            let case = Case::from_path(&cases_dir.join(name)).expect("tool case must parse");
            assert!(
                !case.criteria.iter().any(claims_compaction)
                    && !case
                        .steps
                        .iter()
                        .flat_map(|step| &step.criteria)
                        .any(claims_compaction),
                "{name} exercises ordinary tool continuity and must not claim compaction"
            );
        }
    }

    #[test]
    fn bundled_work_journey_has_strict_protocol_and_interaction_contract() {
        let path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("cases/work_semantic_delegation_order.yaml");
        let case = Case::from_path(&path).expect("bundled Work journey must parse");

        assert!(
            case.criteria.iter().any(|criterion| matches!(
                criterion,
                crate::criteria::Criterion::JournalToolOutcomeCount {
                    name,
                    ok: false,
                    min: 0,
                    max: 0,
                } if name == "start_work"
            )),
            "the Work journey must reject failed lifecycle initialization from durable typed evidence"
        );
        assert!(
            case.criteria.iter().any(|criterion| matches!(
                criterion,
                crate::criteria::Criterion::ProviderPromptCacheReadRatio {
                    min,
                    warmup_turns: 0,
                    warmup_rounds: 1,
                } if (*min - 0.95).abs() < f64::EPSILON
            )),
            "the Work journey must report the 95% provider prompt-cache quality target after warmup"
        );
    }

    #[test]
    fn case_rejects_unknown_fields_instead_of_ignoring_a_misspelled_contract() {
        let error = serde_yaml_ng::from_str::<Case>(
            "name: strict\nprompt: hello\ncleanup_memory_record: true\n",
        )
        .expect_err("unknown case fields must fail at load time");
        assert!(
            error.to_string().contains("cleanup_memory_record"),
            "{error}"
        );
    }

    #[test]
    fn case_schema_names_subprocess_environment_as_cli_only() {
        let case = serde_yaml_ng::from_str::<Case>(
            "name: cli-env\nprompt: hello\ncli_env:\n  ASTRA_TRACE: verbose\n",
        )
        .expect("explicit CLI environment must parse");
        assert_eq!(
            case.cli_env.get("ASTRA_TRACE").map(String::as_str),
            Some("verbose")
        );

        let error = serde_yaml_ng::from_str::<Case>(
            "name: ambiguous-env\nprompt: hello\nenv:\n  ASTRA_TRACE: verbose\n",
        )
        .expect_err("ambiguous env must not look like Server configuration");
        assert!(error.to_string().contains("env"), "{error}");
    }

    #[test]
    fn every_bundled_case_parses_with_the_strict_criterion_schema() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut suites = vec![root.join("cases"), root.join("fixtures/review_journey")];
        while let Some(dir) = suites.pop() {
            for entry in std::fs::read_dir(&dir).unwrap() {
                let entry = entry.unwrap();
                if entry.file_type().unwrap().is_dir() {
                    suites.push(entry.path());
                }
            }
            let cases = Case::load_dir(&dir).expect("all bundled cases must parse");
            assert!(!cases.is_empty(), "empty suite {dir:?}");
        }
    }

    #[test]
    fn load_dir_skips_non_yaml() {
        let dir = tempdir().unwrap();
        std::fs::write(dir.path().join("a.yaml"), "name: a\nprompt: p\n").unwrap();
        std::fs::write(dir.path().join("b.yml"), "name: b\nprompt: p\n").unwrap();
        std::fs::write(dir.path().join("readme.md"), "# notes\n").unwrap();
        let cases = Case::load_dir(dir.path()).unwrap();
        assert_eq!(cases.len(), 2);
    }

    #[test]
    fn load_dir_returns_cases_sorted_by_name_for_reproducible_reports() {
        // Filenames intentionally NOT in alphabetical name order so
        // the sort has to do real work; case names also differ from
        // filenames to exercise the secondary by-name sort.
        let dir = tempdir().unwrap();
        std::fs::write(dir.path().join("zzz.yaml"), "name: alpha\nprompt: p\n").unwrap();
        std::fs::write(dir.path().join("aaa.yaml"), "name: charlie\nprompt: p\n").unwrap();
        std::fs::write(dir.path().join("mmm.yaml"), "name: bravo\nprompt: p\n").unwrap();
        let cases = Case::load_dir(dir.path()).unwrap();
        let names: Vec<&str> = cases.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(
            names,
            vec!["alpha", "bravo", "charlie"],
            "load_dir must sort by case name, not by filename; got {names:?}"
        );
    }

    #[test]
    fn parse_fails_loudly_on_missing_required_fields() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("bad.yaml");
        std::fs::write(&path, "description: no name or prompt\n").unwrap();
        assert!(Case::from_path(&path).is_err());
    }

    // ── Reserved CLI flag rejection (Review #5) ──

    #[test]
    fn parse_rejects_reserved_flags_in_extra_cli_args() {
        // Covers the full denylist including flags surfaced by R2 #4:
        //  - top-level `--yes` (astra --yes)
        //  - chat `--auto-approve` (new canonical name for -y on chat)
        //  - `--permission-mode` (silently expands tool auth)
        //  - `--stdin` (would redirect prompt input to stdin)
        //  - `--system-prompt` (bypasses judger's anti-gaming preamble)
        for reserved in [
            "-m",
            "--message",
            "--stdin",
            "--model",
            "--json",
            "--quiet",
            "-y",
            "--yes",
            "--auto-approve",
            "--permission-mode",
            "--system-prompt",
            "--max-wall-time-seconds",
        ] {
            let dir = tempdir().unwrap();
            let path = dir.path().join("bad.yaml");
            let yaml =
                format!("name: c\nprompt: p\nextra_cli_args: [{reserved:?}, \"something\"]\n");
            std::fs::write(&path, yaml).unwrap();
            let err = Case::from_path(&path)
                .err()
                .unwrap_or_else(|| panic!("{reserved} was accepted"));
            let msg = err.to_string();
            assert!(
                msg.contains(reserved) && msg.contains("reserved"),
                "error should name the reserved flag {reserved}: {msg}"
            );
        }
    }

    #[test]
    fn reserved_list_does_not_include_nonexistent_flags() {
        // Regression guard: `--approve-all` was in the original
        // denylist but is not a real flag. Removing dead entries
        // keeps the error message actionable for cases that hit it.
        assert!(!RESERVED_CLI_ARGS.contains(&"--approve-all"));
    }

    #[test]
    fn unknown_criterion_variant_error_points_at_readme() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("c.yaml");
        std::fs::write(
            &path,
            "name: c\nprompt: p\ncriteria:\n  - type: fork_cache_outcome\n    expect: [hit]\n",
        )
        .unwrap();
        let err = Case::from_path(&path).expect_err("retired criterion must fail");
        let msg = err.to_string();
        assert!(
            msg.contains("unknown variant"),
            "serde's well-shaped error is preserved: {msg}"
        );
        assert!(
            msg.contains("fork_cache_outcome"),
            "offending name must appear: {msg}"
        );
        assert!(
            msg.contains("README.md"),
            "remediation hint must appear: {msg}"
        );
    }

    #[test]
    fn oversize_case_file_rejected_before_read() {
        // A YAML "file" of many megabytes is almost certainly a typo
        // (someone pointed at a log / binary). Cap protects against
        // OOM on shared suite dirs.
        let dir = tempdir().unwrap();
        let path = dir.path().join("huge.yaml");
        // Write just over 10 MiB of padding — invalid YAML inside
        // doesn't matter because the size guard fires first.
        let big = vec![b'a'; 10 * 1024 * 1024 + 1];
        std::fs::write(&path, &big).unwrap();
        let err = Case::from_path(&path).expect_err("oversize must reject");
        assert!(err.to_string().contains("exceeds"), "{err}");
    }

    #[test]
    fn timeout_seconds_zero_rejected() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("bad.yaml");
        std::fs::write(&path, "name: c\nprompt: p\ntimeout_seconds: 0\n").unwrap();
        let err = Case::from_path(&path).expect_err("timeout_seconds=0 must fail");
        assert!(err.to_string().contains("timeout_seconds must be >= 1"));
    }

    #[test]
    fn criteria_bounds_validated_at_load() {
        // End-to-end of R3 #2: a YAML with a bad-bounds criterion
        // must fail at parse time, not at evaluation time.
        let dir = tempdir().unwrap();
        let path = dir.path().join("bad.yaml");
        std::fs::write(
            &path,
            "name: c\nprompt: p\ncriteria:\n  - type: tools_count_between\n    min: 5\n    max: 2\n",
        )
        .unwrap();
        let err = Case::from_path(&path).expect_err("inverted bounds must fail");
        let msg = err.to_string();
        assert!(msg.contains("min (5) > max (2)"), "{msg}");
    }

    #[test]
    fn parse_accepts_non_reserved_extra_cli_args() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("ok.yaml");
        std::fs::write(
            &path,
            "name: c\nprompt: p\nextra_cli_args: [\"--verbose\"]\n",
        )
        .unwrap();
        let c = Case::from_path(&path).expect("non-reserved flags should be accepted");
        assert_eq!(c.extra_cli_args, vec!["--verbose".to_string()]);
    }

    #[test]
    fn validate_extra_cli_args_accepts_empty_and_unknown() {
        assert!(validate_extra_cli_args(&[]).is_ok());
        assert!(validate_extra_cli_args(&["--whatever".into()]).is_ok());
    }

    #[test]
    fn reserved_flag_bypass_via_equals_syntax_rejected() {
        for bypass in [
            "--model=gpt-4",
            "--message=hello",
            "--json=true",
            "--permission-mode=auto",
            "--system-prompt=override",
            "--session-id=hijack",
        ] {
            let err = validate_extra_cli_args(&[bypass.into()]);
            assert!(
                err.is_err(),
                "{bypass:?} should be rejected (= syntax bypass)"
            );
        }
    }

    #[test]
    fn non_reserved_flag_with_equals_accepted() {
        assert!(validate_extra_cli_args(&["--verbose=true".into()]).is_ok());
        for args in [
            vec!["--explain=yes"],
            vec!["--explain"],
            vec!["--explain=off", "--explain=on"],
            vec!["--explain", "--model=other"],
        ] {
            assert!(
                validate_extra_cli_args(&args.into_iter().map(str::to_owned).collect::<Vec<_>>())
                    .is_err()
            );
        }
    }

    #[test]
    fn negative_weight_rejected() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("bad.yaml");
        std::fs::write(&path, "name: c\nprompt: p\nweight: -1.0\n").unwrap();
        let err = Case::from_path(&path).expect_err("negative weight must fail");
        assert!(err.to_string().contains("weight"), "{err}");
    }

    #[test]
    fn difficulty_out_of_range_rejected() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("bad.yaml");
        std::fs::write(&path, "name: c\nprompt: p\ndifficulty: 200\n").unwrap();
        let err = Case::from_path(&path).expect_err("difficulty 200 must fail");
        assert!(err.to_string().contains("difficulty"), "{err}");
    }

    #[test]
    fn difficulty_zero_rejected() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("bad.yaml");
        std::fs::write(&path, "name: c\nprompt: p\ndifficulty: 0\n").unwrap();
        let err = Case::from_path(&path).expect_err("difficulty 0 must fail");
        assert!(err.to_string().contains("difficulty"), "{err}");
    }

    #[test]
    fn capability_typo_warns_on_near_miss() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("typo.yaml");
        std::fs::write(&path, "name: c\nprompt: p\ncapability: Tool_Use\n").unwrap();
        let err = Case::from_path(&path).expect_err("near-miss capability must fail");
        assert!(
            err.to_string().contains("unknown capability"),
            "error should reject unknown variant: {err}"
        );
    }

    #[test]
    fn capability_known_variant_accepted() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("ok.yaml");
        std::fs::write(&path, "name: c\nprompt: p\ncapability: tool_use\n").unwrap();
        let c = Case::from_path(&path).expect("known capability");
        assert_eq!(c.capability, Some(Capability::ToolUse));
    }

    #[test]
    fn capability_truly_custom_accepted() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("ok.yaml");
        std::fs::write(
            &path,
            "name: c\nprompt: p\ncapability: \"custom:my_special_cap\"\n",
        )
        .unwrap();
        let c = Case::from_path(&path).expect("custom capability");
        assert_eq!(
            c.capability,
            Some(Capability::Custom("my_special_cap".into()))
        );
    }

    #[test]
    fn capability_bare_unknown_rejected() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("bad.yaml");
        std::fs::write(&path, "name: c\nprompt: p\ncapability: fast_response\n").unwrap();
        let err = Case::from_path(&path).expect_err("bare unknown must fail");
        assert!(
            err.to_string().contains("unknown capability"),
            "should reject: {err}"
        );
    }

    #[test]
    fn valid_weight_and_difficulty_accepted() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("ok.yaml");
        std::fs::write(&path, "name: c\nprompt: p\nweight: 2.5\ndifficulty: 3\n").unwrap();
        let c = Case::from_path(&path).expect("valid weight+difficulty");
        assert!((c.weight - 2.5).abs() < f64::EPSILON);
        assert_eq!(c.difficulty, Some(3));
    }

    // ── matches_filter (glob) ──

    #[test]
    fn matches_filter_star_glob() {
        assert!(matches_filter("fork_prefix_hit", "fork_*"));
        assert!(!matches_filter("hello_world", "fork_*"));
    }

    #[test]
    fn matches_filter_question_mark_glob() {
        assert!(matches_filter("abc", "a?c"));
        assert!(!matches_filter("abbc", "a?c"));
    }

    #[test]
    fn matches_filter_exact_match() {
        assert!(matches_filter("hello", "hello"));
        assert!(!matches_filter("hello_world", "hello"));
    }
}
